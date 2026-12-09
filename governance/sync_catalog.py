"""Publish real Delta schemas, privacy tags, retention and table lineage to OpenMetadata."""
import base64
import json
import os
from pathlib import Path

import requests

from common import LAKEHOUSE_ROOT, create_spark


BASE = os.getenv('OPENMETADATA_URL', 'http://openmetadata:8585') + '/api/v1'


def authenticate():
    session = requests.Session()
    password = os.environ['OPENMETADATA_ADMIN_PASSWORD']
    def login(value):
        return session.post(BASE + '/users/login', json={'email': 'admin@open-metadata.org',
                            'password': base64.b64encode(value.encode()).decode()}, timeout=30)
    response = login(password)
    if response.status_code != 200:
        response = login('admin')
        response.raise_for_status()
        session.headers['Authorization'] = 'Bearer ' + response.json()['accessToken']
        change = session.put(BASE + '/users/changePassword', json={'username': 'admin', 'oldPassword': 'admin',
                             'newPassword': password, 'confirmPassword': password, 'requestType': 'SELF'}, timeout=30)
        change.raise_for_status()
        response = login(password)
    response.raise_for_status()
    session.headers['Authorization'] = 'Bearer ' + response.json()['accessToken']
    return session


def main():
    session = authenticate()
    def put(resource, payload):
        response = session.put(BASE + '/' + resource, json=payload, timeout=60)
        if not response.ok:
            raise RuntimeError(f'Catalog {resource}: {response.status_code} {response.text[:500]}')
        return response.json() if response.content else {}

    owner = session.get(BASE + '/users/name/admin', timeout=30).json()
    owners = [{'id': owner['id'], 'type': 'user'}]
    put('classifications', {'name': 'SOCPrivacy', 'description': 'SOC privacy classification', 'mutuallyExclusive': False})
    for name, description in [('RawPII', 'Raw IP addresses or person names. Administrator access only.'),
                              ('Pseudonymized', 'Salted IP hashes; personal data remains pseudonymized, not anonymous.')]:
        put('tags', {'name': name, 'classification': 'SOCPrivacy', 'description': description})
    def tag(name):
        return {'tagFQN': 'SOCPrivacy.' + name, 'labelType': 'Manual', 'state': 'Confirmed', 'source': 'Classification'}
    put('services/databaseServices', {'name': 'soc-lakehouse', 'serviceType': 'DeltaLake', 'owners': owners,
                                    'description': 'Local Delta volume, metadata registered by Airflow. No data samples or credentials stored.'})
    put('databases', {'name': 'soc', 'service': 'soc-lakehouse', 'owners': owners})
    for layer in ['bronze', 'silver', 'gold', 'serving']:
        put('databaseSchemas', {'name': layer, 'database': 'soc-lakehouse.soc', 'owners': owners})
    spark = create_spark('soc-catalog')
    entities = {}
    try:
        specifications = [
            ('bronze', name, f'bronze/{name}', 'P7D') for name in ['flows', 'assets', 'incidents']
        ] + [
            ('silver', name, f'silver/{name}', 'P90D') for name in ['flows', 'assets', 'incidents', 'quality_events', 'quarantine', 'quality_metrics']
        ] + [('gold', name, f'gold/default/{name}', 'P90D') for name in ['cube', 'features', 'predictions', 'alerts', 'business_cube']]
        mapping = {'string': 'STRING', 'long': 'BIGINT', 'integer': 'INT', 'double': 'DOUBLE',
                   'boolean': 'BOOLEAN', 'timestamp': 'TIMESTAMP', 'date': 'DATE', 'float': 'FLOAT', 'short': 'SMALLINT'}
        for layer, name, relative, retention in specifications:
            path = f'{LAKEHOUSE_ROOT}/{relative}'
            if not Path(path, '_delta_log').exists():
                continue
            columns = []
            for field in spark.read.format('delta').load(path).schema:
                dtype = field.dataType.typeName()
                column = {'name': field.name, 'dataType': mapping.get(dtype, 'STRING'), 'dataTypeDisplay': field.dataType.simpleString()}
                if field.name in ['src_ip_hash', 'dst_ip_hash', 'ip_hash']:
                    column['tags'] = [tag('Pseudonymized')]
                if layer == 'bronze' and field.name == 'value':
                    column['tags'] = [tag('RawPII')]
                columns.append(column)
            payload = {'name': name, 'databaseSchema': f'soc-lakehouse.soc.{layer}', 'columns': columns,
                       'owners': owners, 'retentionPeriod': retention, 'locationPath': path,
                       'description': f'{layer.title()} {name}. Retention uses ingestion time, never 2018 event time. '
                                      'Historical labelled replay is not evidence of current network attacks.'}
            if layer == 'bronze':
                payload['tags'] = [tag('RawPII')]
            if layer != 'bronze':
                payload.pop('retentionPeriod')
            entities[(layer, name)] = put('tables', payload)
        edges = [(('bronze', n), ('silver', n)) for n in ['flows', 'assets', 'incidents']]
        edges += [(('bronze', n), ('silver', 'quality_events')) for n in ['flows', 'assets', 'incidents']]
        edges += [(('silver', 'flows'), ('gold', n)) for n in ['cube', 'features']]
        edges += [(('silver', 'assets'), ('silver', 'flows')), (('gold', 'features'), ('gold', 'predictions')),
                  (('gold', 'predictions'), ('gold', 'alerts'))]
        edges += [(('gold', 'predictions'), ('gold', 'business_cube'))]
        for source, target in edges:
            if source in entities and target in entities:
                put('lineage', {'edge': {'fromEntity': {'id': entities[source]['id'], 'type': 'table'},
                                         'toEntity': {'id': entities[target]['id'], 'type': 'table'}}})
        print(json.dumps({'catalog_tables': len(entities), 'lineage_edges': sum(a in entities and b in entities for a,b in edges),
                          'catalog_url': 'http://localhost:8585'}), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
