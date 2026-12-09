"""Verify real dashboard queries, roles, registry, catalogue and Prometheus.

Exports actual provisioned dashboards after checking exports contain no secrets.
"""
import argparse
import base64
import io
import json
import zipfile
from urllib.parse import quote
from pathlib import Path

import requests


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--export', action='store_true')
    args = parser.parse_args()
    values = dict(line.split('=',1) for line in Path('.env').read_text().splitlines() if '=' in line and not line.startswith('#'))
    evidence = {}
    for name, port, path in [('Superset',8088,'/health'),('Grafana',3001,'/api/health'),('MLflow',5000,'/health'),('OpenMetadata',8585,'/api/v1/system/version'),('Airflow',8080,'/api/v2/monitor/health')]:
        response = requests.get(f'http://localhost:{port}{path}',timeout=30)
        response.raise_for_status()
        evidence[name] = response.status_code
    session = requests.Session()
    url = 'http://localhost:8088'
    response = session.post(url+'/api/v1/security/login',json={'username':'admin','password':values['SUPERSET_ADMIN_PASSWORD'],'provider':'db'},timeout=30)
    response.raise_for_status()
    session.headers['Authorization'] = 'Bearer '+response.json()['access_token']
    csrf = session.get(url+'/api/v1/security/csrf_token/',timeout=30)
    csrf.raise_for_status()
    session.headers['X-CSRFToken'] = csrf.json()['result']
    charts = session.get(url+'/api/v1/chart/',timeout=30).json()['result']
    evidence['chart_queries'] = []
    for chart in charts:
        detail = session.get(url+f"/api/v1/chart/{chart['id']}",timeout=30).json()['result']
        params = json.loads(detail['params'])
        metric = params.get('metric')
        query = {'time_range':'No filter','filters':[],'extras':{'having':'','where':''},'row_limit':10000,
                 'columns':params.get('all_columns',params.get('groupby',[])),
                 'metrics':params.get('metrics', [metric] if metric else [])}
        if params.get('x_axis') == 'minute':
            query['columns'] = ['minute']
        payload = {'datasource':{'id':int(params['datasource'].split('__')[0]),'type':'table'},
                   'queries':[query],'force':True,'result_format':'json','result_type':'full'}
        result = session.post(url+'/api/v1/chart/data',json=payload,timeout=90)
        result.raise_for_status()
        for item in result.json()['result']:
            if item.get('error'):
                raise RuntimeError(f"Chart {chart['id']}: {item['error']}")
        evidence['chart_queries'].append({'chart_id':chart['id'],'rows':len(result.json()['result'][0]['data'])})
    reader = requests.Session()
    response = reader.post(url+'/api/v1/security/login',json={'username':'reader','password':values['SUPERSET_READER_PASSWORD'],'provider':'db'},timeout=30)
    response.raise_for_status()
    reader.headers['Authorization'] = 'Bearer '+response.json()['access_token']
    response = reader.get(url+'/api/v1/dashboard/1',timeout=30)
    response.raise_for_status()
    token = reader.get(url+'/api/v1/security/csrf_token/',timeout=30)
    token.raise_for_status()
    reader.headers['X-CSRFToken'] = token.json()['result']
    response = reader.put(url+'/api/v1/database/1',json={'database_name':'SOC Serving'},timeout=30)
    assert response.status_code == 403, f'Reader can modify database configuration: {response.status_code}'
    evidence['reader_admin_denied'] = response.status_code
    auth = ('admin',values['GRAFANA_ADMIN_PASSWORD'])
    response = requests.get('http://localhost:3001/api/dashboards/uid/soc-operations',auth=auth,timeout=30)
    response.raise_for_status()
    dashboard = response.json()['dashboard']
    evidence['grafana_panels'] = len(dashboard['panels'])
    for expression in ['soc_exporter_source_up','soc_kafka_lag','soc_quality_success_ratio','soc_predictions']:
        response = requests.get('http://localhost:9090/api/v1/query',params={'query':expression},timeout=30)
        response.raise_for_status()
        result = response.json()['data']['result']
        assert result, f'Missing metric {expression}'
        if expression == 'soc_exporter_source_up':
            assert all(float(item['value'][1]) == 1 for item in result)
        evidence[expression] = [item['value'][1] for item in result]
    response = requests.get('http://localhost:5000/api/2.0/mlflow/registered-models/alias',
                            params={'name':'soc-intrusion','alias':'production'},auth=('scoring',values['MLFLOW_READER_PASSWORD']),timeout=30)
    response.raise_for_status()
    evidence['production_model_version'] = response.json()['model_version']['version']
    # Production mutation is the relevant read-only guarantee for scoring.
    response = requests.post('http://localhost:5000/api/2.0/mlflow/registered-models/alias',
                            json={'name':'soc-intrusion','alias':'permission-probe','version':evidence['production_model_version']},
                            auth=('scoring',values['MLFLOW_READER_PASSWORD']),timeout=30)
    assert response.status_code == 403, f'Scoring account can modify deployment aliases: {response.status_code}'
    evidence['scoring_alias_write_denied'] = response.status_code
    response = requests.post('http://localhost:8585/api/v1/users/login',json={'email':'admin@open-metadata.org',
                             'password':base64.b64encode(values['OPENMETADATA_ADMIN_PASSWORD'].encode()).decode()},timeout=30)
    response.raise_for_status()
    headers = {'Authorization':'Bearer '+response.json()['accessToken']}
    response = requests.get('http://localhost:8585/api/v1/tables',params={'limit':100},headers=headers,timeout=30)
    response.raise_for_status()
    evidence['catalog_tables'] = len(response.json()['data'])
    assert evidence['catalog_tables'] >= 13
    if args.export:
        directory = Path('dashboards')
        directory.mkdir(exist_ok=True)
        response = session.get(url+'/api/v1/dashboard/export/',params={'q':'[1]'},timeout=60)
        response.raise_for_status()
        sanitized = io.BytesIO()
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive, zipfile.ZipFile(sanitized,'w',zipfile.ZIP_DEFLATED) as output:
            for name in archive.namelist():
                if name.endswith('/'):
                    continue
                content = archive.read(name)
                for key,value in values.items():
                    if len(value)>12:
                        content = content.replace(value.encode(), ('ENV_'+key).encode())
                        content = content.replace(quote(value,safe='').encode(), ('ENV_'+key).encode())
                output.writestr(name,content)
        with zipfile.ZipFile(io.BytesIO(sanitized.getvalue())) as archive:
            plain = b'\n'.join(archive.read(name) for name in archive.namelist())
        if any(value.encode() in plain for key,value in values.items() if len(value)>12):
            raise RuntimeError('Dashboard sanitization failed')
        (directory/'superset.zip').write_bytes(sanitized.getvalue())
        (directory/'grafana.json').write_text(json.dumps(dashboard,indent=2)+'\n')
    directory = Path('artifacts')
    directory.mkdir(exist_ok=True)
    (directory/'platform-verification.json').write_text(json.dumps(evidence,indent=2)+'\n')
    print(json.dumps(evidence,indent=2))


if __name__ == '__main__':
    main()
