"""Create fictitious SOC assets/incidents idempotently, or emit bounded CDC changes."""
import argparse
import os
import random
import time

import psycopg2
from faker import Faker


def seed(connection, assets, incidents):
    fake = Faker('fr_FR')
    fake.seed_instance(42)
    with connection, connection.cursor() as cursor:
        for index in range(assets):
            ip = f'10.50.{index // 254}.{index % 254 + 1}'
            cursor.execute('''INSERT INTO assets(hostname,ip,subnet,role,owner_name,owner_team,criticality)
                VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(hostname) DO NOTHING''',
                (f'demo-asset-{index:05}', ip, f'10.50.{index // 254}.0/24', ['serveur web','BDD','poste'][index % 3],
                 fake.name(), ['Infrastructure','SOC','Web'][index % 3], index % 4 + 1))
        cursor.execute("SELECT asset_id FROM assets WHERE hostname LIKE 'demo-asset-%' ORDER BY hostname")
        identifiers = [row[0] for row in cursor]
        if not identifiers:
            raise ValueError('Seed at least one demo asset')
        for index in range(incidents):
            token = f'DemoSeed:{index:06}'
            cursor.execute('''INSERT INTO incidents(asset_id,attack_type,severity,status,analyst)
                SELECT %s,%s,%s,%s,%s WHERE NOT EXISTS (SELECT 1 FROM incidents WHERE analyst=%s)''',
                (identifiers[index % len(identifiers)], ['Bot','SSH-Bruteforce','DDoS attacks-LOIC-HTTP'][index % 3],
                 ['faible','moyenne','haute','critique'][index % 4], ['ouvert','en cours','clos'][index % 3], token, token))
    print(f'Fictitious seed ready: {assets} requested assets, {incidents} requested incidents. Existing SOC data retained.')


def mutate(connection, iterations, interval):
    rng = random.Random(42)
    for index in range(iterations) if iterations else iter(int, 1):
        # Each transaction commits separately so Debezium observes all operations.
        with connection, connection.cursor() as cursor:
            cursor.execute("SELECT asset_id FROM assets WHERE hostname LIKE 'demo-asset-%' ORDER BY asset_id LIMIT 1000")
            ids = [row[0] for row in cursor]
            if not ids:
                raise ValueError('Run seed first')
            identifier = rng.choice(ids)
            cursor.execute('UPDATE assets SET criticality=%s WHERE asset_id=%s', (rng.randint(1,4),identifier))
        with connection, connection.cursor() as cursor:
            cursor.execute("INSERT INTO incidents(asset_id,attack_type,severity,status,analyst) VALUES (%s,'Bot','haute','ouvert','DemoMutator') RETURNING incident_id", (identifier,))
            incident = cursor.fetchone()[0]
        with connection, connection.cursor() as cursor:
            cursor.execute("UPDATE incidents SET status='clos', closed_at=now() WHERE incident_id=%s", (incident,))
        with connection, connection.cursor() as cursor:
            cursor.execute('DELETE FROM incidents WHERE incident_id=%s', (incident,))
        print(f'CDC cycle {index + 1}: asset update, incident insert/update/delete committed.', flush=True)
        time.sleep(interval)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['seed','mutate'])
    parser.add_argument('--assets', type=int, default=1000)
    parser.add_argument('--incidents', type=int, default=2000)
    parser.add_argument('--iterations', type=int, default=30, help='0 = continuous mutation')
    parser.add_argument('--interval', type=float, default=2)
    args = parser.parse_args()
    if not 1 <= args.assets <= 60000 or args.incidents < 0 or args.iterations < 0 or args.interval < 0:
        parser.error('Invalid generator limits')
    connection = psycopg2.connect(host='postgres',dbname='soc',user='postgres',password=os.environ['SOC_DB_PASSWORD'])
    try:
        seed(connection,args.assets,args.incidents) if args.action == 'seed' else mutate(connection,args.iterations,args.interval)
    finally:
        connection.close()
