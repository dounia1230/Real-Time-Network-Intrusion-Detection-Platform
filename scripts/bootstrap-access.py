"""Provision SOC and reader identities in Grafana and OpenMetadata; never print passwords."""
import base64
from pathlib import Path

import requests


def main():
    values = dict(line.split('=',1) for line in Path('.env').read_text().splitlines() if '=' in line and not line.startswith('#'))
    base = 'http://localhost:3001'
    auth = ('admin',values['GRAFANA_ADMIN_PASSWORD'])
    for username,role,key in [('soc','Editor','SOC_ANALYST_PASSWORD'),('reader','Viewer','READER_PASSWORD')]:
        response = requests.get(base+'/api/users/lookup',params={'loginOrEmail':username},auth=auth,timeout=30)
        if response.status_code == 404:
            response = requests.post(base+'/api/admin/users',auth=auth,json={'name':username,'login':username,'email':username+'@soc.local','password':values[key]},timeout=30)
            response.raise_for_status()
        else:
            response.raise_for_status()
        identifier = response.json()['id']
        response = requests.patch(base+f'/api/org/users/{identifier}',auth=auth,json={'role':role},timeout=30)
        response.raise_for_status()
    base = 'http://localhost:8585/api/v1'
    response = requests.post(base+'/users/login',json={'email':'admin@open-metadata.org','password':base64.b64encode(values['OPENMETADATA_ADMIN_PASSWORD'].encode()).decode()},timeout=30)
    response.raise_for_status()
    headers = {'Authorization':'Bearer '+response.json()['accessToken']}
    for username,role,key in [('soc','DataSteward','OPENMETADATA_SOC_PASSWORD'),('reader','DataConsumer','OPENMETADATA_READER_PASSWORD')]:
        response = requests.get(base+f'/users/name/{username}',headers=headers,timeout=30)
        if response.status_code == 200:
            continue
        response = requests.get(base+f'/roles/name/{role}',headers=headers,timeout=30)
        response.raise_for_status()
        role_id = response.json()['id']
        response = requests.put(base+'/users',headers=headers,json={'name':username,'displayName':username.upper()+' SOC',
            'email':username+'@open-metadata.org','isAdmin':False,'roles':[role_id], 'createPasswordType':'ADMIN_CREATE',
            'password':values[key],'confirmPassword':values[key]},timeout=30)
        response.raise_for_status()
    print('Grafana SOC/reader and OpenMetadata steward/consumer users provisioned.')


if __name__ == '__main__':
    main()
