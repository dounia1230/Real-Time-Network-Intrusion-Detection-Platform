import os
import requests

response = requests.get(os.environ['MLFLOW_TRACKING_URI']+'/api/2.0/mlflow/registered-models/alias',
                        params={'name':'soc-intrusion','alias':'production'},
                        auth=(os.environ['MLFLOW_TRACKING_USERNAME'],os.environ['MLFLOW_TRACKING_PASSWORD']),timeout=30)
response.raise_for_status()
print('Production model version:',response.json()['model_version']['version'])
