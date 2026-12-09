"""Retry only publication/catalog/cleanup after a deployment correction, without refitting."""
import os
import sys
from urllib.parse import quote

os.environ['AIRFLOW__DATABASE__SQL_ALCHEMY_CONN'] = 'postgresql+psycopg2://postgres:' + quote(os.environ['PLATFORM_DB_PASSWORD'],safe='') + '@platform-db:5432/airflow'

from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState
from runner import pause_services

run_id = sys.argv[1]
with create_session() as session:
    items = session.query(TaskInstance).filter(TaskInstance.dag_id=='soc_training',TaskInstance.run_id==run_id).all()
    states = {item.task_id:item.state for item in items}
    if any(states.get(name) != 'success' for name in ['pause','fit','evaluate','register','scoring']):
        raise SystemExit('Retry refused: completed model and scoring tasks are required')
    pause_services()
    selected = [item for item in items if item.task_id in ['publication','catalog','resume','failure_watcher']]
    clear_task_instances(selected,session=session,dag_run_state=DagRunState.QUEUED)
print('Publication, catalogue and cleanup queued; fitted candidate retained.')
