"""Quality -> Gold -> fit -> evaluation -> registry -> scoring -> serving/catalog."""
import hashlib
from datetime import datetime, timezone

from airflow.sdk import dag, task, get_current_context


@dag(dag_id="soc_training", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, max_active_tasks=1, tags=["SOC", "MLlib", "local"])
def soc_training():
    @task
    def pause():
        from runner import pause_services
        return pause_services()

    @task
    def candidate_name():
        context = get_current_context()
        return "dag_" + hashlib.sha256(context["run_id"].encode()).hexdigest()[:16]

    @task
    def bronze():
        from runner import run_job
        run_job("lakehouse/bronze.py", ["--available-now"], "base")

    @task
    def silver():
        from runner import run_job
        run_job("lakehouse/silver.py", ["--available-now"], "silver")

    @task
    def quality():
        from runner import run_job
        run_job("lakehouse/check_silver.py", kind="silver")

    @task
    def retention():
        from runner import run_job
        run_job("governance/retention.py", ["--apply"])

    @task
    def gold():
        from runner import run_job
        run_job("lakehouse/gold.py", ["--prepare-source"], "base")
        run_job("lakehouse/gold.py", ["--available-now"], "base")
        run_job("lakehouse/check_gold.py", kind="base")

    @task
    def fit(candidate):
        from runner import run_job
        run_job("ml/train.py", ["--candidate", candidate])

    @task
    def evaluate(candidate):
        from runner import run_job
        run_job("ml/evaluate.py", ["--candidate", candidate])

    @task
    def register(candidate):
        from runner import run_job
        run_job("ml/register.py", ["--candidate", candidate, "--promote"])

    @task
    def scoring():
        from runner import run_job
        run_job("ml/score.py", ["--prepare-source"])
        run_job("ml/score.py", ["--available-now"])

    @task
    def publication():
        from runner import run_job
        run_job("serving/publish.py", ["--once"])

    @task
    def catalog():
        from runner import run_job
        run_job("governance/sync_catalog.py")

    @task(trigger_rule="all_done")
    def resume(paused):
        from runner import resume_services
        resume_services(paused)

    @task(trigger_rule="one_failed", retries=0)
    def failure_watcher():
        # A successful ALL_DONE cleanup must not hide a failed upstream task.
        raise RuntimeError("The pipeline failed; inspect the failed task. Streaming cleanup was attempted.")

    paused = pause()
    name = candidate_name()
    b, s, q, cleanup, g = bronze(), silver(), quality(), retention(), gold()
    f, e, r = fit(name), evaluate(name), register(name)
    score, published, metadata = scoring(), publication(), catalog()
    paused >> name >> b >> s >> q >> cleanup >> g >> f >> e >> r >> score >> published >> metadata
    finished = resume(paused)
    watcher = failure_watcher()
    for upstream in (paused, name, b, s, q, cleanup, g, f, e, r, score, published, metadata, finished):
        upstream >> watcher
    for upstream in (name, b, s, q, cleanup, g, f, e, r, score, published, metadata):
        upstream >> finished


soc_training()
