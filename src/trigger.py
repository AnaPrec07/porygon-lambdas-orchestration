"""Lambda 1 - start a pipeline.

Event: {"pipeline": "daily"}   (sent by an EventBridge schedule or manually)
Resets every job of the pipeline to PENDING and starts the root jobs (no dependencies).
"""
import databricks
import config_table as cfg


def start_job(job: dict) -> None:
    run_id = databricks.run_now(int(job["databricks_job_id"]), job.get("job_parameters"))
    cfg.set_status(job["job_name"], "RUNNING", run_id)
    print(f"Started {job['job_name']} -> run_id {run_id}")


def handler(event, context):
    jobs = cfg.get_pipeline_jobs(event["pipeline"])
    for job in jobs:
        cfg.set_status(job["job_name"], "PENDING")
    roots = [j for j in jobs if not j.get("depends_on")]
    for job in roots:
        start_job(job)
    return {"started": [j["job_name"] for j in roots]}
