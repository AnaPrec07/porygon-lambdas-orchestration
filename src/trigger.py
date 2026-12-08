"""Lambda 1 - start a pipeline.

Event: {"pipeline": "daily"}   (sent by an EventBridge schedule or manually)
Resets every job of the pipeline to PENDING and starts the root jobs (no dependencies).
"""
import databricks
import config_table as cfg


def start_job(job: dict) -> None:
    run_id = databricks.run_now(int(job["databricks_job_id"]), job.get("job_parameters"))
    cfg.set_status(job["step_id"], "RUNNING", run_id)
    print(f"Started {job['step_id']} -> run_id {run_id}")


def lambda_handler(event, context):
    jobs = cfg.get_jobs(event["pipeline"])
    for job in jobs:
        cfg.set_status(job["step_id"], "PENDING")
    roots = [j for j in jobs if not cfg.get_dependencies(j)]
    for job in roots:
        start_job(job)
    return {"started": [j["step_id"] for j in roots]}
