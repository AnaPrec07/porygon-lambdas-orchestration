"""Lambda 2 - check running jobs and start the ones whose dependencies are done.

Runs every few minutes (EventBridge rate schedule). Event content is ignored.
"""
import databricks
import config_table as cfg
from trigger import start_job


def handler(event, context):
    finished_pipelines = set()

    # 1. Refresh the status of everything that is running.
    for job in cfg.get_running_jobs():
        status = databricks.get_run_state(int(job["last_run_id"]))
        if status != "RUNNING":
            cfg.set_status(job["job_name"], status)
            finished_pipelines.add(job["pipeline"])
            print(f"{job['job_name']} finished: {status}")

    # 2. For each pipeline that progressed, start the jobs that are now unblocked.
    started = []
    for pipeline in finished_pipelines:
        jobs = cfg.get_pipeline_jobs(pipeline)
        status = {j["job_name"]: j.get("last_status") for j in jobs}
        for job in jobs:
            deps = job.get("depends_on") or []
            if status[job["job_name"]] == "PENDING" and deps and all(status.get(d) == "SUCCESS" for d in deps):
                start_job(job)
                started.append(job["job_name"])
            # A failed dependency leaves downstream jobs PENDING (no retry - keep it simple).

    return {"started": started}
