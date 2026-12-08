"""Create one Databricks job per step in config/jobs.json and write the real job ids to a new file.

Needs DATABRICKS_HOST and DATABRICKS_TOKEN in the environment. UNTESTED against a live workspace:
if the API rejects the payload, create the jobs in the UI instead (docs/DEMO.md, step 5).

  python scripts/create_demo_jobs.py --notebook /Users/you@example.com/porygon_demo_step \
      --destination-id <webhook destination id> [--cluster-id <existing cluster>] [--out config/jobs.local.json]

Without --cluster-id the tasks run on serverless compute (the workspace must have it enabled).
"""
import argparse
import json
import os
import urllib.request

ap = argparse.ArgumentParser()
ap.add_argument("--notebook", required=True)
ap.add_argument("--destination-id", required=True)
ap.add_argument("--cluster-id")
ap.add_argument("--src", default="config/jobs.json")
ap.add_argument("--out", default="config/jobs.local.json")
args = ap.parse_args()

host, token = os.environ["DATABRICKS_HOST"].rstrip("/"), os.environ["DATABRICKS_TOKEN"]


def create(payload: dict) -> int:
    req = urllib.request.Request(f"{host}/api/2.2/jobs/create", data=json.dumps(payload).encode(), method="POST",
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())["job_id"]


steps = json.load(open(args.src))
for step in steps:
    task = {"task_key": "main", "notebook_task": {"notebook_path": args.notebook}}
    if args.cluster_id:
        task["existing_cluster_id"] = args.cluster_id
    dest = [{"id": args.destination_id}]
    step["databricks_job_id"] = create({
        "name": f"porygon-demo-{step['step_id']}",
        "max_concurrent_runs": 2,
        "tasks": [task],
        "parameters": [{"name": n, "default": d} for n, d in
                       [("step_id", step["step_id"]), ("run_key", ""), ("run_date", ""), ("fail", "false"), ("sleep_seconds", "20")]],
        "webhook_notifications": {"on_success": dest, "on_failure": dest},
    })
    print(step["step_id"], "->", step["databricks_job_id"])

json.dump(steps, open(args.out, "w"), indent=2)
print("wrote", args.out)
