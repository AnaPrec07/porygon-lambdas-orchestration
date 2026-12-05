"""Tiny Databricks Jobs API 2.1 client (stdlib only, no extra dependencies)."""
import json
import os
import urllib.request

HOST = os.environ["DATABRICKS_HOST"].rstrip("/")  # e.g. https://adb-123.azuredatabricks.net
TOKEN = os.environ["DATABRICKS_TOKEN"]            # TODO: load from Secrets Manager in production


def _call(method: str, path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        f"{HOST}/api/2.1{path}",
        method=method,
        data=json.dumps(body).encode() if body else None,
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def run_now(job_id: int, job_parameters: dict | None = None) -> int:
    """Start a Databricks job and return its run_id."""
    body = {"job_id": job_id}
    if job_parameters:
        body["job_parameters"] = job_parameters
    return _call("POST", "/jobs/run-now", body)["run_id"]


def get_run_state(run_id: int) -> str:
    """Return a simplified state: RUNNING, SUCCESS or FAILED."""
    state = _call("GET", f"/jobs/runs/get?run_id={run_id}")["state"]
    if state.get("life_cycle_state") not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
        return "RUNNING"
    return "SUCCESS" if state.get("result_state") == "SUCCESS" else "FAILED"
