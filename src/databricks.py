"""Tiny Databricks Jobs API 2.2 client (stdlib only, no extra dependencies)."""
import json
import urllib.request

from secret_manager import load_credentials


def _call(method: str, path: str, body: dict | None = None) -> dict:
    creds = load_credentials()
    host = creds["DATABRICKS_HOST"].rstrip("/")
    req = urllib.request.Request(
        f"{host}{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {creds['DATABRICKS_TOKEN']}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def run_now(job_id: int, params: dict, token: str) -> int:
    """Start a Databricks job and return its run_id. The same token always returns the same run."""
    body = {"job_id": job_id, "idempotency_token": token}
    if params:
        body["job_parameters"] = {k: str(v) for k, v in params.items()}
    return _call("POST", "/api/2.2/jobs/run-now", body)["run_id"]


def get_outcome(run_id: int) -> str | None:
    """None while active, else SUCCEEDED / FAILED / CANCELED.

    TODO: verify the termination codes against your workspace (see docs/DEMO.md, step 9).
    """
    st = _call("GET", f"/api/2.2/jobs/runs/get?run_id={run_id}")["status"]
    if st["state"] not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
        return None  # QUEUED, PENDING, BLOCKED, WAITING_FOR_RETRY, RUNNING, TERMINATING
    code = st.get("termination_details", {}).get("code")
    if code in ("SUCCESS", "SUCCESS_WITH_FAILURES"):  # policy choice: partial success counts as success
        return "SUCCEEDED"
    if code in ("CANCELED", "USER_CANCELED"):
        return "CANCELED"
    return "FAILED"  # includes SKIPPED / INTERNAL_ERROR: retryable infra outcomes


def cancel(run_id: int) -> None:
    _call("POST", "/api/2.2/jobs/runs/cancel", {"run_id": run_id})
