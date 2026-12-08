"""DynamoDB access. Every state change is a conditional write, so overlapping workers are safe.

Tables
  config (databricks-job-config)  pk step_id        the DAG, static, no runtime fields
  runs   (pipeline-runs)          pk, sk            RUN#<pipeline>#<run_key>
      sk = META                   run header: status, dag snapshot, params, active="1" while open
      sk = STEP#<step_id>         current step state (PENDING/STARTING/RUNNING/SUCCEEDED/FAILED/CANCELED/SKIPPED)
      sk = ATT#<step_id>#<nnn>    immutable attempt history
      GSI dbx-run-index           databricks_run_id        webhook -> step
      GSI active-index            active                   sparse: open runs and in-flight steps
"""
import os
import time

import boto3
from boto3.dynamodb.conditions import Attr, Key

ddb = boto3.resource("dynamodb")
config = ddb.Table(os.environ["CONFIG_TABLE"])
runs = ddb.Table(os.environ["RUNS_TABLE"])
Failed = ddb.meta.client.exceptions.ConditionalCheckFailedException


def _cond(fn, **kw) -> bool:
    """Run a conditional write. False means another worker got there first."""
    try:
        fn(**kw)
        return True
    except Failed:
        return False


def _query_all(table, **kw) -> list[dict]:
    items = []
    while True:
        page = table.query(**kw)
        items += page["Items"]
        if "LastEvaluatedKey" not in page:
            return items
        kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]


# ---- config ---------------------------------------------------------------
def load_pipeline(pipeline: str) -> dict[str, dict]:
    items, kw = [], {"FilterExpression": Attr("pipeline").eq(pipeline) & Attr("enabled").eq(True)}
    while True:
        page = config.scan(**kw)
        items += page["Items"]
        if "LastEvaluatedKey" not in page:
            return {i["step_id"]: i for i in items}
        kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]


# ---- runs -----------------------------------------------------------------
def create_run(run_id: str, pipeline: str, steps: dict, params: dict) -> None:
    """Idempotent: a duplicate start message only fills in what is missing."""
    _cond(runs.put_item,
          Item={"pk": run_id, "sk": "META", "pipeline": pipeline, "status": "RUNNING",
                "dag": steps, "params": params, "active": "1", "created_at": int(time.time())},
          ConditionExpression="attribute_not_exists(pk)")
    for sid in steps:
        _cond(runs.put_item,
              Item={"pk": run_id, "sk": f"STEP#{sid}", "step_id": sid, "status": "PENDING", "attempt": 1},
              ConditionExpression="attribute_not_exists(pk)")


def get_run(run_id: str) -> tuple[dict | None, dict[str, dict]]:
    """Strongly consistent read of the whole run: header and step items."""
    items = _query_all(runs, KeyConditionExpression=Key("pk").eq(run_id), ConsistentRead=True)
    meta = next((i for i in items if i["sk"] == "META"), None)
    return meta, {i["step_id"]: i for i in items if i["sk"].startswith("STEP#")}


def close_run(run_id: str, status: str) -> None:
    runs.update_item(Key={"pk": run_id, "sk": "META"}, UpdateExpression="SET #s = :s REMOVE active",
                     ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":s": status})


def reopen_run(run_id: str) -> None:
    runs.update_item(Key={"pk": run_id, "sk": "META"}, UpdateExpression="SET #s = :s, active = :a",
                     ExpressionAttributeNames={"#s": "status"},
                     ExpressionAttributeValues={":s": "RUNNING", ":a": "1"})


# ---- step transitions (each one expects a current status) ------------------
def _move(run_id, sid, frm, to, extra_set="", extra_vals=None, remove="") -> bool:
    return _cond(
        runs.update_item,
        Key={"pk": run_id, "sk": f"STEP#{sid}"},
        UpdateExpression=f"SET #s = :to{extra_set}" + (f" REMOVE {remove}" if remove else ""),
        ConditionExpression="#s = :frm",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":to": to, ":frm": frm, **(extra_vals or {})},
    )


def claim(run_id, sid, token) -> bool:
    return _move(run_id, sid, "PENDING", "STARTING", ", idem_token = :t, claimed_at = :n, active = :a",
                 {":t": token, ":n": int(time.time()), ":a": "1"})


def mark_running(run_id, sid, dbx_run_id) -> bool:
    return _move(run_id, sid, "STARTING", "RUNNING", ", databricks_run_id = :r", {":r": dbx_run_id})


def finish(run_id, sid, outcome) -> bool:
    return _move(run_id, sid, "RUNNING", outcome, remove="active")


def skip(run_id, sid) -> bool:
    return _move(run_id, sid, "PENDING", "SKIPPED")


def reopen(run_id, sid, frm, not_before=0) -> bool:
    """New attempt (so a new idempotency token). Used by automatic retries and manual reruns."""
    return _move(run_id, sid, frm, "PENDING", ", attempt = attempt + :one, not_before = :nb",
                 {":one": 1, ":nb": not_before}, remove="databricks_run_id, active")


def set_override(run_id, sid, params: dict) -> None:
    runs.update_item(Key={"pk": run_id, "sk": f"STEP#{sid}"}, UpdateExpression="SET params_override = :p",
                     ExpressionAttributeValues={":p": params})


def record_attempt(run_id, sid, attempt, dbx_run_id, outcome) -> None:
    runs.put_item(Item={"pk": run_id, "sk": f"ATT#{sid}#{int(attempt):03d}", "step_id": sid,
                        "attempt": int(attempt), "dbx_run_id": dbx_run_id,  # not the indexed attribute name
                        "outcome": outcome, "ended_at": int(time.time())})


# ---- lookups ---------------------------------------------------------------
def find_by_dbx_run(dbx_run_id: int) -> dict | None:
    """GSI reads are eventually consistent: callers must tolerate a miss."""
    items = runs.query(IndexName="dbx-run-index",
                       KeyConditionExpression=Key("databricks_run_id").eq(dbx_run_id))["Items"]
    return items[0] if items else None


def active_items() -> list[dict]:
    return _query_all(runs, IndexName="active-index", KeyConditionExpression=Key("active").eq("1"))
