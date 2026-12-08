"""The only Lambda with orchestration logic. Triggered by SQS.

Message types (all JSON, all idempotent):
  {"type": "start",     "pipeline": "daily", "run_key": "2026-12-08", "params": {...}}   run_key optional
  {"type": "webhook",   "databricks_run_id": 123}      from webhook.py
  {"type": "evaluate",  "run_id": "RUN#daily#2026-12-08"}
  {"type": "reconcile"}                                 from EventBridge Scheduler
  {"type": "retry",     "run_id": ...}                  reopen every FAILED / CANCELED / SKIPPED step
  {"type": "rerun",     "run_id": ..., "step_id": ..., "cascade": true, "params": {...}}
  {"type": "cancel",    "run_id": ...}
"""
import hashlib
import json
import os
import time
from datetime import datetime, timezone

import boto3

import dag
import databricks
import state

sqs, sns = boto3.client("sqs"), boto3.client("sns")
QUEUE, TOPIC = os.environ["QUEUE_URL"], os.environ["ALERT_TOPIC_ARN"]
RETRY_DELAY = int(os.environ.get("RETRY_DELAY_SECONDS", "300"))  # wait before an automatic retry
STALE_CLAIM = int(os.environ.get("STALE_CLAIM_SECONDS", "120"))  # STARTING for longer = crashed worker


def handler(event, context):
    failures = []
    for rec in event["Records"]:
        try:
            handle(json.loads(rec["body"]))
        except Exception as e:  # noqa: BLE001 - report to SQS, which retries then dead-letters
            print(f"ERROR {rec['messageId']}: {e!r}")
            failures.append({"itemIdentifier": rec["messageId"]})
    return {"batchItemFailures": failures}  # needs ReportBatchItemFailures on the event source


def handle(msg: dict) -> None:
    {"start": start, "webhook": on_webhook, "evaluate": lambda m: advance(m["run_id"]),
     "reconcile": reconcile, "retry": retry_failed, "rerun": rerun, "cancel": cancel}[msg["type"]](msg)


def enqueue(msg: dict, delay: int = 0) -> None:
    sqs.send_message(QueueUrl=QUEUE, MessageBody=json.dumps(msg), DelaySeconds=min(delay, 900))


def notify(subject: str, message: str) -> None:
    sns.publish(TopicArn=TOPIC, Subject=subject[:99], Message=message)


# ---- start ----------------------------------------------------------------
def start(msg: dict) -> None:
    steps = state.load_pipeline(msg["pipeline"])
    dag.validate(steps)
    run_key = msg.get("run_key") or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    run_id = f"RUN#{msg['pipeline']}#{run_key}"
    params = {k: str(v) for k, v in msg.get("params", {}).items()}  # DynamoDB rejects floats
    params.setdefault("run_key", run_key)
    state.create_run(run_id, msg["pipeline"], steps, params)  # duplicate start = no-op
    advance(run_id)


# ---- the loop: read state, then do what the DAG allows ----------------------
def advance(run_id: str) -> None:
    meta, items = state.get_run(run_id)
    if meta is None or meta["status"] != "RUNNING":
        return
    for _ in range(len(items) + 1):  # each pass skips at least one step, so this always ends
        ready, skips = dag.plan(meta["dag"], {s: i["status"] for s, i in items.items()})
        if not skips:
            break
        for s in skips:
            state.skip(run_id, s)
        meta, items = state.get_run(run_id)
    for s in ready:
        if int(items[s].get("not_before", 0)) <= time.time():
            start_step(run_id, meta, items[s])
    if all(i["status"] in dag.TERMINAL for i in items.values()):
        ok = all(i["status"] == "SUCCEEDED" for i in items.values())
        state.close_run(run_id, "SUCCEEDED" if ok else "FAILED")
        notify(f"{run_id} {'SUCCEEDED' if ok else 'FAILED'}", json.dumps({s: i["status"] for s, i in items.items()}))


def token_for(run_id: str, sid: str, attempt: int) -> str:
    return hashlib.sha256(f"{run_id}|{sid}|{attempt}".encode()).hexdigest()  # 64 chars, Databricks max


def start_step(run_id: str, meta: dict, item: dict, reclaim: bool = False) -> None:
    sid = item["step_id"]
    token = token_for(run_id, sid, int(item["attempt"]))  # same attempt = same token, always
    if not reclaim and not state.claim(run_id, sid, token):
        return  # another worker owns it
    step = meta["dag"][sid]
    params = {**step.get("job_parameters", {}), **meta.get("params", {}), **item.get("params_override", {})}
    dbx = databricks.run_now(int(step["databricks_job_id"]), params, token)  # retry-safe via the token
    state.mark_running(run_id, sid, dbx)


# ---- completion -------------------------------------------------------------
def on_webhook(msg: dict) -> None:
    item = state.find_by_dbx_run(msg["databricks_run_id"])
    if item is None:
        print(f"unknown run {msg['databricks_run_id']} (manual run, or index lag); the reconciler covers it")
        return
    check_step(item)


def check_step(item: dict) -> None:
    run_id, sid = item["pk"], item["step_id"]
    outcome = databricks.get_outcome(int(item["databricks_run_id"]))  # always confirm; the webhook is a cue
    if outcome is None:
        return
    meta, _ = state.get_run(run_id)
    attempt = int(item["attempt"])
    retry = outcome == "FAILED" and attempt < int(meta["dag"][sid].get("max_attempts", 2))
    if retry:  # one atomic write: RUNNING -> PENDING (attempt + 1), so a crash cannot lose the retry
        won = state.reopen(run_id, sid, "RUNNING", not_before=int(time.time()) + RETRY_DELAY)
    else:
        won = state.finish(run_id, sid, outcome)
    if won:
        state.record_attempt(run_id, sid, attempt, item["databricks_run_id"], outcome)
        if outcome != "SUCCEEDED":
            notify(f"{sid} {outcome}", f"{run_id} attempt {attempt}" + (" - retry scheduled" if retry else ""))
        if retry:
            enqueue({"type": "evaluate", "run_id": run_id}, delay=RETRY_DELAY)
    advance(run_id)  # always, even when another worker won the race (fixes the redelivery stall)


# ---- safety net (every 5 min) --------------------------------------------------
def reconcile(_msg: dict) -> None:
    for item in state.active_items():
        try:
            if item["sk"] == "META":
                advance(item["pk"])  # lost evaluate messages, due retries
            elif item["status"] == "STARTING":
                if time.time() - int(item["claimed_at"]) > STALE_CLAIM:
                    meta, _ = state.get_run(item["pk"])
                    start_step(item["pk"], meta, item, reclaim=True)  # crashed between claim and run-now
            elif item["status"] == "RUNNING":
                check_step(item)  # lost webhook
        except Exception as e:  # noqa: BLE001 - one bad item must not block the rest
            print(f"ERROR reconcile {item['pk']} {item['sk']}: {e!r}")


# ---- manual operations (scripts/ctl.py) -------------------------------------------
def retry_failed(msg: dict) -> None:
    run_id = msg["run_id"]
    _, items = state.get_run(run_id)
    state.reopen_run(run_id)
    for i in items.values():
        if i["status"] in ("FAILED", "CANCELED", "SKIPPED"):
            state.reopen(run_id, i["step_id"], i["status"])
    advance(run_id)


def rerun(msg: dict) -> None:
    run_id, sid = msg["run_id"], msg["step_id"]
    meta, items = state.get_run(run_id)
    targets = [sid] + (dag.descendants(meta["dag"], sid) if msg.get("cascade", True) else [])
    state.reopen_run(run_id)
    if msg.get("params"):
        state.set_override(run_id, sid, {k: str(v) for k, v in msg["params"].items()})
    for s in targets:
        if items[s]["status"] in dag.TERMINAL:
            state.reopen(run_id, s, items[s]["status"])
    advance(run_id)


def cancel(msg: dict) -> None:
    run_id = msg["run_id"]
    _, items = state.get_run(run_id)
    for i in items.values():
        if i["status"] == "PENDING":
            state.skip(run_id, i["step_id"])
    for i in items.values():
        if i["status"] == "RUNNING":
            databricks.cancel(int(i["databricks_run_id"]))  # the webhook / reconciler records CANCELED
