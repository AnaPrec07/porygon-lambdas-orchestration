"""Databricks webhook receiver (Lambda Function URL). Checks auth, enqueues, returns 200 fast.

All real work happens in worker.py. Databricks may deliver duplicates or none at all; both are safe.
"""
import base64
import hmac
import json
import os

import boto3

from secret_manager import load_credentials

sqs = boto3.client("sqs")


def handler(event, context):
    creds = load_credentials()
    expected = "Basic " + base64.b64encode(f"{creds['WEBHOOK_USER']}:{creds['WEBHOOK_PASSWORD']}".encode()).decode()
    if not hmac.compare_digest(event.get("headers", {}).get("authorization", ""), expected):
        return {"statusCode": 401}
    body = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode()
    payload = json.loads(body)
    run_id = payload.get("run", {}).get("run_id")  # TODO: confirm the payload shape (docs/DEMO.md, step 9)
    if run_id is None:
        print(f"ignored webhook without run.run_id: {sorted(payload)}")
        return {"statusCode": 200}  # a 4xx would only make Databricks retry
    sqs.send_message(QueueUrl=os.environ["QUEUE_URL"], MessageBody=json.dumps(
        {"type": "webhook", "databricks_run_id": run_id, "event_type": payload.get("event_type")}))
    return {"statusCode": 200}
