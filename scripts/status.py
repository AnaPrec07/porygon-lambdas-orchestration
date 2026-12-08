"""Show a run and its steps.  python scripts/status.py RUN#daily#demo1 [runs-table]"""
import sys

import boto3
from boto3.dynamodb.conditions import Key

table = boto3.resource("dynamodb").Table(sys.argv[2] if len(sys.argv) > 2 else "pipeline-runs")
items = table.query(KeyConditionExpression=Key("pk").eq(sys.argv[1]), ConsistentRead=True)["Items"]
for i in items:
    if i["sk"] == "META":
        print(f"{i['pk']}  run status: {i['status']}  params: {dict(i.get('params', {}))}")
print(f"{'step':32} {'status':10} attempt  databricks_run_id")
for i in sorted((i for i in items if i["sk"].startswith("STEP#")), key=lambda i: i["step_id"]):
    print(f"{i['step_id']:32} {i['status']:10} {int(i['attempt']):<7}  {i.get('databricks_run_id', '-')}")
