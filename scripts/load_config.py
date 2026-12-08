"""Load a jobs file (plain JSON list) into the config table.

Usage: python scripts/load_config.py [file] [table]
Defaults: config/jobs.json  databricks-job-config
"""
import json
import sys

import boto3

path = sys.argv[1] if len(sys.argv) > 1 else "config/jobs.json"
table = boto3.resource("dynamodb").Table(sys.argv[2] if len(sys.argv) > 2 else "databricks-job-config")
with open(path) as f:
    for item in json.load(f):
        table.put_item(Item=item)
        print("loaded", item["step_id"])
