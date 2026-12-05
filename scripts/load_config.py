"""Load config/jobs.json into the DynamoDB config table.

Usage: python scripts/load_config.py [table_name]
"""
import json
import sys

import boto3

table_name = sys.argv[1] if len(sys.argv) > 1 else "databricks-job-config"
table = boto3.resource("dynamodb").Table(table_name)

with open("config/jobs.json") as f:
    for item in json.load(f):
        table.put_item(Item=item)
        print("loaded", item["job_name"])
