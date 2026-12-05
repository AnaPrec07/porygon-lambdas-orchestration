"""Access to the DynamoDB configuration table.

One item per job:
    job_name          (PK, str)   logical name, e.g. "bronze_ingest"
    pipeline          (str)       group of jobs triggered together, e.g. "daily"
    databricks_job_id (number)    Databricks job id
    depends_on        (list[str]) job_names that must succeed first ([] = root job)
    job_parameters    (map)       optional parameters passed to run-now
    enabled           (bool)
    -- runtime fields written by the lambdas --
    last_run_id       (number)
    last_status       (str)       RUNNING | SUCCESS | FAILED
"""
import os

import boto3
from boto3.dynamodb.conditions import Attr

table = boto3.resource("dynamodb").Table(os.environ["CONFIG_TABLE"])


def get_pipeline_jobs(pipeline: str) -> list[dict]:
    resp = table.scan(FilterExpression=Attr("pipeline").eq(pipeline) & Attr("enabled").eq(True))
    return resp["Items"]  # small config table: a single scan page is enough


def get_running_jobs() -> list[dict]:
    return table.scan(FilterExpression=Attr("last_status").eq("RUNNING"))["Items"]


def set_status(job_name: str, status: str, run_id: int | None = None) -> None:
    expr, values = "SET last_status = :s", {":s": status}
    if run_id is not None:
        expr += ", last_run_id = :r"
        values[":r"] = run_id
    table.update_item(Key={"job_name": job_name}, UpdateExpression=expr, ExpressionAttributeValues=values)
