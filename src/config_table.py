"""Access to the DynamoDB configuration table.

One item per job:
    step_id          (PK, str)   logical name, e.g. "bronze_ingest"
    pipeline          (str)       group of jobs triggered together, e.g. "daily"
    databricks_job_id (number)    Databricks job id
    depends_on        (list[str]) step_ids that must succeed first ([] or [""] = root)
    job_parameters    (map)       optional parameters passed to run-now
    enabled           (bool)
    -- runtime fields written by the lambdas --
    last_run_id       (number)
    last_status       (str)       RUNNING | SUCCESS | FAILED
"""
import os

import boto3
from boto3.dynamodb.conditions import Attr

table = boto3.resource("dynamodb").Table("databricks-job-config")


def get_jobs(pipeline: str) -> list[dict]:
    resp = table.scan(FilterExpression=Attr("pipeline").eq(pipeline) & Attr("enabled").eq(True))
    return resp["Items"]  # small config table: a single scan page is enough


def get_dependencies(job: dict) -> list[str]:
    """depends_on without blank entries, so [""] counts as 'no dependencies'."""
    return [d for d in job.get("depends_on", []) if d]


def get_running_jobs() -> list[dict]:
    return table.scan(FilterExpression=Attr("last_status").eq("RUNNING"))["Items"]


def set_status(step_id: str, status: str, run_id: int | None = None) -> None:
    expr, values = "SET last_status = :s", {":s": status}
    if run_id is not None:
        expr += ", last_run_id = :r"
        values[":r"] = run_id
    table.update_item(Key={"step_id": step_id}, UpdateExpression=expr, ExpressionAttributeValues=values)
