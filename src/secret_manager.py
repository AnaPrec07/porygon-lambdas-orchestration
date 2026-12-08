import json
import os
from functools import lru_cache

import boto3


@lru_cache(maxsize=1)
def load_credentials() -> dict:
    """Fetch the Databricks credentials secret once per container and cache it."""
    sm = boto3.client("secretsmanager")
    secret_id = os.environ.get("DATABRICKS_SECRET_ID", "databricks-credentials")
    response = sm.get_secret_value(SecretId=secret_id)
    return json.loads(response["SecretString"])
