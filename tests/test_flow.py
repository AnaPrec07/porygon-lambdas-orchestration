"""End-to-end flow: real worker + state code on moto (DynamoDB, SQS, SNS), fake Databricks."""
import importlib
import json
import pathlib
import sys
import types

import boto3
import pytest
from moto import mock_aws

RUN = "RUN#daily#t1"
ALL = ["bronze_ingestion", "silver_average_rating", "silver_user_categories",
       "gold_property_type_ratings", "gold_user_category_summary", "gold_engagement_kpis"]


class FakeDatabricks(types.ModuleType):
    def __init__(self):
        super().__init__("databricks")
        self.by_token, self.outcomes, self.calls, self.cancelled = {}, {}, [], []

    def run_now(self, job_id, params, token):
        self.calls.append((job_id, dict(params), token))
        if token not in self.by_token:  # Databricks semantics: same token, same run
            self.by_token[token] = 1000 + len(self.by_token)
            self.outcomes[self.by_token[token]] = None
        return self.by_token[token]

    def get_outcome(self, run_id):
        return self.outcomes[run_id]

    def cancel(self, run_id):
        self.cancelled.append(run_id)


class Env:
    def __init__(self, worker, state, dbx):
        self.worker, self.state, self.dbx = worker, state, dbx
        self.sqs = boto3.client("sqs")

    def send(self, **msg):
        self.sqs.send_message(QueueUrl=self.worker.QUEUE, MessageBody=json.dumps(msg))

    def pump(self):
        while True:
            msgs = self.sqs.receive_message(QueueUrl=self.worker.QUEUE, MaxNumberOfMessages=10).get("Messages", [])
            if not msgs:
                return
            for m in msgs:
                out = self.worker.handler({"Records": [{"messageId": m["MessageId"], "body": m["Body"]}]}, None)
                assert out["batchItemFailures"] == []
                self.sqs.delete_message(QueueUrl=self.worker.QUEUE, ReceiptHandle=m["ReceiptHandle"])

    def start(self, **extra):
        self.send(type="start", pipeline="daily", run_key="t1", **extra)
        self.pump()

    def status(self):
        _, items = self.state.get_run(RUN)
        return {s: i["status"] for s, i in items.items()}

    def run_id_of(self, step):
        return self.state.get_run(RUN)[1][step]["databricks_run_id"]

    def finish(self, step, outcome="SUCCEEDED"):
        """Databricks finishes the step's current run and sends the webhook."""
        rid = int(self.run_id_of(step))
        self.dbx.outcomes[rid] = outcome
        self.send(type="webhook", databricks_run_id=rid)
        self.pump()

    def meta(self):
        return self.state.get_run(RUN)[0]


@pytest.fixture
def env(monkeypatch):
    for k, v in {"AWS_DEFAULT_REGION": "us-east-1", "AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x",
                 "CONFIG_TABLE": "cfg", "RUNS_TABLE": "runs"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        ddb, sqs, sns = boto3.client("dynamodb"), boto3.client("sqs"), boto3.client("sns")
        ddb.create_table(TableName="cfg", BillingMode="PAY_PER_REQUEST",
                         AttributeDefinitions=[{"AttributeName": "step_id", "AttributeType": "S"}],
                         KeySchema=[{"AttributeName": "step_id", "KeyType": "HASH"}])
        ddb.create_table(
            TableName="runs", BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"},
                                  {"AttributeName": "databricks_run_id", "AttributeType": "N"},
                                  {"AttributeName": "active", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
            GlobalSecondaryIndexes=[
                {"IndexName": "dbx-run-index", "KeySchema": [{"AttributeName": "databricks_run_id", "KeyType": "HASH"}],
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "active-index", "KeySchema": [{"AttributeName": "active", "KeyType": "HASH"}],
                 "Projection": {"ProjectionType": "ALL"}}])
        monkeypatch.setenv("QUEUE_URL", sqs.create_queue(QueueName="q")["QueueUrl"])
        monkeypatch.setenv("ALERT_TOPIC_ARN", sns.create_topic(Name="alerts")["TopicArn"])

        dbx = FakeDatabricks()
        monkeypatch.setitem(sys.modules, "databricks", dbx)
        for m in ("state", "worker"):
            sys.modules.pop(m, None)
        state, worker = importlib.import_module("state"), importlib.import_module("worker")
        monkeypatch.setattr(worker, "RETRY_DELAY", 0)
        for item in json.loads(pathlib.Path("config/jobs.json").read_text()):
            state.config.put_item(Item=item)
        yield Env(worker, state, dbx)
        for m in ("state", "worker"):
            sys.modules.pop(m, None)


def test_happy_path_fan_in(env):
    env.start()
    assert env.status()["bronze_ingestion"] == "RUNNING"
    assert env.status()["silver_average_rating"] == "PENDING"

    env.finish("bronze_ingestion")
    s = env.status()
    assert s["silver_average_rating"] == s["silver_user_categories"] == "RUNNING"

    env.finish("silver_average_rating")
    s = env.status()
    assert s["gold_property_type_ratings"] == "RUNNING"
    assert s["gold_engagement_kpis"] == "PENDING"  # still waiting for the other silver

    env.finish("silver_user_categories")
    s = env.status()
    assert s["gold_user_category_summary"] == s["gold_engagement_kpis"] == "RUNNING"

    for g in ("gold_property_type_ratings", "gold_user_category_summary", "gold_engagement_kpis"):
        env.finish(g)
    assert set(env.status().values()) == {"SUCCEEDED"}
    assert env.meta()["status"] == "SUCCEEDED"
    assert "active" not in env.meta()


def test_duplicate_start_and_webhook_start_each_job_once(env):
    env.start()
    env.start()  # duplicate scheduler delivery
    rid = int(env.run_id_of("bronze_ingestion"))
    env.dbx.outcomes[rid] = "SUCCEEDED"
    for _ in range(3):  # duplicate webhooks
        env.send(type="webhook", databricks_run_id=rid)
    env.pump()
    assert len({c[2] for c in env.dbx.calls}) == len(env.dbx.calls) == 3  # bronze + 2 silvers, once each


def test_params_reach_databricks(env):
    env.start(params={"run_date": "2026-11-30"})
    assert env.dbx.calls[0][1] == {"run_date": "2026-11-30", "run_key": "t1"}


def test_failure_retries_then_skips_descendants(env):
    env.start()
    env.finish("bronze_ingestion")
    first_token = [c[2] for c in env.dbx.calls if c[0] == 222][0]
    env.finish("silver_average_rating", "FAILED")  # attempt 1 -> automatic retry
    item = env.state.get_run(RUN)[1]["silver_average_rating"]
    assert item["status"] == "RUNNING" and int(item["attempt"]) == 2
    assert [c[2] for c in env.dbx.calls if c[0] == 222][1] != first_token  # new attempt, new token

    env.finish("silver_average_rating", "FAILED")  # attempt 2 -> give up
    env.finish("silver_user_categories")
    s = env.status()
    assert s["silver_average_rating"] == "FAILED"
    assert s["gold_property_type_ratings"] == s["gold_engagement_kpis"] == "SKIPPED"
    assert s["gold_user_category_summary"] == "RUNNING"  # the healthy branch carries on
    env.finish("gold_user_category_summary")
    assert env.meta()["status"] == "FAILED"


def test_retry_failed_resumes_run(env):
    env.start()
    env.finish("bronze_ingestion")
    env.finish("silver_average_rating", "FAILED")
    env.finish("silver_average_rating", "FAILED")
    env.finish("silver_user_categories")
    env.finish("gold_user_category_summary")
    assert env.meta()["status"] == "FAILED"

    env.send(type="retry", run_id=RUN)
    env.pump()
    assert env.meta()["status"] == "RUNNING"
    assert env.status()["silver_average_rating"] == "RUNNING"
    assert env.status()["silver_user_categories"] == "SUCCEEDED"  # untouched


def test_rerun_one_step_without_cascade_and_with_override(env):
    env.start()
    for s in ("bronze_ingestion", "silver_average_rating", "silver_user_categories"):
        env.finish(s)
    for s in ("gold_property_type_ratings", "gold_user_category_summary", "gold_engagement_kpis"):
        env.finish(s)
    assert env.meta()["status"] == "SUCCEEDED"

    env.send(type="rerun", run_id=RUN, step_id="silver_average_rating", cascade=False, params={"run_date": "2026-11-01"})
    env.pump()
    s = env.status()
    assert s["silver_average_rating"] == "RUNNING"
    assert s["gold_property_type_ratings"] == "SUCCEEDED"  # descendants left alone
    assert env.dbx.calls[-1][1]["run_date"] == "2026-11-01"
    env.finish("silver_average_rating")
    assert env.meta()["status"] == "SUCCEEDED"


def test_rerun_with_cascade_reopens_descendants(env):
    env.start()
    for s in ("bronze_ingestion", "silver_average_rating", "silver_user_categories"):
        env.finish(s)
    for s in ("gold_property_type_ratings", "gold_user_category_summary", "gold_engagement_kpis"):
        env.finish(s)
    env.send(type="rerun", run_id=RUN, step_id="silver_average_rating")
    env.pump()
    s = env.status()
    assert s["silver_average_rating"] == "RUNNING"
    assert s["gold_property_type_ratings"] == s["gold_engagement_kpis"] == "PENDING"
    assert s["gold_user_category_summary"] == "SUCCEEDED"  # not downstream of the rerun step


def test_reconciler_recovers_a_lost_webhook(env):
    env.start()
    env.dbx.outcomes[int(env.run_id_of("bronze_ingestion"))] = "SUCCEEDED"  # no webhook sent
    env.send(type="reconcile")
    env.pump()
    assert env.status()["silver_average_rating"] == "RUNNING"


def test_reconciler_redrives_a_crashed_claim(env, monkeypatch):
    monkeypatch.setattr(env.worker, "STALE_CLAIM", -1)
    env.start()
    meta, items = env.state.get_run(RUN)
    token = env.worker.token_for(RUN, "bronze_ingestion", 1)
    # simulate: another step claimed but the worker died before run-now
    env.state.runs.update_item(Key={"pk": RUN, "sk": "STEP#bronze_ingestion"},
                               UpdateExpression="SET #s = :s, claimed_at = :c REMOVE databricks_run_id",
                               ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":s": "STARTING", ":c": 1})
    env.dbx.calls.clear()
    env.send(type="reconcile")
    env.pump()
    assert env.status()["bronze_ingestion"] == "RUNNING"
    assert [c[2] for c in env.dbx.calls] == [token]  # same deterministic token


def test_redelivered_completion_still_advances(env, monkeypatch):
    """A worker that recorded the result but died before starting downstream steps must not stall the run."""
    env.start()
    rid = int(env.run_id_of("bronze_ingestion"))
    env.dbx.outcomes[rid] = "SUCCEEDED"
    env.state.finish(RUN, "bronze_ingestion", "SUCCEEDED")  # result recorded, downstream never started
    env.send(type="webhook", databricks_run_id=rid)  # redelivery: finish() now loses the race
    env.pump()
    assert env.status()["silver_average_rating"] == "RUNNING"


def test_unknown_webhook_is_ignored(env):
    env.start()
    env.send(type="webhook", databricks_run_id=999999)
    env.pump()  # asserts no batch failures


def test_cancel(env):
    env.start()
    env.send(type="cancel", run_id=RUN)
    env.pump()
    assert env.dbx.cancelled == [int(env.run_id_of("bronze_ingestion"))]
    assert env.status()["silver_average_rating"] == "SKIPPED"


def test_invalid_config_is_rejected_at_start(env):
    env.state.config.update_item(Key={"step_id": "silver_average_rating"},
                                 UpdateExpression="SET enabled = :f", ExpressionAttributeValues={":f": False})
    with pytest.raises(ValueError, match="unknown or disabled"):
        env.worker.start({"pipeline": "daily", "run_key": "bad"})
