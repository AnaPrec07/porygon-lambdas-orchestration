# Resources (created by template.yaml)

## DynamoDB
- `databricks-job-config` (partition: `step_id`): the DAG, edited by hand or with `scripts/load_config.py`
- `pipeline-runs` (partition: `pk`, sort: `sk`): run state and attempt history
  - GSI `dbx-run-index` on `databricks_run_id`: maps a webhook to its step
  - GSI `active-index` on `active` (sparse): open runs and in-flight steps, read by the reconciler

## Lambda functions
- `WorkerFunction` (`src/worker.py`): the orchestrator, triggered by SQS
- `WebhookFunction` (`src/webhook.py`): Databricks webhook receiver, Function URL

## Messaging
- `Queue` + `DeadLetterQueue` (SQS), `AlertTopic` (SNS)
- EventBridge Scheduler: `DailyStartSchedule`, `ReconcileSchedule` (both send to the queue)

## Secrets Manager (created by hand, not by the template)
- `databricks-credentials`: `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `WEBHOOK_USER`, `WEBHOOK_PASSWORD`
