# porygon-lambdas-orchestration

Minimal orchestration of Databricks jobs driven by a DynamoDB configuration table.

```
EventBridge (cron) ──► TriggerFunction ──► Databricks run-now (root jobs)
                             │
                             ▼
                     DynamoDB config table  ◄── status updates
                             ▲
EventBridge (5 min) ─► MonitorFunction ──► Databricks runs/get + run-now (unblocked jobs)
```

## How it works

1. **Config table** (`databricks-job-config`): one item per job with its Databricks
   `job_id`, the `pipeline` it belongs to and the jobs it `depends_on`.
2. **TriggerFunction** (`src/trigger.py`): invoked with `{"pipeline": "daily"}`. Marks every
   job of the pipeline `PENDING` and starts the jobs that have no dependencies.
3. **MonitorFunction** (`src/monitor.py`): every 5 minutes it checks `RUNNING` jobs in
   Databricks, records `SUCCESS`/`FAILED`, and starts any `PENDING` job whose
   dependencies have all succeeded.

## Layout

```
src/databricks.py     Databricks Jobs API client (run_now, get_run_state)
src/config_table.py   DynamoDB reads/writes
src/trigger.py        Lambda: start a pipeline
src/monitor.py        Lambda: poll runs, start downstream jobs
config/jobs.json      Sample job configuration
scripts/load_config.py Upload the sample config to DynamoDB
template.yaml         AWS SAM: table, 2 lambdas, 2 schedules
```

## Deploy

```bash
sam build && sam deploy --guided   # asks for DatabricksHost / DatabricksToken
python scripts/load_config.py
```

Run a pipeline manually:

```bash
aws lambda invoke --function-name <TriggerFunctionName> --payload '{"pipeline":"daily"}' --cli-binary-format raw-in-base64-out out.json
```

## Next steps (not included, on purpose)

- Store the Databricks token in Secrets Manager.
- Retries / alerting on `FAILED` (e.g. SNS).
- Pagination of the DynamoDB scan if the table grows large.
