# Demo: run the six-step pipeline end to end

You will deploy the stack, create six small Databricks jobs, run the pipeline, then break a step, retry it, rerun
one step, and lose a webhook on purpose. Count on about an hour. Cost is a few cents of AWS plus Databricks
compute for six 20-second notebook runs.

You need: an AWS account and credentials, the AWS CLI and SAM CLI, Python 3.12+, a Databricks workspace with a
personal access token and permission to create jobs and notification destinations.

## 1. Run the tests locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```

All tests should pass before you deploy anything.

## 2. Create the credentials secret

Put your values in a temporary file so they stay out of your shell history. `WEBHOOK_PASSWORD` is any long random string.

```bash
cat > /tmp/secret.json <<'JSON'
{"DATABRICKS_HOST": "https://<your-workspace>.cloud.databricks.com",
 "DATABRICKS_TOKEN": "dapi...",
 "WEBHOOK_USER": "orchestrator",
 "WEBHOOK_PASSWORD": "<long random string>"}
JSON
aws secretsmanager create-secret --name databricks-credentials --secret-string file:///tmp/secret.json
rm /tmp/secret.json
```

## 3. Deploy

The demo disables the daily schedule and shortens the retry wait to 30 seconds. The 5-minute reconciler stays on.

```bash
sam build
sam deploy --guided --stack-name porygon-demo \
  --parameter-overrides DailyScheduleState=DISABLED RetryDelaySeconds=30
```

Accept the defaults and allow SAM to create IAM roles. Then read the outputs:

```bash
aws cloudformation describe-stacks --stack-name porygon-demo --query "Stacks[0].Outputs" --output table
export QUEUE_URL=$(aws cloudformation describe-stacks --stack-name porygon-demo \
  --query "Stacks[0].Outputs[?OutputKey=='QueueUrl'].OutputValue" --output text)
```

Optional, to receive failure emails:

```bash
aws sns subscribe --topic-arn <AlertTopicArn output> --protocol email --notification-endpoint <your email>
```

## 4. Connect Databricks to the webhook

1. Upload the notebook (or import `demo/step_notebook.py` in the workspace UI):

   ```bash
   databricks workspace import /Users/<you>/porygon_demo_step --file demo/step_notebook.py \
     --format SOURCE --language PYTHON --overwrite
   ```

2. In Databricks, open Settings -> Notifications -> Add destination -> Webhook. Use the `WebhookUrl` output as the
   URL and the `WEBHOOK_USER` / `WEBHOOK_PASSWORD` from step 2 as the basic-auth credentials. Save it and copy the
   destination id (it is in the page URL once saved).

## 5. Create the six jobs

The script creates `porygon-demo-<step>` jobs and writes the real ids to `config/jobs.local.json` (git-ignored).
Leave out `--cluster-id` to use serverless compute.

```bash
export DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=dapi...
python scripts/create_demo_jobs.py --notebook /Users/<you>/porygon_demo_step \
  --destination-id <destination id> [--cluster-id <cluster id>]
```

If the API rejects the payload, create six jobs in the UI instead. Each needs: a notebook task on the notebook above,
job parameters `step_id` (set to the step name), `run_key`, `run_date`, `fail` (default `false`) and `sleep_seconds`
(default `20`), and the webhook destination on both `on_success` and `on_failure`. Put their ids in a copy of `config/jobs.json`.

## 6. Load the DAG

```bash
python scripts/load_config.py config/jobs.local.json
```

## 7. Demo A: happy path

```bash
python scripts/ctl.py start daily --run-key demo1
python scripts/status.py "RUN#daily#demo1"
```

Run `status.py` every 15 seconds or so. Expected, in about two minutes:

1. `bronze_ingestion` is `RUNNING`, the rest `PENDING`.
2. About 20 s later both silver steps start (the webhook triggered the worker, no waiting for a poll).
3. When `silver_average_rating` finishes, `gold_property_type_ratings` starts. `gold_engagement_kpis` stays
   `PENDING` until the other silver finishes: that is the fan-in.
4. The run header turns `SUCCEEDED` and every step shows `SUCCEEDED`.

Follow the logs while you wait:

```bash
sam logs --stack-name porygon-demo --name WorkerFunction --tail
```

## 8. Check the attempt history

```bash
aws dynamodb query --table-name pipeline-runs \
  --key-condition-expression "pk = :p AND begins_with(sk, :a)" \
  --expression-attribute-values '{":p":{"S":"RUN#daily#demo1"},":a":{"S":"ATT#"}}' \
  --query "Items[].[step_id.S, attempt.N, outcome.S, dbx_run_id.N]" --output table
```

## 9. Verify the two unverified assumptions

Open the Databricks run page of any step, then the CloudWatch logs of both Lambdas.

- **Webhook payload:** the webhook Lambda should enqueue messages and the worker should start the next step.
  If the logs show `ignored webhook without run.run_id: [...]`, those listed keys are the real payload shape:
  fix the lookup in `src/webhook.py`.
- **Termination codes:** run `databricks runs get --run-id <id>` (or `GET /api/2.2/jobs/runs/get`) for a succeeded
  step and, after step 10, a failed one. Compare `status.termination_details.code` with the codes handled in
  `get_outcome` in `src/databricks.py`.

## 10. Demo B: failure, automatic retry, skipped descendants

Make one step fail every time, then start a new run:

```bash
aws dynamodb update-item --table-name databricks-job-config \
  --key '{"step_id":{"S":"silver_average_rating"}}' \
  --update-expression "SET job_parameters = :p" \
  --expression-attribute-values '{":p":{"M":{"fail":{"S":"true"}}}}'
python scripts/ctl.py start daily --run-key demo2
python scripts/status.py "RUN#daily#demo2"
```

Expected:

- `silver_average_rating` fails, shows `attempt 2` after about 30 seconds (a new Databricks run), and fails again.
- It ends `FAILED`. `gold_property_type_ratings` and `gold_engagement_kpis` become `SKIPPED`.
- The other branch (`silver_user_categories` -> `gold_user_category_summary`) still completes.
- The run header ends `FAILED` and you get alert emails if you subscribed.

## 11. Demo C: fix and resume

Config edits do not change a run that already started (it keeps its DAG snapshot), so override the parameter on the rerun:

```bash
python scripts/ctl.py rerun "RUN#daily#demo2" silver_average_rating --param fail=false
python scripts/status.py "RUN#daily#demo2"
```

The failed step and its skipped descendants reopen, the finished branch is untouched, and the run ends `SUCCEEDED`.
Put the config back for later runs:

```bash
aws dynamodb update-item --table-name databricks-job-config \
  --key '{"step_id":{"S":"silver_average_rating"}}' --update-expression "REMOVE job_parameters"
```

## 12. Demo D: rerun one step and backfill

```bash
python scripts/ctl.py rerun "RUN#daily#demo1" silver_user_categories --no-cascade --param run_date=2026-11-01
python scripts/ctl.py start daily --run-key backfill-2026-11-30 --param run_date=2026-11-30
```

The first reruns a single step and leaves its descendants alone. The second is a full new run with its own parameters.

## 13. Demo E: lose the webhook on purpose

Block the webhook Lambda so Databricks cannot deliver, then run:

```bash
WEBHOOK_FN=$(aws lambda list-functions --query "Functions[?contains(FunctionName,'WebhookFunction')].FunctionName" --output text)
aws lambda put-function-concurrency --function-name "$WEBHOOK_FN" --reserved-concurrent-executions 0
python scripts/ctl.py start daily --run-key demo3
```

`bronze_ingestion` finishes in Databricks but the pipeline waits. Within 5 minutes the reconciler notices and moves on.
You can trigger it sooner with `python scripts/ctl.py reconcile`. Restore the webhook:

```bash
aws lambda put-function-concurrency --function-name "$WEBHOOK_FN" --reserved-concurrent-executions 5
```

## 14. Check the dead-letter queue

It should be empty. Any message there is an error the worker could not handle:

```bash
aws sqs get-queue-attributes --queue-url <DeadLetterQueueUrl output> --attribute-names ApproximateNumberOfMessages
```

## 15. Clean up

```bash
sam delete --stack-name porygon-demo
aws secretsmanager delete-secret --secret-id databricks-credentials --force-delete-without-recovery
```

Delete the six `porygon-demo-*` jobs, the notebook and the webhook destination in Databricks.
