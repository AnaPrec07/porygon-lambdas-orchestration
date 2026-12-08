# porygon-lambdas-orchestration

Orchestrate separate Databricks jobs from a DAG stored in DynamoDB, with per-step retries and reruns
(no "job of jobs"). Serverless on AWS: two Lambdas, one queue, two DynamoDB tables.

```
Databricks job ──webhook──► webhook Lambda (Basic auth) ──┐
EventBridge Scheduler: daily start ───────────────────────┤
EventBridge Scheduler: reconcile every 5 min ─────────────┼──► SQS (+DLQ) ──► worker Lambda ──► Databricks Jobs API 2.2
scripts/ctl.py: start / retry / rerun / cancel ───────────┘                      │
                                                                                 ├──► DynamoDB: config (DAG) + pipeline-runs (state)
                                                                                 └──► SNS: alerts
```

## How it works

- **`databricks-job-config`** holds the DAG: one item per step (`step_id`, `pipeline`, `databricks_job_id`,
  `depends_on`, optional `job_parameters`, `max_attempts`, `enabled`). It never holds runtime state.
- **`pipeline-runs`** holds the state: one *run* per `RUN#<pipeline>#<run_key>` with a header (DAG snapshot,
  params), one item per step and an immutable item per attempt. Editing the config mid-run does not change a run.
- A run starts from a schedule or `scripts/ctl.py`. Every message goes through the **worker**, which repeats one loop:
  read the run (strongly consistent) -> start steps whose dependencies all succeeded -> skip steps downstream of a
  failure -> close the run when everything is terminal. Add a step or change `depends_on` in DynamoDB and the order
  changes with no code change.
- **Webhooks are only a cue.** The worker always confirms with `runs/get`. A 5-minute **reconciler** catches lost
  webhooks, crashed workers and due retries, so a missing or duplicated webhook is harmless.
- **Exactly-once starts:** a step is claimed with a conditional write (`PENDING -> STARTING`), then started with
  `idempotency_token = sha256(run | step | attempt)`. A crash between the two is repaired by re-sending the same token.
- **Retries and reruns are new attempts** (new token, new `run-now`). Repair is not used: it only works for multi-task jobs.

## Operations

```bash
export QUEUE_URL=<stack output QueueUrl>
python scripts/ctl.py start daily --run-key 2026-12-08 --param run_date=2026-12-08   # also a backfill
python scripts/ctl.py retry  "RUN#daily#2026-12-08"                                  # reopen FAILED/CANCELED/SKIPPED steps
python scripts/ctl.py rerun  "RUN#daily#2026-12-08" silver_average_rating [--no-cascade] [--param k=v]
python scripts/ctl.py cancel "RUN#daily#2026-12-08"
python scripts/status.py     "RUN#daily#2026-12-08"
```

## Layout

```
src/dag.py             pure DAG logic: validate, plan, descendants
src/state.py           DynamoDB access, every transition is a conditional write
src/worker.py          the orchestration Lambda (SQS)
src/webhook.py         Databricks webhook receiver (Function URL)
src/databricks.py      Jobs API 2.2 client (run-now with idempotency token, runs/get, cancel)
src/secret_manager.py  credentials from Secrets Manager
config/jobs.json       sample six-step DAG
scripts/               load_config, ctl, status, create_demo_jobs
demo/step_notebook.py  Databricks notebook used by the demo jobs
tests/                 unit tests (dag) + end-to-end flow on moto with a fake Databricks
template.yaml          AWS SAM
docs/DEMO.md           step-by-step demo
```

## Tests

```bash
pip install -r requirements-dev.txt && pytest
```

The flow tests run the real `worker.py` and `state.py` against moto (DynamoDB, SQS, SNS). Only Databricks is faked.

## Requirements on your Databricks jobs

- Every orchestrated job must declare the job parameter `run_key` (the worker always sends it) and any parameter
  you pass through `job_parameters` / `--param`.
- Attach the webhook notification destination to `on_success` and `on_failure` of each job.
- Jobs must be safe to rerun (for example MERGE, or overwrite a partition keyed on `run_key`). Nothing here makes
  a job's own writes idempotent.

## Not verified yet (check during the demo, see docs/DEMO.md step 9)

- The webhook payload shape (`run.run_id`) and the `status.termination_details.code` values in `databricks.get_outcome`.
- That Databricks accepts `job_parameters` named in the run request only when the job declares them.
- `sam deploy`, the Scheduler targets and the Function URL have not been run against a real AWS account.

## Known limits

- The run header (with the DAG snapshot) is one DynamoDB item, so a pipeline must stay well under 400 KB.
- No timeout for steps stuck `QUEUED` in Databricks, and no cap on concurrent pipeline runs.
- A step whose `run-now` fails permanently (for example a wrong job id) is retried by the reconciler every 5 minutes
  and its messages end up in the DLQ. Put an alarm on the DLQ.
- SNS only publishes failures and run completion; subscribe an email or Chatbot to the topic.
