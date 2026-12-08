# Databricks notebook source
# One notebook behind all six demo jobs. Every orchestrated job must declare the job parameters
# `run_key` (always sent by the orchestrator) and any others you pass (run_date, fail, ...).
import time

for name, default in [("step_id", ""), ("run_key", ""), ("run_date", ""), ("fail", "false"), ("sleep_seconds", "20")]:
    dbutils.widgets.text(name, default)

step, run_key = dbutils.widgets.get("step_id"), dbutils.widgets.get("run_key")
print(f"[{step}] run_key={run_key} run_date={dbutils.widgets.get('run_date') or '-'}")
time.sleep(int(dbutils.widgets.get("sleep_seconds")))

if dbutils.widgets.get("fail").lower() == "true":
    raise RuntimeError(f"[{step}] failing on purpose (fail=true)")
print(f"[{step}] done")
