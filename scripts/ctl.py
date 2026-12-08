"""Send an operation to the worker queue (set QUEUE_URL, e.g. from the stack outputs).

  python scripts/ctl.py start daily [--run-key 2026-12-08] [--param run_date=2026-11-30]
  python scripts/ctl.py retry  <run_id>
  python scripts/ctl.py rerun  <run_id> <step_id> [--no-cascade] [--param k=v]
  python scripts/ctl.py cancel <run_id>
  python scripts/ctl.py reconcile
"""
import argparse
import json
import os

import boto3


def kv(s: str) -> tuple[str, str]:
    k, _, v = s.partition("=")
    return k, v


p = argparse.ArgumentParser()
sub = p.add_subparsers(dest="type", required=True)
s = sub.add_parser("start"); s.add_argument("pipeline"); s.add_argument("--run-key"); s.add_argument("--param", type=kv, action="append")
r = sub.add_parser("retry"); r.add_argument("run_id")
u = sub.add_parser("rerun"); u.add_argument("run_id"); u.add_argument("step_id"); u.add_argument("--no-cascade", action="store_true"); u.add_argument("--param", type=kv, action="append")
c = sub.add_parser("cancel"); c.add_argument("run_id")
sub.add_parser("reconcile")

a = vars(p.parse_args())
params = dict(a.pop("param", None) or [])
if params:
    a["params"] = params
if a.pop("no_cascade", False):
    a["cascade"] = False
if a.get("run_key") is None:
    a.pop("run_key", None)
boto3.client("sqs").send_message(QueueUrl=os.environ["QUEUE_URL"], MessageBody=json.dumps(a))
print("sent", a)
