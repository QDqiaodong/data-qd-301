# Dual-window availability burn alerts

A monitoring collector sends complete observation buckets to `Monitor.record`. Each bucket contains the number of requests and errors for one integer tick. An evaluator calls `evaluate(boundary)` to compare the short and long half-open windows against the same error-budget multiplier. An alert opens only when both fractions reach the threshold and both windows meet the request minimum. A missing bucket or insufficient traffic yields `unknown` and preserves the previous alert state.

An evaluation seals ticks below its boundary, including absent buckets. A repeated evaluation at the same boundary cannot emit a duplicate transition. `transitions(after=...)` reads the durable open/resolve sequence for a notification consumer. One database represents one monitor with a fixed policy. Ticks are caller-defined, and the caller chooses the cadence and delivery mechanism. Buckets and transitions are retained in the database.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demo uses synthetic observations in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
boundary=4 open; boundary=5 unknown alert=retained; boundary=9 resolve
```
