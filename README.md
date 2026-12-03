# Dual-window availability burn alerts

A monitoring collector sends complete observation buckets to `Monitor.record`. Each bucket contains the number of requests and errors for one integer tick. An evaluator calls `evaluate(boundary)` to compare the short and long half-open windows against the same error-budget multiplier. An alert opens only when both fractions reach the threshold and both windows meet the request minimum. A missing bucket or insufficient traffic yields `unknown` and preserves the previous alert state.

An evaluation seals ticks below its boundary, including absent buckets. A repeated evaluation at the same boundary cannot emit a duplicate transition. `transitions(after=...)` reads the durable open/resolve sequence for a notification consumer. One database represents one monitor with a fixed policy. Ticks are caller-defined, and the caller chooses the cadence and delivery mechanism. Buckets and transitions are retained in the database.

## Backfilled reports and consumer reconciliation

A collector that was offline during an evaluation can replay its sealed, still-missing buckets with `backfill(report_id, rows)`. `rows` is a single-pass iterable of `(tick, requests, errors)`; it may be unordered and must not repeat a tick. The call commits the buckets, re-derives the `open`/`resolve` sequence for every boundary evaluated so far from the correction start, and records a success receipt in one transaction. A successful `report_id` returns its first row count on retry without touching the iterator; a failed attempt applies nothing and may be retried under the same ID with different content. The legacy `transitions(after=...)` log is never rewritten — consumers that need corrections use `poll`/`ack`.

`poll(consumer, limit=32)` returns `None` or `(token, events)`, where `events` are `(operation, boundary, action)` with `operation` in `add`/`retract`. A consumer's first poll registers it and starts from an empty set. Events are computed against the confirmed `(boundary, action)` set: retractions first, then additions, each ascending by boundary, at most `limit` items. Each consumer has at most one pending batch; its token counts from 1 and a pending batch is returned unchanged on every poll until `ack(consumer, token)` confirms exactly that batch. `ack` returns `None`; repeated acks of a confirmed token are harmless. Validate a consumer name and `limit` yourself when wrapping untrusted input: names are 1–32 ASCII letters, digits, `_` or `-`, and `limit` must be an integer 1–32 (not a bool).

```python
from burn_alert import Monitor, Policy

monitor = Monitor('slo.db', Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3))
notification = monitor.poll('pager')          # (1, (('add', 4, 'open'),))
if notification:
    token, events = notification
    for operation, boundary, action in events:   # deliver to the external system
        ...
    monitor.ack('pager', token)                 # only after delivery; dedupe on (consumer, token)

def interrupted():                              # a source may stop mid-report
    yield (4, 100, 0)
    raise OSError('collector disconnected')

try:
    monitor.backfill('replay-1', interrupted())  # raises OSError; nothing is applied
except OSError:
    pass
monitor.backfill('replay-1', [(4, 100, 0)])     # retry with the same ID; returns 1

audit = monitor.poll('audit')                    # correction-aware consumer
monitor.ack('audit', audit[0])
```

Run the minimal example with `python3 -B backfill_demo.py`. It prints:

```text
backfill retried: added=1; boundary=5 burning active=True; audit=(1, (('add', 4, 'open'),))
```

Reopen the same database to keep evaluating and reconciling; batches, acknowledgements and receipts are durable. SQLite serializes writers, so a caller driving `record`/`evaluate`/`backfill` serially can let `poll`/`ack` run concurrently while a report source stalls.


## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demos use synthetic observations in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B backfill_demo.py
```

Expected demonstration output

```text
boundary=4 open; boundary=5 unknown alert=retained; boundary=9 resolve
```
