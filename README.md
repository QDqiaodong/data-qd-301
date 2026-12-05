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


## Continuous advance and scheduling checkpoints

`advance(stop, *, checkpoint_at=None, on_checkpoint=None)` is the continuous evaluation entry. Its `start` is the boundary actually committed when the call begins (so it already has an evaluation). It registers and evaluates every integer boundary in `start < boundary <= stop` in order and returns the `Assessment` at `stop`; that assessment's `transition` describes only the stop. Boundaries evaluated on the way have an evaluation identity even when their bucket is absent and no transition was issued.

`stop == start` with no checkpoint returns the current assessment at that boundary with an empty `transition` and writes nothing. `stop < start`, a monitor that was never evaluated, an illegal checkpoint, or an illegal argument raises `ValueError`. A policy `long` up to 4096 is accepted. Tick and bucket values keep the original non-boolean integer range below `2**63`.

Everything else is the existing rule set applied per boundary: half-open windows, the request minimum, exact integer thresholds, and `unknown` retaining the active bit. An advance continues from the currently corrected active bit. Real `open`/`resolve` events on the advance path are delivered through `transitions(after=...)` and `poll`, each at its own boundary. A subsequent `backfill` corrects the advances' interior boundaries and the boundaries after them, still only adding the still-correctable sealed buckets; already-issued legacy transitions and pending batches are untouched, and `poll` delivers the corrected sequence after the old batch is acknowledged. `compact` may anchor on a still-correctable interior advance boundary and evaluates that point's current corrected active bit. A boundary that only a legacy `evaluate` crossed and never registered is still not usable for that correction or reclaim; `release_evidence()` keeps reporting the latest committed boundary.

Long advances are sparse: the registration keeps contiguous evaluated ranges, so an empty gap of any length costs no per-tick row. Work tracks observed buckets, not gap ticks. The advance range may hold at most 262,144 existing buckets and at most 4,096 non-adjacent registered segments after the reclaim anchor (adjacent ranges merge); over-limit raises `ValueError` leaving the committed state as it was. The original backfill limits on sealed buckets, report rows and explicit evaluation boundaries still apply; interior advance boundaries do not consume the explicit-boundary quota. Request and error sums may exceed SQLite's signed 64-bit range and stay exact.

A long advance can name an intermediate `checkpoint_at` (`start < checkpoint_at < stop`) and a callable `on_checkpoint`. An adjacent range is evaluated and committed, then `on_checkpoint(checkpoint_at, assessment)` is called once with that boundary's actual assessment; the caller may pause or exit the worker there and use `release_evidence()` to see what committed. During the callback the committed boundary is either the original `start` or exactly `checkpoint_at`, and a paused callback leaves the database open to other processes within a second (their buckets, reads and acknowledgements commit and are visible). `record` seals against the truly committed boundary: writes inside an already-committed prefix are rejected and their issued notifications survive; writes to still-unsealed buckets, including rewrites of existing ones, are picked up by the not-yet-published evaluation, so a completing advance never publishes a transition computed from stale values. A callback exception is re-raised unchanged; after a callback failure or a process exit only the original boundary or the fully committed prefix is visible, other processes' committed buckets and acknowledgements remain valid, and no uncommitted result has sealed a bucket or emitted a notification. Resume with `advance(stop)` from the actual committed boundary; published transitions are never repeated. Without a checkpoint the advance takes effect from one complete commit.

```python
from burn_alert import Monitor, Policy

monitor = Monitor('slo.db', Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2))
monitor.evaluate(2)                             # an explicit start is required first

def pause(at, assessment):                      # runs after the prefix was committed
    print(at, assessment.status)                # caller may stop the worker here
    open('checkpoint.done', 'w').close()

monitor.advance(9, checkpoint_at=4, on_checkpoint=pause)
if monitor.release_evidence()[0] < 9:           # resume from the committed boundary
    monitor.advance(9)
```

Run the temporary-database walkthrough with `python3 -B advance_demo.py`. It prints:

```text
checkpoint at=4 status=burning committed=4
after stop: boundary=4 transitions=((4, 'open'),)
pager initial: (1, (('add', 4, 'open'),))
corrected: transitions=((4, 'open'), (5, 'resolve')) evidence=9
pager correction: (2, (('add', 5, 'resolve'), ('add', 8, 'open'), ('add', 9, 'resolve')))
compact(8) floor: 6
```


## Rolling retention and on-duty cases

A monitor keeps every observation bucket until `compact(boundary)` advances the retention anchor. The boundary must be a boundary the monitor actually evaluated and can still correct; re-submitting the latest successful anchor returns the same result and only reclaims content already made unreferenced. An earlier anchor, a boundary that was never evaluated, or an invalid argument raises `ValueError` and leaves state unchanged. An existing database starts from its current correction start, so the first compaction keeps the familiar range.

`compact(boundary)` deactivates ordinary raw buckets earlier than `boundary - policy.long` and returns that tick, the earliest a *new* case may later capture. Before the first compaction the earliest capturable tick is 0. The anchor and the corrections at or before it are frozen: the anchor's activity bit is the result of the current corrected history, and later `backfill` may only add still-missing buckets at or above the anchor, continuing the correction from that activity bit. Legacy `transitions`, successful report receipts, confirmed corrections and already-issued batches are untouched; `poll`/`ack` can still deliver the corrected sequence, and `release_evidence()` keeps reporting the latest evaluated boundary because compaction moves neither that boundary nor the raw buckets the windows still need.

`capture(start, stop)` snapshots the sealed interval `[start, stop)` (length 1–8192) and returns an incrementing `case_id`. Each monitor holds at most two resident cases, which may overlap. The case stores the raw buckets or their absence exactly as committed at capture time; later backfills, compactions and reopening never change it, and an ordinary old database needs no case to upgrade. `evidence_page(case_id, start, limit=128)` returns `(next_start, rows)` over the case only, ascending by tick, with `(tick, None, None)` for a missing bucket; `next_start` is `None` once read through the case's `stop`, and reading at `stop` returns `(None, ())`. `release_capture(case_id)` releases a case and returns `None`; repeating it is harmless, and the next compaction (including a retry of the same anchor) may reclaim raw content that no case still references. A released case can no longer be read and its id is never reused, while other overlapping cases keep working. Tick, case-id and page-size arguments are non-boolean integers up to `2**63 - 1`; an unknown or released case, a page outside the case, a capture below the retired floor or beyond capacity, and invalid arguments all raise `ValueError`.

Reads (`evidence_page`, `transitions`, poll/ack, `release_evidence`) run from other processes without an open cursor or uncommitted transaction; the caller only saves `case_id` and the next tick. `capture`, `release_capture` and `compact` are ordinary operations in the serial `record`/`evaluate`/`backfill` write sequence and commit atomically.

```python
from burn_alert import Monitor, Policy

monitor = Monitor('slo.db', Policy(short=1, long=3, error_budget_ppm=10_000, multiplier=2))
case = monitor.capture(0, 6)                 # snapshot the sealed interval
next_start, rows = monitor.evidence_page(case, 0, limit=2)
while next_start is not None:                # another process may resume here
    next_start, rows = monitor.evidence_page(case, next_start, limit=2)
monitor.compact(4)                           # retire raw ticks below 4 - 3 = 1
monitor.release_capture(case)                # the id stays reserved; pages now fail
monitor.compact(4)                           # reclaims the released case's space
```

Run the temporary-database walkthrough with `python3 -B retention_demo.py`. It prints the two overlapping snapshots, a resumed page, the retired floor, a rejected capture, and the post-release reads.


## Multi-target release admission

`Monitor.release_evidence()` reads one committed version and returns `(boundary, short, long, status)` for the most recently evaluated boundary. The status is `healthy`, `burning` or `unknown` (`unknown` before the first evaluation, with `None` windows and boundary). It never creates an evaluation, moves the sealing boundary or emits notifications; the status describes the evidence at the boundary even when the retained alert flag is still active.

`ReleaseGate(path, sources)` opens a separate durable release database over 1–16 named targets, each backed by an open `Monitor` on a distinct database path. Target names, monitor paths and policies are fixed on first open; reopening with a different mapping order is fine, but a changed identity or policy raises `ValueError`. Gate policies accept `long` up to 4096. Target names and `change_id` values are case-sensitive 1–32 character ASCII letters, digits, `_` or `-`.

`begin(change_id, boundary, claims)` checks 1–8 configured targets. For each target it keeps the first failure reason in this order: `stale` when the evidence boundary differs, the evidence status (`unknown`/`burning`) when it is not `healthy`, then `short_budget` and `long_budget` when `(errors + occupancy of active changes + this claim) * 1_000_000` reaches or exceeds `error_budget_ppm * multiplier * requests`. Equality is insufficient and all arithmetic uses exact Python integers. A grant atomically reserves every target; a `blocked` result reserves nothing and lists only failing targets sorted by name. `capacity` is returned when the 64 active-change or 4096 granted-ID limit is reached. An identical retry of an active ID returns `granted` without re-reading metrics or re-billing, and the same ID after `finish` returns `finished`; changing a granted ID's boundary or claims raises `ValueError`. `finish(change_id)` releases all of that change's reservations (repeating it is harmless; an unknown ID raises `ValueError`).

Admission is serialized through the release-database write lock, and evidence from every target is confirmed against one common committed instant, so two controllers can never spend the same headroom and evidence read at different times can never be stitched into one admission. A conflicting write lock or evidence movement yields `('busy', ())` without waiting or reserving anything; other database errors propagate.

```python
from burn_alert import Monitor, Policy, ReleaseGate

policy = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)
blue = Monitor('blue.db', policy)      # already evaluated and healthy
gate = ReleaseGate('release.db', {'blue': blue})

decision, detail = gate.begin('change-7', blue.release_evidence()[0], {'blue': 3})
if decision == 'granted':
    start_the_change()                 # controller runs the change outside this library
    gate.finish('change-7')            # only after it stops affecting traffic
elif decision == 'blocked':
    for target, reason in detail:      # reason: stale/unknown/burning/short_budget/long_budget
        back_off(target, reason)
elif decision == 'busy':
    schedule_retry()                   # no partial occupancy; the same change_id may retry
elif decision == 'capacity':
    wait_for_active_changes_to_finish()
# An identical begin() while active is an idempotent grant; after finish() it is 'finished'.
```

Run the temporary-database walkthrough with `python3 -B release_demo.py`. It prints granted, idempotent retry, finished, blocked, busy-after-unlock and released-headroom decisions.


## Late-timeout review against one boundary

`Monitor.review_timeouts(boundary, groups, budget=0, read=None)` reconciles late timeouts whose true ticks are known only at another system. `boundary` is the latest boundary the caller actually evaluated (`policy.long <= boundary < 2**63`, `policy.long <= 4096`). The buckets at that boundary are the original ones; their request counts already include these requests, and their error counts do not yet include these timeouts. The call only reads the latest evaluated boundary and the sealed buckets it needs, applies the usual half-open short/long windows, minimum requests and exact integer thresholds (equality reaches the threshold), and never writes a bucket, evaluates a boundary or changes alerts, notifications or release evidence. Its verdict is advisory and is not fed back into the online alert.

`groups` is a list or tuple of 0–16 batches `(name, cost, variant0, variant1)`. Each batch is a set of mutually distinct late timeouts and exactly one of its two candidate attributions is real. `name` is a unique case-sensitive 1–32 character ASCII letter/digit/`_`/`-`; `cost` is a non-boolean integer 1–4. Each variant is 1–8 `(tick, errors)` pairs; ticks may be unordered but must not repeat within a variant and must satisfy `max(0, boundary - policy.long - 32) <= tick < boundary`. Errors are positive non-boolean integers, both variants of a batch carry the same error total (below `2**63`), and their attribution content differs. Picking one variant per batch adds its errors to the original error count; a selection is infeasible as soon as any tick's total exceeds its request count. Feasibility is judged jointly across all batches, so two individually legal attributions can still conflict. Every feasible selection is classified with the same window math; the result is `burning` only if both windows reach the threshold and `healthy` otherwise, and a status is signed only when every feasible selection agrees. If no feasible selection exists the call raises `ValueError` (never `healthy`).

The return is `(status, reason, spent, observations)`. A determined result has `status` `healthy`/`burning`, `reason=None`; an undetermined one is `unknown` with the first applicable reason: `stale` (the latest evaluated boundary is not `boundary`, including never evaluated), `missing` (a bucket in the long window or touched by any candidate is absent, including retired ones), `low_traffic` (a window is below `minimum_requests`), or `budget` (feasible selections disagree and `budget` cannot guarantee a verdict). `spent` is the sum of costs actually charged, and `observations` lists `(name, variant)` in call order; results that need no read report `0` and `()`.

Remote `read(name)` is called only after the observation checks pass, only while differing conclusions remain, and only when some plan can still finish inside `budget` regardless of the next answer. `budget` is a non-boolean integer 0–4; above 0 `read` must be callable. `read(name)` costs the batch's `cost` and returns a non-boolean integer 0 or 1 giving the real variant (0 or 1). Each `name` is read at most once per call. The planner picks the batch with the smallest worst-case total cost, breaking ties by `name` ascending, re-plans after each answer, and stops as soon as the verdict is forced. When no such plan fits it returns `('unknown', 'budget', 0, ())` and reads nothing. A malformed argument raises `ValueError` before any read. An `OSError` from `read` propagates unchanged; a non-0/1 answer raises `ValueError`; both end the review immediately, and the costs already incurred stay charged. A new call uses its own budget and a fresh committed observation; no progress carries over.

The review completes against the committed version it started from. Another connection may write, evaluate or backfill while a `read` is pending, and even if the monitor advances to a newer boundary the open review still uses its original buckets and never midway becomes `stale`.

```python
from burn_alert import Monitor, Policy

monitor = Monitor('slo.db', Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2))
# boundary 4 was evaluated; both variants of each batch are known candidates.
groups = [
    ('a', 1, ((2, 2),), ((1, 1), (3, 1))),
    ('b', 1, ((2, 1),), ((3, 1),)),
    ('c', 1, ((1, 1),), ((2, 1),)),
]

def fetch(name):                 # read-only remote lookup; return 0 or 1
    return answer_store[name]

status, reason, spent, observations = monitor.review_timeouts(4, groups, budget=2, read=fetch)
if status == 'unknown':
    if reason == 'budget':      # raise the budget or gather attributions yourself
        escalate(observations)
    # stale/missing/low_traffic: refresh, backfill or wait for more traffic
```

Run the temporary-database walkthrough with `python3 -B timeout_review_demo.py`. It prints the budget-only stop, the adaptive two-query sequences for both verdicts, and a review that stays on its original snapshot while an online evaluation opens a newer alert.


## Collector handoff across clock scales

`CollectorHandoff(monitor, primary, standby)` moves write ownership from an old collector to a new one while the monitor keeps its dual windows, sealing boundary and notification bookkeeping. `monitor` is an open `Monitor` with `policy.long <= 4096`. The two collector names differ and are fixed on first open; the first-named collector starts as owner. Names and `replay_id` values are case-sensitive 1–32 character ASCII letters, digits, `_` or `-`. All ticks and counts are non-boolean integers below `2**63` with `errors <= requests`.

The old collector's scale is the monitor scale. The new collector's local tick is translated by one fixed offset, `monitor_tick = local_tick + offset`. `calibrate(local_tick, earliest, latest)` records that `local_tick` maps somewhere in the closed interval `[earliest, latest]` and returns the intersection of every accepted evidence: `(lo, hi)`, the smallest and largest allowed offset, with negative offsets permitted. `clock_range()` returns that intersection or `None` before any evidence. Evidence may arrive out of order; repeating an identical tuple is harmless, while a reversed interval or evidence that cannot coexist with the accepted range raises `ValueError` and leaves the accepted range intact. Calibration continues across reopen. Only a single-value range is sufficient for a switch.

`owner()` returns the current write owner. `record(source, local_tick, requests, errors)` accepts only the current owner, translates its tick and commits it with `Monitor.record`'s contract, returning `None`; any other source raises `ValueError` even while its observations are still unsealed. `switch` is serialized with online `record`/`evaluate` and reads from other connections; the caller keeps `backfill` and `compact` outside the handoff calls.

## Replay switch and staged confirmation

`switch(boundary, replay_id, replay, count)` tries the handoff at monitor boundary `boundary >= max(2, policy.long)`. `count` is 3–8192. The upstream supplies `count` rows of `(local_tick, requests, errors)` at strictly increasing local ticks through `replay.read(index)` and confirms confirmed prefixes with `replay.ack(n)`; both callbacks may pause or raise `OSError`, and confirmed rows may be deleted permanently. Prechecks never read or confirm: `('uncalibrated', None)` until the clock range is unique (the same ID may continue after calibration), `('pending', None)` while another ID is unfinished, `('capacity', None)` past 64 completed IDs, and `('already_switched', None)` after a successful handoff.

All decisions come from one committed monitor snapshot and report the first applicable result in order:

- `('stale', actual)` when the latest evaluated boundary differs (`None` if never evaluated).
- `('invalid_replay', index)` for a malformed row or a translated sequence that is not contiguous or falls outside `[0, 2**63)`.
- `('coverage', None)` unless the replay covers `[boundary - 2, boundary)` and at least one successor bucket.
- `('missing', tick)` for an absent pre-cut bucket, then `('mismatch', tick)` for unequal requests or errors, scanning from the earlier tick.
- For every committed unsealed bucket at or after `boundary`: `('behind', tick)` if the replay does not cover it, otherwise `('mismatch', tick)` on a value difference.

On success the replay buckets at and after `boundary` are merged once (equal existing buckets are not double-counted), the new owner and those online buckets take effect atomically, and the result is `('switched', boundary)`. The handoff itself writes no sealed bucket, runs no evaluation and opens no alert; the next `evaluate` uses the retained old buckets plus the merged ones. Every final result persists across reopen, the same ID and parameters resume to the same result without rereading a completed replay, and only a replay whose result is durable is fully confirmed with `ack(count)`; a failed full confirmation leaves the result in force so a retry only repeats the confirmation. Partial rows already confirmed or possibly confirmed are recoverable after a process exit, and a stalled callback never holds the online write/evaluate path.

```python
from burn_alert import Monitor, Policy, CollectorHandoff

policy = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)
monitor = Monitor('slo.db', policy)
handoff = CollectorHandoff(monitor, 'old', 'new')
handoff.calibrate(12, 2, 3)                  # (-10, -9): not unique yet
handoff.calibrate(15, 4, 5)                  # (-10, -10): ready to switch
result = handoff.switch(4, 'replay-1', upstream, 5)  # ('switched', 4)
handoff.record('new', 15, 100, 8)            # local 15 -> monitor 5
monitor.evaluate(6)                          # windows use the merged buckets
```

Run `python3 -B handoff_demo.py` for a temporary-database walkthrough of narrowing calibration, a mismatched cut, an upstream interruption, a full-batch acknowledgement that deletes then fails, and the reopened retry that never rereads the deleted rows. It prints:

```text
range after (12,2,3): (-10, -9)
range after (15,4,5): (-10, -10)
conflict rejected; range stays (-10, -10)
cut with tick 13 error: ('mismatch', 3) | owner: primary
interrupted: collector process exited after the first row | owner: primary
deleted rows after interruption: [0]
resume switched: ('switched', 4) | reads left: [] | owner: standby
full ack failed after deletion: upstream deleted the batch and then failed
after reopen owner: standby | boundary: 4
retry after failed full ack: ('switched', 4) | rows left: []
boundary 6: short=(8, 100, 1) long=(8, 200, 2) alert=True transition=open
consumer: (1, (('add', 6, 'open'),)) | alert: burning
```


## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The demos use synthetic observations in a temporary database.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B backfill_demo.py
.venv/bin/python -B advance_demo.py
.venv/bin/python -B release_demo.py
.venv/bin/python -B retention_demo.py
.venv/bin/python -B handoff_demo.py
.venv/bin/python -B timeout_review_demo.py
```

Expected demonstration output

```text
boundary=4 open; boundary=5 unknown alert=retained; boundary=9 resolve
```
