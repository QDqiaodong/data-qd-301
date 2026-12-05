"""Evaluate a dual-window availability budget from sealed observation buckets."""
import os
import sqlite3
from array import array
from bisect import bisect_left
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

_NAME_CHARS = frozenset('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-')
_MAX_REPORT_ROWS = 65_536
_MAX_HISTORY = 65_536
_MAX_SEALED_BUCKETS = 262_144
_MAX_PROVISIONAL_SEGMENTS = 4_096
_MAX_ADVANCE_WINDOW = 262_144
_MAX_CONSUMERS = 32
_MAX_TARGETS = 16
_MAX_CLAIMS = 8
_MAX_ACTIVE_CHANGES = 64
_MAX_GRANTED_IDS = 4096
_MAX_RELEASE_LONG = 4096
_MAX_CAPTURES = 2
_MAX_CAPTURE_SPAN = 8192
_MAX_EVIDENCE_PAGE = 128
_EVIDENCE_ROUNDS = 8
_MAX_REVIEW_GROUPS = 16
_MAX_REVIEW_BUDGET = 4
_MAX_REVIEW_LONG = 4096
_MAX_TIMEOUT_LOOKBACK = 32


@dataclass(frozen=True)
class Policy:
    short: int
    long: int
    error_budget_ppm: int
    multiplier: int
    minimum_requests: int = 1


@dataclass(frozen=True)
class Window:
    errors: int
    requests: int
    observed: int


@dataclass(frozen=True)
class Assessment:
    short: Window
    long: Window
    status: str
    active: bool
    transition: str = ''


def _prefix_sums(buckets):
    """Cumulative (requests, errors, observed) over sorted bucket ticks.

    Totals may exceed SQLite's signed 64-bit range, so the cumulative
    request/error columns fall back to Python integers on overflow; memory stays
    compact for ordinary (fits-int64) cases.
    """
    ticks = array('q')
    pnum = array('q')
    pres = array('q')
    perr = array('q')
    total = errors = count = 0
    for index, (tick, requests, bad) in enumerate(buckets):
        total += int(requests)
        errors += int(bad)
        count += 1
        ticks.append(int(tick))
        pnum.append(count)
        try:
            pres.append(total)
            perr.append(errors)
        except OverflowError:
            pres = list(pres)
            perr = list(perr)
            pres.append(total)
            perr.append(errors)
            for tick, requests, bad in buckets[index + 1:]:
                total += int(requests)
                errors += int(bad)
                count += 1
                ticks.append(int(tick))
                pnum.append(count)
                pres.append(total)
                perr.append(errors)
            break
    return ticks, pres, perr, pnum


def _window_sums(ticks, pres, perr, pnum, low, high):
    """Return ``(requests, errors, observed)`` for ticks in ``[low, high)``."""
    lo = bisect_left(ticks, low)
    hi = bisect_left(ticks, high)
    if lo >= hi:
        return 0, 0, 0
    requests = int(pres[hi - 1]) - (int(pres[lo - 1]) if lo else 0)
    errors = int(perr[hi - 1]) - (int(perr[lo - 1]) if lo else 0)
    observed = pnum[hi - 1] - (pnum[lo - 1] if lo else 0)
    return requests, errors, observed


class Monitor:
    def __init__(self, path, policy):
        if (any(type(v) is not int or not 0 < v < 2**63 for v in vars(policy).values())
                or policy.short > policy.long or policy.error_budget_ppm > 1_000_000):
            raise ValueError('invalid burn policy')
        self.path, self.policy = path, policy
        with self._db(write=True) as db:
            had_settings = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'").fetchone()
            db.execute('CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'policy TEXT NOT NULL, boundary INTEGER NOT NULL, active INTEGER NOT NULL)')
            identity = repr(policy)
            db.execute('INSERT OR IGNORE INTO settings VALUES (1,?, -1, 0)', (identity,))
            if db.execute('SELECT policy FROM settings').fetchone() != (identity,):
                raise ValueError('policy differs from existing monitor')
            db.execute('CREATE TABLE IF NOT EXISTS buckets (tick INTEGER PRIMARY KEY, '
                       'requests TEXT NOT NULL, errors TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS transitions (boundary INTEGER PRIMARY KEY, '
                       'action TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS reports (report_id TEXT PRIMARY KEY, '
                       'added INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS consumers (name TEXT PRIMARY KEY, '
                       'next_token INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS batches (consumer TEXT NOT NULL, '
                       'token INTEGER NOT NULL, seq INTEGER NOT NULL, operation TEXT NOT NULL, '
                       'boundary INTEGER NOT NULL, action TEXT NOT NULL, '
                       'PRIMARY KEY(consumer, token, seq))')
            db.execute('CREATE TABLE IF NOT EXISTS confirmed (consumer TEXT NOT NULL, '
                       'boundary INTEGER NOT NULL, action TEXT NOT NULL, '
                       'PRIMARY KEY(consumer, boundary, action))')
            had_meta = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone()
            if not had_meta:
                if had_settings:
                    boundary, active = db.execute('SELECT boundary, active FROM settings').fetchone()
                    base, base_active = (boundary, active) if boundary >= 0 else (0, 0)
                else:
                    base, base_active = 0, 0
                db.execute('CREATE TABLE meta (id INTEGER PRIMARY KEY CHECK(id=1), '
                           'base_boundary INTEGER NOT NULL, base_active INTEGER NOT NULL)')
                db.execute('INSERT INTO meta VALUES (1,?,?)', (base, int(base_active)))
                db.execute('CREATE TABLE history (boundary INTEGER PRIMARY KEY)')
                db.execute('CREATE TABLE prefix (boundary INTEGER PRIMARY KEY, action TEXT NOT NULL)')
                db.execute('CREATE TABLE expected (boundary INTEGER PRIMARY KEY, action TEXT NOT NULL)')
                if had_settings:
                    db.execute('INSERT INTO prefix SELECT boundary, action FROM transitions')
                    db.execute('INSERT INTO expected SELECT boundary, action FROM transitions')
            # Retention anchor: the last committed compact boundary, its activity
            # result and the earliest tick a new case may still capture (floor).
            db.execute('CREATE TABLE IF NOT EXISTS anchor (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'boundary INTEGER NOT NULL, active INTEGER NOT NULL, '
                       'floor INTEGER NOT NULL, committed INTEGER NOT NULL)')
            base, base_active = db.execute(
                'SELECT base_boundary, base_active FROM meta').fetchone()
            db.execute('INSERT OR IGNORE INTO anchor VALUES (1,?,?,0,0)',
                       (base, int(base_active)))
            # Cases are captured snapshots; capacity is two resident cases and ids
            # grow monotonically, so a legal case number is never reused.
            db.execute('CREATE TABLE IF NOT EXISTS captures (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'next_id INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO captures VALUES (1,1)')
            db.execute('CREATE TABLE IF NOT EXISTS cases (case_id INTEGER PRIMARY KEY, '
                       'start INTEGER NOT NULL, stop INTEGER NOT NULL, '
                       'released INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS case_rows (case_id INTEGER NOT NULL, '
                       'tick INTEGER NOT NULL, requests TEXT NOT NULL, errors TEXT NOT NULL, '
                       'PRIMARY KEY(case_id, tick))')
            # Advance paths. ``adv_spans`` holds the contiguous ranges of integer
            # boundaries that ``advance`` actually evaluated. One row per
            # contiguous segment keeps a long empty gap free of per-tick rows.
            db.execute('CREATE TABLE IF NOT EXISTS adv_spans (start INTEGER PRIMARY KEY, '
                       'stop INTEGER NOT NULL)')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _checked_name(value, label):
        if (type(value) is not str or not 1 <= len(value) <= 32
                or any(char not in _NAME_CHARS for char in value)):
            raise ValueError('invalid ' + label)
        return value

    def record(self, tick, requests, errors):
        if (any(type(v) is not int for v in (tick, requests, errors))
                or not 0 <= tick < 2**63 or not 0 <= errors <= requests < 2**63):
            raise ValueError('invalid observation bucket')
        with self._db(write=True) as db:
            if tick < db.execute('SELECT boundary FROM settings').fetchone()[0]:
                raise ValueError('observation interval is sealed')
            db.execute('INSERT INTO buckets VALUES (?,?,?) ON CONFLICT(tick) DO UPDATE SET '
                       'requests=excluded.requests, errors=excluded.errors',
                       (tick, str(requests), str(errors)))

    def _window(self, db, boundary, width):
        requests = errors = observed = 0
        for total, bad in db.execute('SELECT requests, errors FROM buckets WHERE tick>=? AND tick<?',
                                     (boundary - width, boundary)):
            requests += int(total)
            errors += int(bad)
            observed += 1
        return Window(errors, requests, observed)

    def _recompute(self, db, base_active):
        """Rebuild ``expected`` from the fixed prefix and the evaluated history."""
        base = db.execute('SELECT base_boundary FROM meta').fetchone()[0]
        points = self._tail_points(db, base)
        if points is None:
            # The whole retained tail is in the ordinary explicit bucket path.
            boundaries = [row[0] for row in
                          db.execute('SELECT boundary FROM history WHERE boundary>? '
                                     'ORDER BY boundary', (base,))]
        else:
            boundaries = points
        return self._rebuild(db, base, base_active, boundaries)

    def _buckets_between(self, db, low, high):
        return [(int(tick), int(requests), int(errors)) for tick, requests, errors
                in db.execute('SELECT tick, requests, errors FROM buckets '
                              'WHERE tick>=? AND tick<? ORDER BY tick', (low, high))]

    def _candidate_points(self, db, low, high):
        """Boundaries in ``[low, high]`` where a window's contents may change."""
        short, long = self.policy.short, self.policy.long
        candidates = set()
        for (tick,) in db.execute('SELECT tick FROM buckets WHERE tick>=? AND tick<?',
                                  (max(0, low - long - 1), high)):
            tick = int(tick)
            for point in (tick + 1, tick + short + 1, tick + long + 1):
                if low <= point <= high:
                    candidates.add(point)
        return candidates

    def _spans(self, db):
        return [(int(start), int(stop))
                for start, stop in db.execute('SELECT start, stop FROM adv_spans '
                                              'ORDER BY start')]

    def _tail_points(self, db, base):
        """Boundaries to re-evaluate after the retention start, or ``None``.

        ``None`` means no advance path has been committed, so the original
        explicit history is authoritative. Once an advance exists, the tail is
        every still-correctable explicit boundary, every change point inside an
        advance span, and the latest sealed boundary. Points an advance merely
        stepped over without a bucket change are not listed here; they are
        evaluated through the span-changing points around them.
        """
        spans = self._spans(db)
        if not spans:
            return None
        sealed = db.execute('SELECT boundary FROM settings').fetchone()[0]
        points = {int(row[0]) for row in
                  db.execute('SELECT boundary FROM history WHERE boundary>?', (base,))}
        points.add(sealed)
        for point in self._candidate_points(db, base + 1, sealed):
            if self._in_span(spans, point):
                points.add(point)
        return sorted(points)

    def _rebuild(self, db, base, base_active, boundaries):
        boundaries = sorted(set(boundary for boundary in boundaries if boundary > base))
        transitions = []
        active = bool(base_active)
        limit = self.policy.error_budget_ppm * self.policy.multiplier
        minimum = self.policy.minimum_requests
        if boundaries:
            rows = self._buckets_between(db, max(0, boundaries[0] - self.policy.long),
                                         boundaries[-1])
            ticks, pres, perr, pnum = _prefix_sums(rows)
        else:
            ticks = pres = perr = pnum = []
        for boundary in boundaries:
            s_req, s_err, s_num = _window_sums(ticks, pres, perr, pnum,
                                               boundary - self.policy.short, boundary)
            l_req, l_err, l_num = _window_sums(ticks, pres, perr, pnum,
                                               boundary - self.policy.long, boundary)
            sufficient = (l_num == self.policy.long and min(s_req, l_req) >= minimum)
            if not sufficient:
                continue
            burning = (s_err * 1_000_000 >= limit * s_req
                       and l_err * 1_000_000 >= limit * l_req)
            if burning != active:
                transitions.append((boundary, 'open' if burning else 'resolve'))
                active = burning
        db.execute('DELETE FROM expected')
        db.execute('INSERT INTO expected SELECT boundary, action FROM prefix')
        db.executemany('INSERT INTO expected VALUES (?,?)', transitions)
        db.execute('UPDATE settings SET active=? WHERE id=1', (int(active),))
        return active

    def evaluate(self, boundary):
        if type(boundary) is not int or not self.policy.long <= boundary < 2**63:
            raise ValueError('invalid evaluation boundary')
        with self._db(write=True) as db:
            previous, active = db.execute('SELECT boundary, active FROM settings').fetchone()
            if boundary < previous:
                raise ValueError('cannot evaluate a superseded boundary')
            short = self._window(db, boundary, self.policy.short)
            long = self._window(db, boundary, self.policy.long)
            sufficient = (long.observed == self.policy.long
                          and min(short.requests, long.requests) >= self.policy.minimum_requests)
            status = 'unknown'
            action = ''
            if sufficient:
                limit = self.policy.error_budget_ppm * self.policy.multiplier
                burning = all(w.errors * 1_000_000 >= limit * w.requests for w in (short, long))
                status = 'burning' if burning else 'healthy'
                if burning != bool(active):
                    action = 'open' if burning else 'resolve'
                    db.execute('INSERT INTO transitions VALUES (?,?)', (boundary, action))
                    db.execute('INSERT INTO expected VALUES (?,?)', (boundary, action))
                    active = burning
            if boundary > previous:
                db.execute('INSERT INTO history VALUES (?)', (boundary,))
            db.execute('UPDATE settings SET boundary=?, active=? WHERE id=1', (boundary, int(active)))
            return Assessment(short, long, status, bool(active), action)

    def _assess(self, short, long, active):
        limit = self.policy.error_budget_ppm * self.policy.multiplier
        sufficient = (long.observed == self.policy.long
                      and min(short.requests, long.requests) >= self.policy.minimum_requests)
        if not sufficient:
            return 'unknown', bool(active)
        burning = all(w.errors * 1_000_000 >= limit * w.requests for w in (short, long))
        return ('burning' if burning else 'healthy'), burning

    def _prepare_span(self, db, start, stop):
        rows = db.execute('SELECT COUNT(*) FROM buckets WHERE tick>=? AND tick<?',
                          (max(0, start - self.policy.long), stop)).fetchone()[0]
        if rows > _MAX_ADVANCE_WINDOW:
            raise ValueError('advance range has too many buckets')
        spans = self._spans_merge(self._spans(db), start + 1, stop)
        anchor_boundary = db.execute(
            'SELECT boundary FROM anchor').fetchone()[0]
        after = [span for span in spans if span[1] > anchor_boundary]
        if len(after) > _MAX_PROVISIONAL_SEGMENTS:
            raise ValueError('advance has too many segments')

    @staticmethod
    def _spans_merge(spans, start, stop):
        merged = list(spans)
        merged.append((start, stop))
        merged.sort()
        result = []
        for low, high in merged:
            if result and low <= result[-1][1] + 1:
                if high > result[-1][1]:
                    result[-1] = (result[-1][0], high)
            else:
                result.append((low, high))
        return result

    @staticmethod
    def _in_span(spans, point):
        return any(start <= point <= stop for start, stop in spans)

    def advance(self, stop, *, checkpoint_at=None, on_checkpoint=None):
        """Evaluate every integer boundary in ``(start, stop]`` in order.

        ``start`` is the boundary actually committed when the call begins. Each
        boundary uses the ordinary half-open windows, request minimum, exact
        integer threshold and ``unknown``-retains-activity rules; interior
        boundaries become evaluation identities even when their bucket is absent.
        Returns the ``Assessment`` at ``stop`` whose ``transition`` describes the
        stop alone. A committed prefix is published per segment, so a checkpoint
        sees either the original boundary or the fully evaluated prefix. Trusted
        callers keep ``evaluate``/``advance``/``backfill``/``compact`` serial while
        collectors and notification consumers may run concurrently; a callback
        exception propagates unchanged and only committed prefixes remain.
        """
        if type(stop) is not int or not 0 <= stop < 2**63:
            raise ValueError('invalid advance stop')
        if type(self.policy.long) is not int or not 0 <= self.policy.long <= 4096:
            raise ValueError('policy window is too wide for advance')
        if checkpoint_at is not None:
            if type(checkpoint_at) is not int or not 0 <= checkpoint_at < 2**63:
                raise ValueError('invalid checkpoint')
        if on_checkpoint is not None and not callable(on_checkpoint):
            raise ValueError('invalid checkpoint callback')
        if on_checkpoint is not None and checkpoint_at is None:
            raise ValueError('invalid checkpoint')
        with self._db(write=True) as db:
            previous, active = db.execute('SELECT boundary, active FROM settings').fetchone()
            if previous < 0:
                raise ValueError('monitor has not been evaluated')
            start = int(previous)
            if stop < start:
                raise ValueError('cannot advance to a superseded boundary')
            if checkpoint_at is not None and not start < checkpoint_at < stop:
                raise ValueError('invalid checkpoint')
            if stop == start:
                # No span, boundary or notification moves for a no-op advance.
                short = self._window(db, stop, self.policy.short)
                long = self._window(db, stop, self.policy.long)
                status, _ = self._assess(short, long, active)
                return Assessment(short, long, status, bool(active), '')
            self._prepare_span(db, start, stop)
            segments = ([(start, checkpoint_at), (checkpoint_at, stop)]
                        if checkpoint_at is not None else [(start, stop)])
        # Each segment commits in one transaction: the checkpoint may only see
        # the original boundary or the fully evaluated prefix, and the stop is
        # the last complete commit.
        for segment_start, segment_stop in segments:
            if segment_start == segment_stop:
                continue
            with self._db(write=True) as db:
                if db.execute('SELECT boundary FROM settings').fetchone()[0] != segment_start:
                    raise ValueError('monitor changed while advancing')
                base_active = bool(db.execute('SELECT active FROM settings').fetchone()[0])
                self._advance_range(db, segment_start, segment_stop, base_active)
            if (checkpoint_at is not None and on_checkpoint is not None
                    and segment_stop == checkpoint_at and checkpoint_at != stop):
                with self._db() as db:
                    commit = db.execute('SELECT boundary, active FROM settings').fetchone()
                    short = self._window(db, checkpoint_at, self.policy.short)
                    long = self._window(db, checkpoint_at, self.policy.long)
                status, _ = self._assess(short, long, bool(commit[1]))
                on_checkpoint(checkpoint_at,
                              Assessment(short, long, status, bool(commit[1]), ''))
        with self._db() as db:
            committed, active = db.execute('SELECT boundary, active FROM settings').fetchone()
            short = self._window(db, stop, self.policy.short)
            long = self._window(db, stop, self.policy.long)
            expected = db.execute('SELECT action FROM expected WHERE boundary=?',
                                  (stop,)).fetchone()
        if committed != stop:
            raise ValueError('advance did not commit its stop')
        status, _ = self._assess(short, long, active)
        transition = expected[0] if expected else ''
        return Assessment(short, long, status, bool(active), transition)

    def _advance_range(self, db, start, stop, active):
        """Evaluate ``(start, stop]`` and publish its spans in one transaction."""
        spans = self._spans_merge(self._spans(db), start + 1, stop)
        points = sorted({point for point in self._candidate_points(db, start + 1, stop)
                         if self._in_span(spans, point)} | {stop})
        rows = self._buckets_between(db, max(0, start - self.policy.long), stop)
        ticks, pres, perr, pnum = _prefix_sums(rows)
        limit = self.policy.error_budget_ppm * self.policy.multiplier
        minimum = self.policy.minimum_requests
        cursor = bool(active)
        for point in points:
            s_req, s_err, s_num = _window_sums(ticks, pres, perr, pnum,
                                               point - self.policy.short, point)
            l_req, l_err, l_num = _window_sums(ticks, pres, perr, pnum,
                                               point - self.policy.long, point)
            sufficient = (l_num == self.policy.long
                          and min(s_req, l_req) >= minimum)
            if not sufficient:
                continue
            burning = (s_err * 1_000_000 >= limit * s_req
                       and l_err * 1_000_000 >= limit * l_req)
            if burning != cursor:
                action = 'open' if burning else 'resolve'
                db.execute('INSERT INTO transitions VALUES (?,?)', (point, action))
                db.execute('INSERT INTO expected VALUES (?,?)', (point, action))
                cursor = burning
        db.execute('DELETE FROM adv_spans')
        db.executemany('INSERT INTO adv_spans VALUES (?,?)', spans)
        db.execute('UPDATE settings SET boundary=?, active=? WHERE id=1',
                   (stop, int(cursor)))

    def _evidence(self, db):
        """Read-only evidence for the latest committed evaluation boundary."""
        boundary = db.execute('SELECT boundary FROM settings').fetchone()[0]
        if boundary < 0:
            return None, None, None, 'unknown'
        short = self._window(db, boundary, self.policy.short)
        long = self._window(db, boundary, self.policy.long)
        sufficient = (long.observed == self.policy.long
                      and min(short.requests, long.requests) >= self.policy.minimum_requests)
        if not sufficient:
            status = 'unknown'
        else:
            limit = self.policy.error_budget_ppm * self.policy.multiplier
            burning = all(w.errors * 1_000_000 >= limit * w.requests for w in (short, long))
            status = 'burning' if burning else 'healthy'
        return boundary, short, long, status

    def release_evidence(self):
        """Return ``(boundary, short, long, status)`` for the last evaluation.

        Reads only committed data: no evaluation, sealing move or notification is
        created. The status is the evidence at the boundary, so it can be
        ``healthy``/``burning`` while the retained alert flag is still active.
        """
        with self._db() as db:
            return self._evidence(db)

    def review_timeouts(self, boundary, groups, budget=0, read=None):
        """Check late timeouts against the committed evidence at ``boundary``.

        ``groups`` holds batches of late timeouts; each batch has two candidate
        attributions and exactly one is real. The result is ``(status, reason,
        spent, observations)``. Remote ``read(name)`` calls are charged their
        batch cost and are made only while ambiguous feasible attributions
        remain and a plan is guaranteed to finish within ``budget``.
        """
        policy = self.policy
        if type(policy.long) is not int or policy.long > _MAX_REVIEW_LONG:
            raise ValueError('policy window is too wide for timeout review')
        if type(boundary) is not int or not policy.long <= boundary < 2**63:
            raise ValueError('invalid review boundary')
        if type(budget) is not int or not 0 <= budget <= _MAX_REVIEW_BUDGET:
            raise ValueError('invalid review budget')
        if budget > 0 and not callable(read):
            raise ValueError('invalid timeout reader')
        if not isinstance(groups, (list, tuple)) or len(groups) > _MAX_REVIEW_GROUPS:
            raise ValueError('invalid timeout groups')

        lower = max(0, boundary - policy.long - _MAX_TIMEOUT_LOOKBACK)
        parsed = []
        names = set()
        for item in groups:
            try:
                name, cost, variant0, variant1 = item
            except (TypeError, ValueError):
                raise ValueError('invalid timeout group') from None
            if (type(name) is not str or not 1 <= len(name) <= 32
                    or any(char not in _NAME_CHARS for char in name)):
                raise ValueError('invalid timeout group name')
            if name in names:
                raise ValueError('duplicate timeout group name')
            names.add(name)
            if type(cost) is not int or not 1 <= cost <= 4:
                raise ValueError('invalid timeout group cost')
            variants = []
            totals = []
            for variant in (variant0, variant1):
                if not isinstance(variant, (list, tuple)) or not 1 <= len(variant) <= 8:
                    raise ValueError('invalid timeout candidate')
                rows = []
                seen = set()
                total = 0
                for entry in variant:
                    try:
                        tick, errors = entry
                    except (TypeError, ValueError):
                        raise ValueError('invalid timeout attribution') from None
                    if (type(tick) is not int or not lower <= tick < boundary
                            or type(errors) is not int or not 0 < errors < 2**63):
                        raise ValueError('invalid timeout attribution')
                    if tick in seen:
                        raise ValueError('duplicate timeout tick')
                    seen.add(tick)
                    total += errors
                    rows.append((tick, errors))
                if total >= 2**63:
                    raise ValueError('timeout error total is too large')
                variants.append(tuple(rows))
                totals.append(total)
            if totals[0] != totals[1]:
                raise ValueError('timeout candidates differ in error total')
            if dict(variants[0]) == dict(variants[1]):
                raise ValueError('timeout candidates are identical')
            parsed.append((name, cost, variants[0], variants[1]))

        short_start = boundary - policy.short
        long_start = boundary - policy.long
        with self._db() as db:
            actual = db.execute('SELECT boundary FROM settings').fetchone()[0]
            if actual != boundary:
                return 'unknown', 'stale', 0, ()
            rows = [(int(tick), int(requests), int(errors)) for tick, requests, errors
                    in db.execute('SELECT tick, requests, errors FROM buckets '
                                  'WHERE tick>=? AND tick<?', (long_start, boundary))]
            if len(rows) != policy.long:
                return 'unknown', 'missing', 0, ()
            caps = {}
            base_short = base_long = 0
            short_requests = long_requests = 0
            for tick, requests, errors in rows:
                caps[tick] = requests - errors
                long_requests += requests
                base_long += errors
                if tick >= short_start:
                    short_requests += requests
                    base_short += errors
            # Candidate ticks before the long window only constrain the request
            # ceiling; their overtime errors still count if a candidate picks them.
            external = set()
            for _, _, variant0, variant1 in parsed:
                for variant in (variant0, variant1):
                    for tick, _ in variant:
                        if tick < long_start:
                            external.add(tick)
            for tick in external:
                row = db.execute('SELECT requests, errors FROM buckets WHERE tick=?',
                                 (tick,)).fetchone()
                if row is None:
                    return 'unknown', 'missing', 0, ()
                caps[tick] = int(row[0]) - int(row[1])
            if min(short_requests, long_requests) < policy.minimum_requests:
                return 'unknown', 'low_traffic', 0, ()

        limit = policy.error_budget_ppm * policy.multiplier

        def contribution(variant):
            short = long = 0
            for tick, errors in variant:
                if tick >= short_start:
                    short += errors
                if tick >= long_start:
                    long += errors
            return short, long

        positions = [index for index, group in enumerate(parsed)
                     if contribution(group[2]) != contribution(group[3])]
        bit_of = {position: bit for bit, position in enumerate(positions)}
        width = len(positions)
        patterns = 1 << width
        burn_bits = health_bits = 0

        # Enumerate every feasible variant combination, pruning as soon as any
        # tick exceeds its request ceiling. Each relevant variant pattern
        # records whether its windows can burn and whether they can be healthy.
        added = {}
        count = len(parsed)

        def enumerate_combinations(position, rel_index, short_add, long_add):
            nonlocal burn_bits, health_bits
            if position == count:
                short_errors = base_short + short_add
                long_errors = base_long + long_add
                burning = (short_errors * 1_000_000 >= limit * short_requests
                           and long_errors * 1_000_000 >= limit * long_requests)
                bit = 1 << rel_index
                if burning:
                    burn_bits |= bit
                else:
                    health_bits |= bit
                return
            variants = parsed[position][2:]
            for variant_index in (0, 1):
                variant = variants[variant_index]
                applied = []
                delta_short = delta_long = 0
                feasible = True
                for tick, errors in variant:
                    current = added.get(tick, 0)
                    if current + errors > caps[tick]:
                        feasible = False
                        break
                    added[tick] = current + errors
                    applied.append((tick, current))
                    if tick >= short_start:
                        delta_short += errors
                    if tick >= long_start:
                        delta_long += errors
                if feasible:
                    next_index = rel_index
                    bit = bit_of.get(position)
                    if bit is not None:
                        next_index |= variant_index << bit
                    enumerate_combinations(position + 1, next_index,
                                           short_add + delta_short, long_add + delta_long)
                for tick, current in applied:
                    if current:
                        added[tick] = current
                    else:
                        del added[tick]

        enumerate_combinations(0, 0, 0, 0)
        possible = burn_bits | health_bits
        if not possible:
            raise ValueError('no feasible timeout attribution')

        # A queried subset is a subcube of variant patterns. Walk it by ANDing
        # the current burn/health masks with per-group masks; passing those
        # masks down the recursion avoids materializing a mask per state.
        masks = []
        for bit_index in range(width):
            block = 1 << bit_index
            chunk = ((1 << block) - 1) << block
            length = block << 1
            while length < patterns:
                chunk |= chunk << length
                length <<= 1
            masks.append(chunk)
        universe = (1 << patterns) - 1
        unreachable = 1 << 60
        memo = {}
        memo_limit = 4096

        def plan(burn_mask, health_mask, fixed, values, remaining):
            """Minimal worst-case cost and next batch index for the subcube."""
            if not burn_mask or not health_mask:
                return 0, -1
            if remaining <= 0:
                return unreachable, -1
            key = (fixed, values, remaining)
            cached = memo.get(key)
            if cached is not None:
                return cached
            best_cost = unreachable
            best_bit = -1
            best_name = None
            for bit_index, position in enumerate(positions):
                bit = 1 << bit_index
                if fixed & bit:
                    continue
                name = parsed[position][0]
                cost = parsed[position][1]
                if cost > remaining:
                    continue
                block = masks[bit_index]
                burn_one = burn_mask & block
                health_one = health_mask & block
                burn_zero = burn_mask & (universe ^ block)
                health_zero = health_mask & (universe ^ block)
                side_one = plan(burn_one, health_one, fixed | bit, values | bit,
                                remaining - cost)[0]
                side_zero = plan(burn_zero, health_zero, fixed | bit,
                                 values & ~bit, remaining - cost)[0]
                worst = cost + (side_zero if side_zero > side_one else side_one)
                if worst > remaining:
                    continue
                if worst < best_cost or (worst == best_cost and name < best_name):
                    best_cost, best_bit, best_name = worst, bit_index, name
            result = best_cost, best_bit
            if len(memo) < memo_limit:
                memo[key] = result
            return result

        fixed = values = 0
        remaining = budget
        spent = 0
        observations = []
        burn_mask, health_mask = burn_bits, health_bits
        while True:
            if not burn_mask:
                return 'healthy', None, spent, tuple(observations)
            if not health_mask:
                return 'burning', None, spent, tuple(observations)
            cost, bit_index = plan(burn_mask, health_mask, fixed, values, remaining)
            if cost > remaining or bit_index < 0:
                return 'unknown', 'budget', 0, ()
            position = positions[bit_index]
            name = parsed[position][0]
            answer = read(name)
            if type(answer) is not int or answer not in (0, 1):
                raise ValueError('invalid timeout answer')
            observations.append((name, answer))
            spent += parsed[position][1]
            remaining -= parsed[position][1]
            fixed |= 1 << bit_index
            block = masks[bit_index]
            if answer:
                values |= 1 << bit_index
                burn_mask &= block
                health_mask &= block
            else:
                values &= ~(1 << bit_index)
                burn_mask &= universe ^ block
                health_mask &= universe ^ block

    def transitions(self, after=-1):
        with self._db() as db:
            return tuple(db.execute('SELECT boundary,action FROM transitions WHERE boundary>? ORDER BY boundary', (after,)))

    def backfill(self, report_id, rows):
        self._checked_name(report_id, 'report id')
        with self._db() as db:
            receipt = db.execute('SELECT added FROM reports WHERE report_id=?', (report_id,)).fetchone()
        if receipt is not None:
            return receipt[0]
        with self._db() as db:
            base, base_active = db.execute(
                'SELECT base_boundary, base_active FROM meta').fetchone()
            sealed = db.execute('SELECT boundary FROM settings').fetchone()[0]

        observed = array('Q')
        count = 0
        try:
            iterator = iter(rows)
        except TypeError:
            raise ValueError('invalid report rows') from None
        for row in iterator:
            count += 1
            if count > _MAX_REPORT_ROWS:
                raise ValueError('report contains too many rows')
            try:
                tick, requests, errors = row
            except (TypeError, ValueError):
                raise ValueError('invalid observation row') from None
            if (any(type(v) is not int for v in (tick, requests, errors))
                    or not 0 <= tick < 2**63 or not 0 <= errors <= requests < 2**63):
                raise ValueError('invalid observation bucket')
            if not base <= tick < sealed:
                raise ValueError('observation is outside the correctable range')
            observed.append(tick)
            observed.append(requests)
            observed.append(errors)
        if not count:
            raise ValueError('empty report')

        with self._db(write=True) as db:
            base_now, base_active_now = db.execute(
                'SELECT base_boundary, base_active FROM meta').fetchone()
            sealed_now = db.execute('SELECT boundary FROM settings').fetchone()[0]
            if base_now > base or sealed_now != sealed:
                raise ValueError('monitor changed while the report was read')
            if any(observed[index] < base_now for index in range(0, len(observed), 3)):
                raise ValueError('observation is outside the correctable range')
            if db.execute('SELECT COUNT(*) FROM history').fetchone()[0] > _MAX_HISTORY:
                raise ValueError('correction range has too many boundaries')
            # Span capacity counts the non-adjacent evaluated ranges after the
            # reclaim anchor; adjacent ranges were already merged into one span.
            anchor_boundary = db.execute('SELECT boundary FROM anchor').fetchone()[0]
            span_count = len([span for span in self._spans(db)
                              if span[1] > anchor_boundary])
            if span_count > _MAX_PROVISIONAL_SEGMENTS:
                raise ValueError('correction range has too many segments')
            sealed_count = db.execute(
                'SELECT COUNT(*) FROM buckets WHERE tick>=? AND tick<?',
                (base_now, sealed_now)).fetchone()[0]
            if sealed_count + count > _MAX_SEALED_BUCKETS:
                raise ValueError('correction range has too many sealed buckets')
            try:
                db.executemany(
                    'INSERT INTO buckets VALUES (?,?,?)',
                    ((observed[i], str(observed[i + 1]), str(observed[i + 2]))
                     for i in range(0, len(observed), 3)))
            except sqlite3.IntegrityError:
                raise ValueError('bucket is already present or repeated') from None
            self._recompute(db, base_active_now)
            db.execute('INSERT INTO reports VALUES (?,?)', (report_id, count))
        return count

    @staticmethod
    def _checked_tick(value, label):
        if type(value) is not int or not 0 <= value < 2**63:
            raise ValueError('invalid ' + label)
        return value

    def _retire(self, db, floor):
        """Deactivate ordinary raw buckets earlier than ``floor``.

        Cases read their own captured snapshot, so retired raw content is never
        needed again and its pages may be reused.
        """
        db.execute('DELETE FROM buckets WHERE tick<?', (floor,))

    def compact(self, boundary):
        """Advance the retention anchor and retire ordinary raw buckets.

        ``boundary`` must be an evaluated, still-correctable boundary. Returns
        the earliest tick a new case can capture (``boundary - policy.long``).
        Re-submitting the latest successful anchor returns the same floor and
        only reclaims content made unreferenced by released cases.
        """
        self._checked_tick(boundary, 'retention boundary')
        with self._db(write=True) as db:
            anchor_boundary, anchor_floor, committed = db.execute(
                'SELECT boundary, floor, committed FROM anchor').fetchone()
            if committed and boundary == anchor_boundary:
                self._retire(db, anchor_floor)
                return anchor_floor
            if committed and boundary < anchor_boundary:
                raise ValueError('retention anchor is already superseded')
            sealed = db.execute('SELECT boundary FROM settings').fetchone()[0]
            evaluated = db.execute(
                'SELECT 1 FROM history WHERE boundary=?', (boundary,)).fetchone()
            if evaluated is None and boundary != sealed:
                if not self._in_span(self._spans(db), boundary):
                    raise ValueError('retention anchor was never evaluated')
            if boundary > sealed:
                raise ValueError('retention anchor was never evaluated')
            base, base_active = db.execute(
                'SELECT base_boundary, base_active FROM meta').fetchone()
            if boundary < base:
                raise ValueError('retention anchor is already superseded')

            # Activity at the anchor is the result of the current corrected
            # history (the fixed prefix plus correction transitions).
            active = bool(base_active)
            frozen = []
            for prior_boundary, action in db.execute(
                    'SELECT boundary, action FROM expected WHERE boundary<=? '
                    'ORDER BY boundary', (boundary,)):
                active = action == 'open'
                frozen.append((prior_boundary, action))

            # Freeze the corrected transitions at and before the anchor, and
            # continue the correction history from the anchor's activity bit.
            db.execute('DELETE FROM prefix')
            db.executemany('INSERT INTO prefix VALUES (?,?)', frozen)
            db.execute('UPDATE meta SET base_boundary=?, base_active=? WHERE id=1',
                       (boundary, int(active)))
            self._recompute(db, int(active))

            floor = boundary - self.policy.long
            db.execute('UPDATE anchor SET boundary=?, active=?, floor=?, committed=1 WHERE id=1',
                       (boundary, int(active), floor))
            self._retire(db, floor)
            # Registered advance ranges at or before the frozen anchor no longer
            # need correction identity; keep only ranges that continue past it.
            self._prune_spans(db, boundary)
            return floor

    @staticmethod
    def _prune_spans(db, boundary):
        rows = [(int(start), int(stop)) for start, stop in
                db.execute('SELECT start, stop FROM adv_spans ORDER BY start')]
        kept = [(max(start, boundary + 1), stop) for start, stop in rows
                if stop > boundary]
        db.execute('DELETE FROM adv_spans')
        merged = []
        for start, stop in kept:
            if merged and start <= merged[-1][1] + 1:
                merged[-1] = (merged[-1][0], max(merged[-1][1], stop))
            else:
                merged.append((start, stop))
        db.executemany('INSERT INTO adv_spans VALUES (?,?)', merged)

    def capture(self, start, stop):
        """Snapshot raw buckets for ``[start, stop)`` and return a case id."""
        self._checked_tick(start, 'case start')
        self._checked_tick(stop, 'case stop')
        if not start < stop or stop - start > _MAX_CAPTURE_SPAN:
            raise ValueError('invalid case interval')
        with self._db(write=True) as db:
            sealed = db.execute('SELECT boundary FROM settings').fetchone()[0]
            if sealed < 0:
                raise ValueError('monitor has no sealed interval')
            if stop > sealed:
                raise ValueError('case interval is not sealed')
            anchor_boundary, anchor_floor, committed = db.execute(
                'SELECT boundary, floor, committed FROM anchor').fetchone()
            if committed and start < anchor_floor:
                raise ValueError('case interval has been retired')
            if db.execute('SELECT COUNT(*) FROM cases WHERE released=0').fetchone()[0] \
                    >= _MAX_CAPTURES:
                raise ValueError('too many resident cases')
            case_id = db.execute('SELECT next_id FROM captures').fetchone()[0]
            if case_id >= 2**63:
                raise ValueError('case ids are exhausted')
            db.execute('UPDATE captures SET next_id=? WHERE id=1', (case_id + 1,))
            db.execute('INSERT INTO cases VALUES (?,?,?,0)', (case_id, start, stop))
            db.executemany(
                'INSERT INTO case_rows VALUES (?,?,?,?)',
                ((case_id, tick, requests, errors) for tick, requests, errors in
                 db.execute('SELECT tick, requests, errors FROM buckets '
                            'WHERE tick>=? AND tick<?', (start, stop)))
            )
        return case_id

    def evidence_page(self, case_id, start, limit=128):
        """Return ``(next_start, rows)`` from a case without consuming progress."""
        self._checked_tick(case_id, 'case id')
        self._checked_tick(start, 'page start')
        if type(limit) is not int or not 1 <= limit <= _MAX_EVIDENCE_PAGE:
            raise ValueError('invalid page limit')
        with self._db() as db:
            row = db.execute('SELECT start, stop, released FROM cases WHERE case_id=?',
                             (case_id,)).fetchone()
            if row is None:
                raise ValueError('unknown case')
            case_start, case_stop, released = row
            if released:
                raise ValueError('case was released')
            if not case_start <= start <= case_stop:
                raise ValueError('page start is outside the case')
            if start == case_stop:
                return None, ()
            end = min(start + limit, case_stop)
            stored = dict((tick, (request_count, error_count)) for tick, request_count, error_count
                          in db.execute('SELECT tick, requests, errors FROM case_rows '
                                        'WHERE case_id=? AND tick>=? AND tick<?',
                                        (case_id, start, end)))
            rows = []
            for tick in range(start, end):
                if tick in stored:
                    requests, errors = stored[tick]
                    rows.append((tick, int(requests), int(errors)))
                else:
                    rows.append((tick, None, None))
            return (end if end < case_stop else None), tuple(rows)

    def release_capture(self, case_id):
        """Release a case; repeating the release of a created id is harmless."""
        self._checked_tick(case_id, 'case id')
        with self._db(write=True) as db:
            row = db.execute('SELECT released FROM cases WHERE case_id=?',
                             (case_id,)).fetchone()
            if row is None:
                raise ValueError('unknown case')
            if row[0]:
                return None
            db.execute('UPDATE cases SET released=1 WHERE case_id=?', (case_id,))
            db.execute('DELETE FROM case_rows WHERE case_id=?', (case_id,))
        return None

    def poll(self, consumer, limit=32):
        self._checked_name(consumer, 'consumer')
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError('invalid poll limit')
        with self._db(write=True) as db:
            row = db.execute('SELECT next_token FROM consumers WHERE name=?', (consumer,)).fetchone()
            if row is None:
                if db.execute('SELECT COUNT(*) FROM consumers').fetchone()[0] >= _MAX_CONSUMERS:
                    raise ValueError('too many consumers')
                db.execute('INSERT INTO consumers VALUES (?,1)', (consumer,))
                next_token = 1
            else:
                next_token = row[0]
            pending = db.execute('SELECT token FROM batches WHERE consumer=? ORDER BY token LIMIT 1',
                                 (consumer,)).fetchone()
            if pending is not None:
                token = pending[0]
                events = tuple(db.execute(
                    'SELECT operation, boundary, action FROM batches WHERE consumer=? AND token=? '
                    'ORDER BY seq', (consumer, token)))
                return token, events
            confirmed = set(db.execute(
                'SELECT boundary, action FROM confirmed WHERE consumer=?', (consumer,)))
            expected = set(db.execute('SELECT boundary, action FROM expected'))
            retracted = sorted(confirmed - expected)[:limit]
            events = [('retract', boundary, action) for boundary, action in retracted]
            if len(events) < limit:
                added = sorted(expected - confirmed)[:limit - len(events)]
                events.extend(('add', boundary, action) for boundary, action in added)
            if not events:
                return None
            token = next_token
            db.execute('UPDATE consumers SET next_token=? WHERE name=?', (token + 1, consumer))
            db.executemany('INSERT INTO batches VALUES (?,?,?,?,?,?)',
                           ((consumer, token, seq, operation, boundary, action)
                            for seq, (operation, boundary, action) in enumerate(events)))
            return token, tuple(events)

    def ack(self, consumer, token):
        self._checked_name(consumer, 'consumer')
        if type(token) is not int or token < 1:
            raise ValueError('invalid batch token')
        with self._db(write=True) as db:
            row = db.execute('SELECT next_token FROM consumers WHERE name=?', (consumer,)).fetchone()
            if row is None or token >= row[0]:
                raise ValueError('unknown batch token')
            pending = db.execute('SELECT 1 FROM batches WHERE consumer=? AND token=? LIMIT 1',
                                 (consumer, token)).fetchone()
            if pending is not None:
                for operation, boundary, action in db.execute(
                        'SELECT operation, boundary, action FROM batches '
                        'WHERE consumer=? AND token=? ORDER BY seq', (consumer, token)):
                    if operation == 'add':
                        db.execute('INSERT OR IGNORE INTO confirmed VALUES (?,?,?)',
                                   (consumer, boundary, action))
                    else:
                        db.execute('DELETE FROM confirmed WHERE consumer=? AND boundary=? AND action=?',
                                   (consumer, boundary, action))
                db.execute('DELETE FROM batches WHERE consumer=? AND token=?', (consumer, token))
        return None


class _GateBusy(Exception):
    """A lock or evidence conflict made the decision impossible to complete."""


def _check_token(value, label):
    if type(value) is not str or not 1 <= len(value) <= 32 \
            or any(char not in _NAME_CHARS for char in value):
        raise ValueError('invalid ' + label)
    return value


def _check_int63(value, label):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('invalid ' + label)
    return value


class ReleaseGate:
    """Local release gate over one to sixteen independent monitor targets."""

    def __init__(self, path, sources):
        if not isinstance(sources, dict) or not 1 <= len(sources) <= _MAX_TARGETS:
            raise ValueError('invalid release targets')
        ordered = []
        for name, monitor in sources.items():
            _check_token(name, 'target name')
            if type(monitor) is not Monitor:
                raise ValueError('invalid monitor for target ' + name)
            if type(monitor.policy.long) is not int or monitor.policy.long > _MAX_RELEASE_LONG:
                raise ValueError('policy window is too wide for release gating')
            ordered.append((name, os.path.realpath(os.path.abspath(str(monitor.path))),
                            repr(monitor.policy)))
        if len({row[1] for row in ordered}) != len(ordered):
            raise ValueError('each monitor database may back only one target')
        gate_path = os.path.realpath(os.path.abspath(os.fspath(path)))
        if any(gate_path == row[1] for row in ordered):
            raise ValueError('release database must differ from monitor databases')
        self.path = gate_path
        self._targets = tuple(row[0] for row in ordered)
        self._monitors = dict(sources)
        with self._connect(timeout=2) as db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS targets (name TEXT PRIMARY KEY, '
                       'monitor_path TEXT NOT NULL, policy TEXT NOT NULL)')
            existing = tuple(db.execute('SELECT name, monitor_path, policy FROM targets'))
            if existing:
                if ({row[0] for row in existing} != {row[0] for row in ordered}
                        or {row[0]: row[1:] for row in existing}
                        != {row[0]: row[1:] for row in ordered}):
                    raise ValueError('target identity or policy differs from existing gate')
            else:
                db.executemany('INSERT INTO targets VALUES (?,?,?)', ordered)
            db.execute('CREATE TABLE IF NOT EXISTS changes (change_id TEXT PRIMARY KEY, '
                       'boundary INTEGER NOT NULL, finished INTEGER NOT NULL)')
            # Counts are stored as text: individual claims fit int63, but the sum
            # of parallel occupancy may exceed SQLite's signed 64-bit range while
            # the admission math must stay exact Python-integer arithmetic.
            db.execute('CREATE TABLE IF NOT EXISTS claims (change_id TEXT NOT NULL, '
                       'target TEXT NOT NULL, extra_errors TEXT NOT NULL, '
                       'PRIMARY KEY(change_id, target))')

    @contextmanager
    def _connect(self, *, timeout=0):
        db = sqlite3.connect(self.path, timeout=timeout)
        try:
            db.execute('PRAGMA journal_mode=WAL')
        except sqlite3.OperationalError as error:
            db.close()
            if self._is_locked(error):
                raise _GateBusy()
            raise
        try:
            yield db
        except Exception:
            db.rollback()
            db.close()
            raise
        db.commit()
        db.close()

    @staticmethod
    def _is_locked(error):
        return isinstance(error, sqlite3.OperationalError) and \
            ('locked' in str(error).lower() or 'busy' in str(error).lower())

    def _read_only(self, monitor):
        uri = Path(os.path.realpath(os.path.abspath(os.fspath(monitor.path)))).as_uri()
        return sqlite3.connect(uri + '?mode=ro', uri=True, timeout=0)

    def _observe(self, name, db):
        """Observation seam: a target snapshot has just been read on ``db``."""

    def _snapshot_round(self, names):
        connections = []
        try:
            first = {}
            for name in names:
                monitor = self._monitors[name]
                reader = self._read_only(monitor)
                connections.append(reader)
                reader.execute('BEGIN')
                version = reader.execute('PRAGMA data_version').fetchone()[0]
                boundary, short, long, status = monitor._evidence(reader)
                first[name] = (version, boundary, short, long, status)
                self._observe(name, reader)
            # Confirmation phase: every confirmation begins only after every first
            # read finished, so equal versions prove a common committed instant.
            for name, reader in zip(names, connections):
                reader.execute('COMMIT')
                reader.execute('BEGIN')
                version = reader.execute('PRAGMA data_version').fetchone()[0]
                boundary, short, long, status = self._monitors[name]._evidence(reader)
                if (version, boundary, short, long, status) != first[name]:
                    return None
            return {name: first[name][1:] for name in names}
        finally:
            for reader in connections:
                reader.rollback()
                reader.close()

    def _gather_evidence(self, names):
        for _ in range(_EVIDENCE_ROUNDS):
            try:
                evidence = self._snapshot_round(names)
            except sqlite3.OperationalError as error:
                if self._is_locked(error):
                    raise _GateBusy()
                raise
            if evidence is not None:
                return evidence
        raise _GateBusy()

    def begin(self, change_id, boundary, claims):
        _check_token(change_id, 'change id')
        _check_int63(boundary, 'boundary')
        if not isinstance(claims, dict) or not 1 <= len(claims) <= _MAX_CLAIMS:
            raise ValueError('invalid release claims')
        normalized = {}
        for name, extra in claims.items():
            if name not in self._monitors:
                raise ValueError('unknown release target')
            if type(extra) is not int or not 1 <= extra < 2**63:
                raise ValueError('invalid claimed error count')
            normalized[name] = extra
        try:
            with self._connect() as db:
                try:
                    db.execute('BEGIN IMMEDIATE')
                except sqlite3.OperationalError as error:
                    if self._is_locked(error):
                        raise _GateBusy()
                    raise
                existing = db.execute(
                    'SELECT boundary, finished FROM changes WHERE change_id=?',
                    (change_id,)).fetchone()
                if existing is not None:
                    prior_boundary, finished = existing
                    prior = {name: int(value) for name, value in db.execute(
                        'SELECT target, extra_errors FROM claims WHERE change_id=?',
                        (change_id,))}
                    if prior_boundary != boundary or prior != normalized:
                        raise ValueError('change id was already granted another request')
                    if finished:
                        return ('finished', ())
                    return ('granted', ())
                active_count = db.execute(
                    'SELECT COUNT(*) FROM changes WHERE finished=0').fetchone()[0]
                granted_count = db.execute('SELECT COUNT(*) FROM changes').fetchone()[0]
                if active_count >= _MAX_ACTIVE_CHANGES or granted_count >= _MAX_GRANTED_IDS:
                    return ('capacity', ())
                names = sorted(normalized)
                evidence = self._gather_evidence(names)
                occupied = {name: 0 for name in names}
                for value, name in db.execute(
                        'SELECT c.extra_errors, c.target FROM claims c '
                        'JOIN changes h ON h.change_id=c.change_id '
                        'WHERE h.finished=0 AND c.target IN (%s)'
                        % ','.join('?' for _ in names), names):
                    occupied[name] += int(value)
                blocked = []
                for name in names:
                    evidence_boundary, short, long, status = evidence[name]
                    if evidence_boundary != boundary:
                        blocked.append((name, 'stale'))
                        continue
                    if status != 'healthy':
                        blocked.append((name, status))
                        continue
                    policy = self._monitors[name].policy
                    limit = policy.error_budget_ppm * policy.multiplier
                    projected = short.errors + occupied[name] + normalized[name]
                    if projected * 1_000_000 >= limit * short.requests:
                        blocked.append((name, 'short_budget'))
                        continue
                    projected = long.errors + occupied[name] + normalized[name]
                    if projected * 1_000_000 >= limit * long.requests:
                        blocked.append((name, 'long_budget'))
                if blocked:
                    return ('blocked', tuple(blocked))
                db.execute('INSERT INTO changes VALUES (?, ?, 0)', (change_id, boundary))
                db.executemany('INSERT INTO claims VALUES (?,?,?)',
                               ((change_id, name, str(normalized[name])) for name in names))
                return ('granted', ())
        except _GateBusy:
            return ('busy', ())

    def finish(self, change_id):
        _check_token(change_id, 'change id')
        with self._connect(timeout=2) as db:
            db.execute('BEGIN IMMEDIATE')
            existing = db.execute(
                'SELECT 1 FROM changes WHERE change_id=?', (change_id,)).fetchone()
            if existing is None:
                raise ValueError('unknown change id')
            db.execute('UPDATE changes SET finished=1 WHERE change_id=? AND finished=0',
                       (change_id,))
        return None


_MAX_HANDOFF_LONG = 4096
_MAX_HANDOFF_IDS = 64
_MIN_REPLAY_ROWS = 3
_MAX_REPLAY_ROWS = 8192


class CollectorHandoff:
    """Serialize two collectors' views of one monitor across a clock offset."""

    def __init__(self, monitor, primary, standby):
        if type(monitor) is not Monitor:
            raise ValueError('invalid handoff monitor')
        if type(monitor.policy.long) is not int or monitor.policy.long > _MAX_HANDOFF_LONG:
            raise ValueError('policy window is too wide for collector handoff')
        primary = _check_token(primary, 'primary collector')
        standby = _check_token(standby, 'standby collector')
        if primary == standby:
            raise ValueError('collector names must differ')
        self.monitor = monitor
        self.primary = primary
        self.standby = standby
        with monitor._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS handoff ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'primary_name TEXT NOT NULL, standby_name TEXT NOT NULL, '
                       'owner TEXT NOT NULL, '
                       'offset_lo INTEGER, offset_hi INTEGER, switched INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO handoff VALUES (1,?,?,?,NULL,NULL,0)',
                       (primary, standby, primary))
            row = db.execute('SELECT primary_name, standby_name FROM handoff').fetchone()
            if row != (primary, standby):
                raise ValueError('collector names differ from existing handoff')
            db.execute('CREATE TABLE IF NOT EXISTS handoff_evidence ('
                       'local_tick INTEGER NOT NULL, earliest INTEGER NOT NULL, '
                       'latest INTEGER NOT NULL, PRIMARY KEY(local_tick, earliest, latest))')
            db.execute('CREATE TABLE IF NOT EXISTS handoff_ids ('
                       'replay_id TEXT PRIMARY KEY, boundary INTEGER NOT NULL, '
                       'count INTEGER NOT NULL, offset INTEGER NOT NULL, '
                       'state TEXT NOT NULL, result TEXT, detail TEXT, '
                       'final_ack INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS handoff_rows ('
                       'replay_id TEXT NOT NULL, idx INTEGER NOT NULL, '
                       'local_tick INTEGER NOT NULL, requests INTEGER NOT NULL, '
                       'errors INTEGER NOT NULL, PRIMARY KEY(replay_id, idx))')

    def clock_range(self):
        """Return ``(lo, hi)`` allowed monitor-minus-local offsets, or ``None``."""
        with self.monitor._db() as db:
            row = db.execute('SELECT offset_lo, offset_hi FROM handoff').fetchone()
        if row is None or row[0] is None:
            return None
        return int(row[0]), int(row[1])

    def _range_on(self, db, local_tick, earliest, latest):
        lo = earliest - local_tick
        hi = latest - local_tick
        prior_lo, prior_hi = db.execute(
            'SELECT offset_lo, offset_hi FROM handoff').fetchone()
        if prior_lo is not None:
            lo = max(lo, prior_lo)
            hi = min(hi, prior_hi)
        if lo > hi:
            raise ValueError('calibration evidence conflicts with accepted range')
        return lo, hi

    def calibrate(self, local_tick, earliest, latest):
        """Record one evidence interval and return the common offset range."""
        values = (local_tick, earliest, latest)
        if any(type(value) is not int or not 0 <= value < 2**63 for value in values) \
                or earliest > latest:
            raise ValueError('invalid calibration evidence')
        with self.monitor._db(write=True) as db:
            lo, hi = self._range_on(db, local_tick, earliest, latest)
            db.execute('INSERT OR IGNORE INTO handoff_evidence VALUES (?,?,?)', values)
            db.execute('UPDATE handoff SET offset_lo=?, offset_hi=? WHERE id=1', (lo, hi))
        return lo, hi

    def owner(self):
        with self.monitor._db() as db:
            return db.execute('SELECT owner FROM handoff').fetchone()[0]

    def record(self, source, local_tick, requests, errors):
        """Translate a collector-local observation and commit it as-is."""
        if type(source) is not str:
            raise ValueError('invalid observation source')
        if (any(type(v) is not int for v in (local_tick, requests, errors))
                or not 0 <= local_tick < 2**63
                or not 0 <= errors <= requests < 2**63):
            raise ValueError('invalid observation bucket')
        with self.monitor._db(write=True) as db:
            owner = db.execute('SELECT owner FROM handoff').fetchone()[0]
            if source != owner:
                raise ValueError('collector does not own the write path')
            if source == self.standby:
                lo, hi = db.execute(
                    'SELECT offset_lo, offset_hi FROM handoff').fetchone()
                if lo is None or lo != hi:
                    raise ValueError('standby clock is not calibrated')
                offset = int(lo)
            else:
                offset = 0
            tick = local_tick + offset
            if not 0 <= tick < 2**63:
                raise ValueError('translated tick is out of range')
            sealed = db.execute('SELECT boundary FROM settings').fetchone()[0]
            if tick < sealed:
                raise ValueError('observation interval is sealed')
            db.execute('INSERT INTO buckets VALUES (?,?,?) ON CONFLICT(tick) DO UPDATE SET '
                       'requests=excluded.requests, errors=excluded.errors',
                       (tick, str(requests), str(errors)))
        return None

    @staticmethod
    def _replay_row(value):
        try:
            local_tick, requests, errors = value
        except (TypeError, ValueError):
            return None
        if (any(type(v) is not int for v in (local_tick, requests, errors))
                or not 0 <= local_tick < 2**63
                or not 0 <= errors <= requests < 2**63):
            return None
        return local_tick, requests, errors

    @staticmethod
    def _stored_result(result, detail):
        return result, (int(detail) if detail not in (None, '') else None)

    def _validate_clock(self, offset, staged, invalid_idx, count):
        """Return the first invalid replay index, or ``None``."""
        first_bad = None
        previous = None
        for index, local_tick, _, _ in staged:
            tick = local_tick + offset
            if not 0 <= tick < 2**63 or (index and tick != previous + 1):
                first_bad = index
                break
            previous = tick
        if invalid_idx is not None and (first_bad is None or invalid_idx < first_bad):
            return invalid_idx
        if first_bad is not None:
            return first_bad
        if len(staged) == count and previous is not None and previous >= 2**63 - 1:
            return count - 1
        return None

    def _decide(self, db, boundary, offset, staged, invalid_idx):
        """Apply the ordered switch checks inside one committed write txn."""
        actual = db.execute('SELECT boundary FROM settings').fetchone()[0]
        actual = int(actual) if actual >= 0 else None
        if actual != boundary:
            return ('stale', actual), None
        if not staged:
            return ('invalid_replay', 0), None

        invalid = self._validate_clock(offset, staged, invalid_idx, len(staged))
        if invalid is not None:
            return ('invalid_replay', invalid), None

        rows = [(local_tick + offset, requests, errors)
                for _, local_tick, requests, errors in staged]
        first_tick = rows[0][0]
        last_tick = rows[-1][0]
        if first_tick > boundary - 2 or last_tick < boundary:
            return ('coverage', None), None

        replay = {tick: (requests, errors) for tick, requests, errors in rows}
        for tick in (boundary - 2, boundary - 1):
            online = db.execute('SELECT requests, errors FROM buckets WHERE tick=?',
                                (tick,)).fetchone()
            if online is None:
                return ('missing', tick), None
            if (int(online[0]), int(online[1])) != replay[tick]:
                return ('mismatch', tick), None

        for tick, requests, errors in db.execute(
                'SELECT tick, requests, errors FROM buckets WHERE tick>=? ORDER BY tick',
                (boundary,)):
            tick = int(tick)
            if tick > last_tick:
                return ('behind', tick), None
            if (int(requests), int(errors)) != replay[tick]:
                return ('mismatch', tick), None

        for tick, requests, errors in rows:
            if tick < boundary:
                continue
            if db.execute('SELECT 1 FROM buckets WHERE tick=?', (tick,)).fetchone() is None:
                db.execute('INSERT INTO buckets VALUES (?,?,?)',
                           (tick, str(requests), str(errors)))
        db.execute('UPDATE handoff SET owner=?, switched=1 WHERE id=1', (self.standby,))
        return ('switched', boundary), self.standby

    def switch(self, boundary, replay_id, replay, count):
        """Attempt to hand write ownership to the standby collector."""
        if (type(boundary) is not int or not max(2, self.monitor.policy.long) <= boundary < 2**63
                or type(count) is not int or not _MIN_REPLAY_ROWS <= count <= _MAX_REPLAY_ROWS):
            raise ValueError('invalid switch request')
        replay_id = _check_token(replay_id, 'replay id')
        if not callable(getattr(replay, 'read', None)) \
                or not callable(getattr(replay, 'ack', None)):
            raise ValueError('invalid replay callbacks')

        with self.monitor._db(write=True) as db:
            lo, hi = db.execute('SELECT offset_lo, offset_hi FROM handoff').fetchone()
            existing = db.execute(
                'SELECT boundary, count, offset, state, result, detail, final_ack '
                'FROM handoff_ids WHERE replay_id=?', (replay_id,)).fetchone()
            if existing is not None:
                stored_boundary, stored_count, offset, state, result, detail, final_ack = existing
                if stored_boundary != boundary or stored_count != count:
                    raise ValueError('replay id was already started with other parameters')
                offset = int(offset)
                if state == 'done':
                    start = None
                    outcome = self._stored_result(result, detail)
                else:
                    start = db.execute(
                        'SELECT COUNT(*) FROM handoff_rows WHERE replay_id=?',
                        (replay_id,)).fetchone()[0]
                    outcome = None
                done_ack = int(final_ack)
            else:
                if lo is None or lo != hi:
                    return ('uncalibrated', None)
                switched = db.execute('SELECT switched FROM handoff').fetchone()[0]
                if switched:
                    return ('already_switched', None)
                if db.execute("SELECT 1 FROM handoff_ids WHERE state='started' LIMIT 1").fetchone():
                    return ('pending', None)
                if db.execute("SELECT COUNT(*) FROM handoff_ids WHERE state='done'").fetchone()[0] \
                        >= _MAX_HANDOFF_IDS:
                    return ('capacity', None)
                offset = int(lo)
                db.execute('INSERT INTO handoff_ids VALUES (?,?,?,?,?,?,?,0)',
                           (replay_id, boundary, count, offset, 'started', None, None))
                start = 0
                outcome = None
                done_ack = 0

        if outcome is not None:
            if done_ack:
                return outcome
            replay.ack(count)
            with self.monitor._db(write=True) as db:
                db.execute('UPDATE handoff_ids SET final_ack=1 WHERE replay_id=?', (replay_id,))
            return outcome

        staged = []
        invalid_idx = None
        if start is not None:
            with self.monitor._db() as db:
                staged = [(int(index), int(local_tick), int(requests), int(errors))
                          for index, local_tick, requests, errors in db.execute(
                              'SELECT idx, local_tick, requests, errors FROM handoff_rows '
                              'WHERE replay_id=? ORDER BY idx', (replay_id,))]
        index = start if start is not None else 0
        while index < count and invalid_idx is None:
            try:
                value = replay.read(index)
            except OSError:
                raise
            parsed = self._replay_row(value)
            if parsed is None:
                invalid_idx = index
                break
            with self.monitor._db(write=True) as db:
                db.execute('INSERT OR IGNORE INTO handoff_rows VALUES (?,?,?,?,?)',
                           (replay_id, index) + parsed)
            if index + 1 < count:
                try:
                    replay.ack(index + 1)
                except OSError:
                    raise
            index += 1

        with self.monitor._db(write=True) as db:
            row = db.execute(
                'SELECT state, result, detail, final_ack FROM handoff_ids WHERE replay_id=?',
                (replay_id,)).fetchone()
            state, result, detail, final_ack = row
            if state == 'done':
                outcome = self._stored_result(result, detail)
                done_ack = int(final_ack)
            else:
                staged = [(int(i), int(local), int(requests), int(errors))
                          for i, local, requests, errors in db.execute(
                              'SELECT idx, local_tick, requests, errors FROM handoff_rows '
                              'WHERE replay_id=? ORDER BY idx', (replay_id,))]
                outcome, new_owner = self._decide(db, boundary, offset, staged, invalid_idx)
                db.execute('UPDATE handoff_ids SET state=?, result=?, detail=?, final_ack=0 '
                           'WHERE replay_id=?',
                           ('done', outcome[0],
                            '' if outcome[1] is None else str(outcome[1]), replay_id))
                done_ack = 0

        if outcome is not None and done_ack:
            # Every row was confirmed with a commitless per-row ack, which a
            # retry may skip; only a proven idempotent ack is repeated here.
            return outcome
        if outcome is not None:
            replay.ack(count)
            with self.monitor._db(write=True) as db:
                db.execute('UPDATE handoff_ids SET final_ack=1 WHERE replay_id=?', (replay_id,))
            return outcome
