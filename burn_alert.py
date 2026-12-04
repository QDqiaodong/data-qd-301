"""Evaluate a dual-window availability budget from sealed observation buckets."""
import os
import sqlite3
from array import array
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

_NAME_CHARS = frozenset('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-')
_MAX_REPORT_ROWS = 65_536
_MAX_HISTORY = 65_536
_MAX_SEALED_BUCKETS = 262_144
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
        boundaries = [row[0] for row in
                      db.execute('SELECT boundary FROM history ORDER BY boundary')]
        transitions = []
        active = bool(base_active)
        limit = self.policy.error_budget_ppm * self.policy.multiplier
        for boundary in boundaries:
            if boundary <= base:
                continue  # corrections at and before the retention anchor are fixed
            short = self._window(db, boundary, self.policy.short)
            long = self._window(db, boundary, self.policy.long)
            sufficient = (long.observed == self.policy.long
                          and min(short.requests, long.requests) >= self.policy.minimum_requests)
            if not sufficient:
                continue
            burning = all(w.errors * 1_000_000 >= limit * w.requests for w in (short, long))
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
            return floor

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
