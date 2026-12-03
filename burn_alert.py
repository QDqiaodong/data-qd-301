"""Evaluate a dual-window availability budget from sealed observation buckets."""
import sqlite3
from array import array
from contextlib import closing, contextmanager
from dataclasses import dataclass

_NAME_CHARS = frozenset('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-')
_MAX_REPORT_ROWS = 65_536
_MAX_HISTORY = 65_536
_MAX_SEALED_BUCKETS = 262_144
_MAX_CONSUMERS = 32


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
                       'requests INTEGER NOT NULL, errors INTEGER NOT NULL)')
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
                       'requests=excluded.requests, errors=excluded.errors', (tick, requests, errors))

    def _window(self, db, boundary, width):
        requests = errors = observed = 0
        for total, bad in db.execute('SELECT requests, errors FROM buckets WHERE tick>=? AND tick<?',
                                     (boundary - width, boundary)):
            requests += total
            errors += bad
            observed += 1
        return Window(errors, requests, observed)

    def _recompute(self, db, base_active):
        """Rebuild ``expected`` from the fixed prefix and the evaluated history."""
        boundaries = [row[0] for row in
                      db.execute('SELECT boundary FROM history ORDER BY boundary')]
        transitions = []
        active = bool(base_active)
        limit = self.policy.error_budget_ppm * self.policy.multiplier
        for boundary in boundaries:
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
            if base_now != base or sealed_now != sealed:
                raise ValueError('monitor changed while the report was read')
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
                    ((observed[i], observed[i + 1], observed[i + 2])
                     for i in range(0, len(observed), 3)))
            except sqlite3.IntegrityError:
                raise ValueError('bucket is already present or repeated') from None
            self._recompute(db, base_active_now)
            db.execute('INSERT INTO reports VALUES (?,?)', (report_id, count))
        return count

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
