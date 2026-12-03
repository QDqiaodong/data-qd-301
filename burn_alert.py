"""Evaluate a dual-window availability budget from sealed observation buckets."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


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
            db.execute('CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'policy TEXT NOT NULL, boundary INTEGER NOT NULL, active INTEGER NOT NULL)')
            identity = repr(policy)
            db.execute('INSERT OR IGNORE INTO settings VALUES (1,?, -1, 0)', (identity,))
            if db.execute('SELECT policy FROM settings').fetchone() != (identity,):
                raise ValueError('policy differs from existing monitor')
            db.execute('CREATE TABLE IF NOT EXISTS buckets (tick INTEGER PRIMARY KEY, '
                       'requests INTEGER NOT NULL, errors INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS transitions (boundary INTEGER PRIMARY KEY, action TEXT NOT NULL)')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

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
                    active = burning
            db.execute('UPDATE settings SET boundary=?, active=? WHERE id=1', (boundary, int(active)))
            return Assessment(short, long, status, bool(active), action)

    def transitions(self, after=-1):
        with self._db() as db:
            return tuple(db.execute('SELECT boundary,action FROM transitions WHERE boundary>? ORDER BY boundary', (after,)))
