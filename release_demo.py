"""Temporary-database example for the multi-target release gate."""
import sqlite3
import tempfile
from pathlib import Path

from burn_alert import Monitor, Policy, ReleaseGate

POLICY = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)


def healthy(path):
    monitor = Monitor(path, POLICY)
    for tick in range(4):
        monitor.record(tick, 100, 0)
    monitor.evaluate(4)
    return monitor


def run(gate, change_id, boundary, claims):
    decision, detail = gate.begin(change_id, boundary, claims)
    if decision == 'granted':
        print('granted %s: start the change, then finish() it once traffic settles' % change_id)
    elif decision == 'finished':
        print('finished %s: an identical retry after release; nothing is billed again' % change_id)
    elif decision == 'blocked':
        for target, reason in detail:
            print('blocked %s on %s: %s' % (change_id, target, reason))
    elif decision == 'busy':
        print('busy %s: a lock or evidence conflict; retry without any partial occupancy' % change_id)
    elif decision == 'capacity':
        print('capacity %s: too many active or retained changes' % change_id)
    return decision, detail


with tempfile.TemporaryDirectory() as temp:
    blue = healthy(Path(temp) / 'blue.db')
    green = healthy(Path(temp) / 'green.db')
    gate = ReleaseGate(Path(temp) / 'gate.db', {'blue': blue, 'green': green})

    print('evidence:', blue.release_evidence()[0], blue.release_evidence()[3])

    run(gate, 'rollout-1', 4, {'blue': 1})                 # granted
    run(gate, 'rollout-1', 4, {'blue': 1})                 # identical retry: granted, no re-billing
    gate.finish('rollout-1')
    run(gate, 'rollout-1', 4, {'blue': 1})                 # finished

    run(gate, 'rollout-2', 4, {'blue': 5})                 # granted: uses the full five-unit headroom
    run(gate, 'rollout-3', 4, {'blue': 1})                 # blocked: short_budget (equality fails)
    gate.finish('rollout-2')
    run(gate, 'rollout-3', 4, {'blue': 1})                 # granted once the headroom is released
    gate.finish('rollout-3')

    # Simulate another controller holding the release-database write lock.
    holder = sqlite3.connect(Path(temp) / 'gate.db')
    holder.execute('PRAGMA journal_mode=WAL')
    holder.execute('BEGIN IMMEDIATE')
    run(gate, 'rollout-4', 4, {'blue': 1})                 # busy, returns immediately
    holder.rollback()
    holder.close()
    run(gate, 'rollout-4', 4, {'blue': 1})                 # the same request is retried: granted
    gate.finish('rollout-4')
