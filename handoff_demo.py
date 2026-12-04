"""Temporary-database example for collector handoff, interrupted replay and retry."""
import json
import tempfile
from pathlib import Path

from burn_alert import CollectorHandoff, Monitor, Policy

POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)
ROWS = [(12, 100, 0), (13, 100, 0), (14, 100, 0), (15, 100, 0), (16, 100, 0)]


class Replay:
    """Durable upstream staging: confirmed rows are permanently deleted."""

    def __init__(self, path, rows=ROWS):
        self.path = Path(path)
        self.rows = rows
        data = json.loads(self.path.read_text())
        self.present = set(data['present'])
        self.acked = data['acked']
        self.fail_full_ack = data.get('fail_full_ack', False)

    def _save(self):
        self.path.write_text(json.dumps(
            {'present': sorted(self.present), 'acked': self.acked,
             'fail_full_ack': self.fail_full_ack}))

    def read(self, index):
        if index not in self.present:
            raise OSError('confirmed rows were deleted upstream')
        return self.rows[index]

    def ack(self, count):
        if self.fail_full_ack and count == len(self.rows):
            self.fail_full_ack = False
            self.present -= set(range(count))
            self.acked = max(self.acked, count)
            self._save()
            raise OSError('upstream deleted the batch and then failed')
        self.acked = max(self.acked, count)
        self.present -= set(range(count))
        self._save()


def fresh(folder, rows=ROWS):
    path = Path(folder)
    path.mkdir(parents=True, exist_ok=True)
    monitor = Monitor(path / 'slo.db', POLICY)
    for tick in range(4):
        monitor.record(tick, 100, 0)
    assert monitor.evaluate(4).status == 'healthy'
    handoff = CollectorHandoff(monitor, 'primary', 'standby')
    staged = path / 'upstream.json'
    staged.write_text(json.dumps({'present': list(range(len(rows))), 'acked': 0}))
    return monitor, handoff, staged


def main():
    with tempfile.TemporaryDirectory() as temp:
        temp = Path(temp)

        # Calibration narrows to one offset; conflicting evidence is rejected.
        monitor, handoff, _ = fresh(temp / 'cal')
        print('range after (12,2,3):', handoff.calibrate(12, 2, 3))
        print('range after (15,4,5):', handoff.calibrate(15, 4, 5))
        try:
            handoff.calibrate(12, 0, 1)
        except ValueError:
            print('conflict rejected; range stays', handoff.clock_range())

        # A mismatched pre-cut bucket refuses the switch but leaves primary in charge.
        _, handoff, staged = fresh(temp / 'mismatch')
        handoff.calibrate(12, 2, 3)
        handoff.calibrate(15, 4, 5)
        bad = Replay(staged, [(12, 100, 0), (13, 100, 1), (14, 100, 0),
                              (15, 100, 0), (16, 100, 0)])
        print('cut with tick 13 error:', handoff.switch(4, 'cut', bad, 5),
              '| owner:', handoff.owner())
        assert handoff.record('primary', 4, 100, 0) is None
        assert monitor.evaluate(4).status == 'healthy'

        # The upstream process dies after the first row. The committed row 0 is
        # already confirmed and deleted; a reopened handoff resumes with the same id.
        monitor, handoff, staged = fresh(temp / 'crash')
        handoff.calibrate(12, 2, 3)
        handoff.calibrate(15, 4, 5)

        class Interrupted(Replay):
            def read(self, index):
                if index == 1:
                    raise OSError('collector process exited after the first row')
                return Replay.read(self, index)

        try:
            handoff.switch(4, 'replay', Interrupted(staged), 5)
        except OSError as error:
            print('interrupted:', error, '| owner:', handoff.owner())
        assert handoff.record('primary', 4, 100, 0) is None
        state = json.loads(staged.read_text())
        print('deleted rows after interruption:', sorted(set(range(5)) - set(state['present'])))

        reopened = CollectorHandoff(Monitor(monitor.path, POLICY), 'primary', 'standby')
        resumed = Replay(staged)
        print('resume switched:', reopened.switch(4, 'replay', resumed, 5),
              '| reads left:', sorted(resumed.present), '| owner:', reopened.owner())

        # The full-batch acknowledgement deletes every row and then raises. The
        # switch is already durable; the retry only repeats the confirmation.
        monitor, handoff, staged = fresh(temp / 'fullack')
        handoff.calibrate(12, 2, 3)
        handoff.calibrate(15, 4, 5)
        state = json.loads(staged.read_text())
        state['fail_full_ack'] = True
        staged.write_text(json.dumps(state))
        try:
            handoff.switch(4, 'replay', Replay(staged), 5)
        except OSError as error:
            print('full ack failed after deletion:', error)
        reopened = CollectorHandoff(Monitor(monitor.path, POLICY), 'primary', 'standby')
        print('after reopen owner:', reopened.owner(),
              '| boundary:', monitor.release_evidence()[0])
        retry = Replay(staged)
        print('retry after failed full ack:', reopened.switch(4, 'replay', retry, 5),
              '| rows left:', sorted(retry.present))

        # Evaluate past the cut using the standby scale: local 15 maps to monitor 5.
        assert reopened.record('standby', 15, 100, 8) is None
        assessed = monitor.evaluate(6)
        print('boundary 6: short=%s long=%s alert=%s transition=%s' % (
            (assessed.short.errors, assessed.short.requests, assessed.short.observed),
            (assessed.long.errors, assessed.long.requests, assessed.long.observed),
            assessed.active, assessed.transition))
        print('consumer:', monitor.poll('pager'), '| alert:', monitor.release_evidence()[3])

if __name__ == '__main__':
      main()
