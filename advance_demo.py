"""Temporary-database example of continuous advance and a scheduling checkpoint."""
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)


class _Pause(Exception):
    """Models the worker stopping at a scheduling checkpoint."""


def main():
    with TemporaryDirectory() as temp:
        path = Path(temp) / 'slo.db'
        monitor = Monitor(path, POLICY)
        for tick in range(9):
            if tick == 6:
                continue
            monitor.record(tick, 100, 8 if tick in (3, 7) else 0)
        assert monitor.evaluate(2).status == 'healthy'

        def pause(at, assessment):
            # The prefix is already committed; another connection sees it.
            committed = Monitor(path, POLICY).release_evidence()[0]
            print('checkpoint at=%d status=%s committed=%d'
                  % (at, assessment.status, committed))
            raise _Pause()

        try:
            monitor.advance(9, checkpoint_at=4, on_checkpoint=pause)
        except _Pause:
            pass
        print('after stop: boundary=%d transitions=%s'
              % (monitor.release_evidence()[0], monitor.transitions()))

        pager = monitor.poll('pager')
        print('pager initial:', pager)
        monitor.ack('pager', pager[0])

        monitor.advance(9)                          # resume past the checkpoint
        monitor.backfill('tick-6', [(6, 100, 0)])
        print('corrected: transitions=%s evidence=%d'
              % (monitor.transitions(), monitor.release_evidence()[0]))
        print('pager correction:', monitor.poll('pager'))
        print('compact(8) floor:', monitor.compact(8))


if __name__ == '__main__':
    main()
