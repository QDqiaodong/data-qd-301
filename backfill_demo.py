from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

POLICY = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)


def exercise(path):
    monitor = Monitor(path, POLICY)
    for tick, errors in ((0, 0), (1, 0), (2, 6), (3, 6)):
        monitor.record(tick, 100, errors)
    opened = monitor.evaluate(4)
    missing = monitor.evaluate(5)
    assert opened.transition == 'open' and missing.status == 'unknown' and missing.active
    notification = monitor.poll('pager')
    assert notification == (1, (('add', 4, 'open'),))
    monitor.ack('pager', notification[0])
    assert monitor.poll('pager') is None

    def interrupted():
        yield (4, 100, 0)
        raise OSError('collector disconnected')

    try:
        monitor.backfill('replay-1', interrupted())
    except OSError:
        pass
    assert monitor.evaluate(5).status == 'unknown'  # the failed report applied nothing
    added = monitor.backfill('replay-1', iter([(4, 100, 0)]))
    after = monitor.evaluate(5)
    audit = monitor.poll('audit')
    monitor.ack('audit', audit[0])
    return added, after, audit


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        added, after, audit = exercise(Path(temp) / 'slo.db')
        print('backfill retried: added=%d; boundary=5 %s active=%s; audit=%r'
              % (added, after.status, after.active, audit))
