from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy


POLICY = Policy(short=2, long=4, error_budget_ppm=10_000, multiplier=3)


def exercise(path):
    monitor = Monitor(path, POLICY)
    for tick, failures in enumerate((0, 0, 6, 6)):
        monitor.record(tick, 100, failures)
    opened = monitor.evaluate(4)
    monitor = Monitor(path, POLICY)
    assert monitor.evaluate(4).transition == ''
    missing = monitor.evaluate(5)
    for tick in range(5, 9):
        monitor.record(tick, 100, 0)
    resolved = monitor.evaluate(9)
    return opened, missing, resolved, monitor.transitions()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        opened, missing, resolved, transitions = exercise(Path(temp) / 'slo.db')
        assert opened.active and missing.active and not resolved.active
        assert transitions == ((4, 'open'), (9, 'resolve'))
        print('boundary=4 open; boundary=5 unknown alert=retained; boundary=9 resolve')
