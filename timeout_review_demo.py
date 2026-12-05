"""Walk through a read-only late-timeout review at one committed boundary."""
from pathlib import Path
from tempfile import TemporaryDirectory

from burn_alert import Monitor, Policy

POLICY = Policy(short=1, long=2, error_budget_ppm=10_000, multiplier=2)
GROUPS = (
    ('a', 1, ((2, 2),), ((1, 1), (3, 1))),
    ('b', 1, ((2, 1),), ((3, 1),)),
    ('c', 1, ((1, 1),), ((2, 1),)),
)


def build(path):
    monitor = Monitor(path, POLICY)
    for tick, errors in enumerate((0, 0, 0, 1)):
        monitor.record(tick, 100, errors)
    monitor.evaluate(4)
    return monitor


def main():
    with TemporaryDirectory() as temp:
        path = Path(temp) / 'slo.db'
        monitor = build(path)

        calls = []

        def reader(answers):
            def read(name):
                calls.append(name)
                return answers[name]
            return read

        print('budget 1:', monitor.review_timeouts(
            4, GROUPS, budget=1, read=reader({'a': 0, 'b': 0, 'c': 1})))

        calls.clear()
        print('a=0 b=0:', monitor.review_timeouts(
            4, GROUPS, budget=2, read=reader({'a': 0, 'b': 0, 'c': 0})),
            '| queries:', calls)

        calls.clear()
        print('a=1 c=1:', monitor.review_timeouts(
            4, GROUPS, budget=2, read=reader({'a': 1, 'b': 0, 'c': 1})),
            '| queries:', calls)

        calls.clear()

        def advancing(name):
            calls.append(name)
            if name == 'a':
                online = Monitor(path, POLICY)
                online.record(4, 100, 8)
                print('online boundary 5:', online.evaluate(5))
            return 0

        print('open review:', monitor.review_timeouts(
            4, GROUPS, budget=2, read=advancing), '| queries:', calls)
        print('online transitions:', monitor.transitions(),
              'evidence boundary:', monitor.release_evidence()[0])
        print('new request at 4:', monitor.review_timeouts(4, GROUPS, budget=0))


if __name__ == '__main__':
    main()
