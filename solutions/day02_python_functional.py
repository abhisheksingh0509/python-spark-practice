"""Day 02 — solutions."""

from __future__ import annotations

import functools
import heapq
import itertools
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exercises.day02_python_functional import RAW, _is_generator  # noqa: E402
from src.asserts import assert_equal, check, header  # noqa: E402


def parse_rows(lines):
    for line in lines:
        parts = line.split(",")
        if len(parts) != 3:
            continue
        try:
            yield int(parts[0]), parts[1], float(parts[2])
        except ValueError:
            continue          # "4,dan," -> float('') raises; skip, don't crash the whole file


def running_total(amounts):
    total = 0.0
    for a in amounts:
        total += a
        yield total


def chunked(it, size):
    it = iter(it)
    while batch := list(itertools.islice(it, size)):
        yield batch


def retry(times=3, base=0.0, exceptions=(Exception,)):
    def deco(fn):
        @functools.wraps(fn)                       # keeps __name__/__doc__/signature
        def wrapper(*args, **kwargs):
            for attempt in range(times):
                try:
                    return fn(*args, **kwargs)
                except exceptions:
                    if attempt == times - 1:
                        raise                      # exhausted: propagate, never swallow
                    time.sleep(base * 2 ** attempt)
        return wrapper
    return deco


def make_counters(n):
    # `lambda: i` would capture i by reference -> every call returns n-1.
    return [lambda i=i: i for i in range(n)]


def top_n_streaming(rows, n):
    top = heapq.nlargest(n, rows, key=lambda r: r[2])   # O(n log k), holds only k items
    return [(name, amt) for _, name, amt in top]


def compose(*fns):
    def run(x):
        for fn in fns:
            x = fn(x)
        return x
    return run


def main():
    header("Day 02 — solutions")

    def t1():
        gen = parse_rows(RAW)
        _is_generator(gen)
        assert_equal(list(gen), [(1, "alice", 120.0), (2, "bob", 80.5), (3, "carol", 210.0), (5, "eve", 45.0)])

    def t2():
        assert_equal(list(running_total([1.0, 2.0, 3.0])), [1.0, 3.0, 6.0])

    def t3():
        assert_equal([b for b in chunked(iter(range(7)), 3)], [[0, 1, 2], [3, 4, 5], [6]])

    def t4():
        calls = {"n": 0}

        @retry(times=3, base=0.0)
        def flaky():
            calls["n"] += 1
            if calls["n"] < 3:
                raise ValueError("boom")
            return "ok"

        assert_equal(flaky(), "ok")
        assert_equal(calls["n"], 3, "attempts")
        assert_equal(flaky.__name__, "flaky", "functools.wraps preserved __name__")

    def t5():
        assert_equal([f() for f in make_counters(3)], [0, 1, 2])

    def t6():
        assert_equal(top_n_streaming(list(parse_rows(RAW)), 2), [("carol", 210.0), ("alice", 120.0)])

    def t7():
        assert_equal(compose(lambda x: x + 1, lambda x: x * 2, str)(3), "8")

    for name, fn in [("1. parse_rows (lazy)", t1), ("2. running_total", t2), ("3. chunked", t3),
                     ("4. retry decorator", t4), ("5. make_counters (closure)", t5),
                     ("6. top_n_streaming", t6), ("7. compose", t7)]:
        check(name, fn)

    print("""
Notes worth internalising
  1. `continue` on a bad row + a counter is the quarantine pattern. Crashing on line 3 of a
     40 GB file, or silently returning [], are both wrong.
  3. islice on an iterator is the only version that works on a generator — no len, no slicing.
  4. Without functools.wraps you lose __name__ and every log line says "wrapper".
  5. Late binding: closures capture the variable, not its value at definition time.
  6. heapq.nlargest is bounded memory; sorted(...)[:n] materialises everything.
""")


if __name__ == "__main__":
    main()
