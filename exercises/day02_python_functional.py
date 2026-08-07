"""Day 02 — Functions, closures, decorators, generators, memory discipline.

Run:  python exercises/day02_python_functional.py

Theme: everything today is about *not* materialising data you don't need. That instinct is
what separates a script that dies at 20 GB from one that doesn't.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Callable, Iterable, Iterator

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.asserts import assert_equal, check, header  # noqa: E402

RAW = ["1,alice,120.0", "2,bob,80.5", "bad line", "3,carol,210.0", "4,dan,", "5,eve,45.0"]


def parse_rows(lines: Iterable[str]) -> Iterator[tuple[int, str, float]]:
    """Task 1. Lazily yield (id, name, amount) for well-formed lines; skip the rest.

    A line is well-formed if it splits into exactly 3 parts and the amount parses as float.
    TODO: must be a GENERATOR (use yield). Returning a list fails the laziness check below.
    """
    raise NotImplementedError


def running_total(amounts: Iterable[float]) -> Iterator[float]:
    """Task 2. Yield the cumulative sum so far: [1, 2, 3] -> 1.0, 3.0, 6.0.

    TODO: constant memory, one pass. This is SUM() OVER (ORDER BY ...) with no cluster.
    """
    raise NotImplementedError


def chunked(it: Iterable, size: int) -> Iterator[list]:
    """Task 3. Yield lists of at most `size` items from any iterable.

    TODO: the batching primitive behind every "write every 10 000 rows" loop and every
    JDBC batch insert. Must work on a generator (no len(), no slicing).
    """
    raise NotImplementedError


def retry(times: int = 3, base: float = 0.0, exceptions: tuple = (Exception,)) -> Callable:
    """Task 4. Decorator: retry `times` attempts with exponential backoff, re-raise on the last.

    TODO: three levels (retry -> deco -> wrapper), use functools.wraps, sleep base * 2**attempt.
    Keep base=0.0 in tests so this runs fast.
    """
    raise NotImplementedError


def make_counters(n: int) -> list[Callable[[], int]]:
    """Task 5. Return n zero-arg functions where the i-th returns i.

    TODO: the late-binding closure trap. `[lambda: i for i in range(n)]` returns n-1 every time.
    Fix it with a default-argument bind (or functools.partial).
    """
    raise NotImplementedError


def top_n_streaming(rows: Iterable[tuple[int, str, float]], n: int) -> list[tuple[str, float]]:
    """Task 6. Top n (name, amount) by amount desc, from a stream, without sorting everything.

    TODO: use heapq.nlargest — O(n log k) and bounded memory, versus sorted()[:n] which
    materialises the whole stream. This is the pattern for "top 100 customers from 4 billion rows".
    """
    raise NotImplementedError


def compose(*fns: Callable) -> Callable:
    """Task 7. compose(f, g, h)(x) == h(g(f(x)))  — left to right.

    TODO: this is how a transformation pipeline gets built dynamically from config.
    """
    raise NotImplementedError


def _is_generator(obj) -> None:
    if not hasattr(obj, "__next__"):
        raise AssertionError(f"expected a generator/iterator, got {type(obj).__name__}")


def main() -> None:
    header("Day 02 — functional Python")

    def t1():
        gen = parse_rows(RAW)
        _is_generator(gen)                       # must be lazy, not a list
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
        rows = list(parse_rows(RAW))
        assert_equal(top_n_streaming(rows, 2), [("carol", 210.0), ("alice", 120.0)])

    def t7():
        assert_equal(compose(lambda x: x + 1, lambda x: x * 2, str)(3), "8")

    for name, fn in [("1. parse_rows (lazy)", t1), ("2. running_total", t2), ("3. chunked", t3),
                     ("4. retry decorator", t4), ("5. make_counters (closure)", t5),
                     ("6. top_n_streaming", t6), ("7. compose", t7)]:
        check(name, fn)

    print("\nRecall: qa/week1.md Day 2 — Q1, Q3, Q4, Q8")


if __name__ == "__main__":
    main()
