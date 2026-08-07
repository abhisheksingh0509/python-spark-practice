"""Day 17 — Memory model, executor sizing, spill and OOM triage. No Spark needed.

Run:  python exercises/day17_memory_sizing.py

These are whiteboard questions. Interviewers ask you to size a cluster out loud, and to tell
three OOMs apart from a log line. Today you encode both as functions so the numbers stick.
"""

from __future__ import annotations

import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402

MB = 1024 ** 2
GB = 1024 ** 3


def memory_breakdown(executor_memory_gb: float,
                     memory_fraction: float = 0.6,
                     storage_fraction: float = 0.5,
                     reserved_mb: int = 300) -> dict[str, float]:
    """Task 1. Break a JVM heap into Spark's regions. Return MB values keyed:
        reserved, unified, storage, execution, user

    Model (memorise this):
        reserved  = reserved_mb                       (~300 MB, fixed)
        usable    = heap - reserved
        unified   = usable * memory_fraction          (spark.memory.fraction, default 0.6)
        storage   = unified * storage_fraction        (spark.memory.storageFraction, default 0.5)
        execution = unified - storage
        user      = usable - unified                  (your objects + Spark internals)

    The storage/execution split is SOFT: execution can evict storage down to the storage floor,
    but storage can never evict execution.
    TODO
    """
    raise NotImplementedError


def container_size_gb(executor_memory_gb: float, overhead_fraction: float = 0.10,
                      min_overhead_mb: int = 384) -> float:
    """Task 2. Total container the scheduler must grant =
    heap + max(min_overhead_mb, heap * overhead_fraction).

    Overhead is OFF-heap: Python workers, netty buffers, JVM metaspace. Return GB.
    TODO
    """
    raise NotImplementedError


def shuffle_partitions_for(shuffle_bytes: int, total_cores: int,
                           target_bytes_per_partition: int = 150 * MB) -> int:
    """Task 3. Recommend a shuffle partition count:
      * aim for ~target_bytes_per_partition per partition
      * round UP to a multiple of total_cores so the last wave is not half empty
      * never return less than total_cores
    TODO
    """
    raise NotImplementedError


def size_cluster(input_bytes: int, cores_per_executor: int = 5,
                 gb_per_core: int = 6, bytes_per_core: int = 4 * GB) -> dict[str, int]:
    """Task 4. A defensible first guess, to be refined from the Spark UI. Return keys:
        executors, cores_per_executor, total_cores, executor_heap_gb, shuffle_partitions

    Rules:
      total_cores        = ceil(input_bytes / bytes_per_core), min 1
      executors          = ceil(total_cores / cores_per_executor)
      total_cores        = executors * cores_per_executor      (re-derive after rounding)
      executor_heap_gb   = cores_per_executor * gb_per_core
      shuffle_partitions = shuffle_partitions_for(input_bytes, total_cores)

    Say out loud why cores_per_executor is 5 and not 30: beyond ~5, HDFS/S3 throughput per JVM
    plateaus and GC pauses grow; below it, broadcast/cached data is duplicated per JVM and you
    pay overhead memory per executor.
    TODO
    """
    raise NotImplementedError


def classify_oom(log_line: str) -> str:
    """Task 5. Return "driver", "executor_heap", "overhead", or "unknown".

    Rules (first match wins, case-insensitive):
      "overhead"       -> the line mentions "killed by yarn", "exceeding memory limits",
                          "oomkilled", or "memoryoverhead"
      "driver"         -> mentions "driver" and ("outofmemoryerror" or "collect" or "broadcast")
      "executor_heap"  -> mentions "outofmemoryerror" or "java heap space"
      "unknown"        -> otherwise
    TODO
    """
    raise NotImplementedError


def spill_levers() -> list[str]:
    """Task 6. Return the levers for heavy spill, CHEAPEST AND MOST EFFECTIVE FIRST, exactly:

        ["increase shuffle partitions", "fix skew", "reduce data before the shuffle",
         "fewer cores per executor", "more executor memory"]

    The ordering IS the answer: memory last, because it scales cost linearly and usually
    treats the symptom.
    TODO
    """
    raise NotImplementedError


def main() -> None:
    header("Day 17 — Memory, sizing, OOM triage")

    def t1():
        b = memory_breakdown(8.0)
        usable = 8 * 1024 - 300
        assert_close(b["reserved"], 300, tol=0.5, label="reserved")
        assert_close(b["unified"], usable * 0.6, tol=0.5, label="unified")
        assert_close(b["storage"], usable * 0.6 * 0.5, tol=0.5, label="storage")
        assert_close(b["execution"], usable * 0.6 * 0.5, tol=0.5, label="execution")
        assert_close(b["user"], usable * 0.4, tol=0.5, label="user")
        print(f"       8 GB heap -> execution {b['execution']:,.0f} MB, storage {b['storage']:,.0f} MB, "
              f"user {b['user']:,.0f} MB")

    def t2():
        assert_close(container_size_gb(32.0), 32 * 1.10, tol=0.01, label="32 GB heap")
        assert_close(container_size_gb(1.0), 1 + 384 / 1024, tol=0.01,
                     label="1 GB heap (the 384 MB floor dominates)")

    def t3():
        assert_equal(shuffle_partitions_for(1500 * MB, 100), 100, "10 partitions wanted -> floor at total_cores")
        assert_equal(shuffle_partitions_for(300 * GB, 200), 2200, "300 GB / 150 MB = 2048 -> round up to 2200")
        assert_equal(shuffle_partitions_for(0, 64), 64, "never below total_cores")

    def t4():
        c = size_cluster(2 * 1024 * GB)          # 2 TB
        assert_equal(c["cores_per_executor"], 5)
        assert_equal(c["total_cores"], c["executors"] * 5, "total cores must be re-derived after rounding")
        assert_equal(c["executor_heap_gb"], 30)
        assert_equal(c["total_cores"] >= 512, True, "2 TB at 4 GB/core needs >= 512 cores")
        assert_equal(c["shuffle_partitions"] % c["total_cores"], 0, "must be a whole number of waves")
        print(f"       2 TB -> {c['executors']} executors x 5 cores x {c['executor_heap_gb']} GB, "
              f"{c['shuffle_partitions']:,} shuffle partitions")

    def t5():
        cases = [
            ("Container killed by YARN for exceeding memory limits. 33.1 GB of 33 GB physical memory used", "overhead"),
            ("Executor pod was OOMKilled by the kubelet", "overhead"),
            ("Driver stacktrace: java.lang.OutOfMemoryError during collect()", "driver"),
            ("java.lang.OutOfMemoryError: Java heap space at org.apache.spark.sql.execution", "executor_heap"),
            ("Task 43 failed: FileNotFoundException", "unknown"),
        ]
        for line, want in cases:
            assert_equal(classify_oom(line), want, f"classify: {line[:45]}...")

    def t6():
        assert_equal(spill_levers(), ["increase shuffle partitions", "fix skew",
                                      "reduce data before the shuffle", "fewer cores per executor",
                                      "more executor memory"])

    for name, fn in [("1. executor memory model", t1), ("2. container size + overhead", t2),
                     ("3. shuffle partition sizing", t3), ("4. cluster sizing", t4),
                     ("5. OOM triage", t5), ("6. spill levers, in order", t6)]:
        check(name, fn)

    print("\nRecall: qa/week3.md Day 17 — Q1, Q2, Q3, Q7")


if __name__ == "__main__":
    main()
