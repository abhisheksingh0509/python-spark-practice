"""Day 17 — solutions."""

from __future__ import annotations

import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import exercises.day17_memory_sizing as ex  # noqa: E402
from exercises.day17_memory_sizing import GB, MB  # noqa: E402


def memory_breakdown(executor_memory_gb, memory_fraction=0.6, storage_fraction=0.5, reserved_mb=300):
    heap_mb = executor_memory_gb * 1024
    usable = heap_mb - reserved_mb
    unified = usable * memory_fraction
    storage = unified * storage_fraction
    return {
        "reserved": float(reserved_mb),
        "unified": unified,
        "storage": storage,
        "execution": unified - storage,     # soft boundary: execution may evict storage
        "user": usable - unified,           # your objects, UDF state, Spark internal metadata
    }


def container_size_gb(executor_memory_gb, overhead_fraction=0.10, min_overhead_mb=384):
    heap_mb = executor_memory_gb * 1024
    overhead_mb = max(min_overhead_mb, heap_mb * overhead_fraction)
    return (heap_mb + overhead_mb) / 1024


def shuffle_partitions_for(shuffle_bytes, total_cores, target_bytes_per_partition=150 * MB):
    wanted = math.ceil(shuffle_bytes / target_bytes_per_partition) if shuffle_bytes else 0
    waves = max(1, math.ceil(wanted / total_cores))
    return waves * total_cores          # a whole number of full waves; never below total_cores


def size_cluster(input_bytes, cores_per_executor=5, gb_per_core=6, bytes_per_core=4 * GB):
    total_cores = max(1, math.ceil(input_bytes / bytes_per_core))
    executors = math.ceil(total_cores / cores_per_executor)
    total_cores = executors * cores_per_executor        # re-derive after rounding up
    return {
        "executors": executors,
        "cores_per_executor": cores_per_executor,
        "total_cores": total_cores,
        "executor_heap_gb": cores_per_executor * gb_per_core,
        "shuffle_partitions": shuffle_partitions_for(input_bytes, total_cores),
    }


def classify_oom(log_line):
    s = log_line.lower()
    if any(k in s for k in ("killed by yarn", "exceeding memory limits", "oomkilled", "memoryoverhead")):
        return "overhead"       # OFF-heap: python workers, netty buffers, too many cores/executor
    if "driver" in s and any(k in s for k in ("outofmemoryerror", "collect", "broadcast")):
        return "driver"         # collect/toPandas/huge broadcast/too many tasks
    if "outofmemoryerror" in s or "java heap space" in s:
        return "executor_heap"  # partition too big, huge collect_list group, big broadcast landed
    return "unknown"


def spill_levers():
    return [
        "increase shuffle partitions",      # free, usually THE fix: smaller working set per task
        "fix skew",                         # one task spilling everything
        "reduce data before the shuffle",   # project, filter, pre-aggregate
        "fewer cores per executor",         # more heap per concurrently running task
        "more executor memory",             # last: scales cost linearly, treats the symptom
    ]


ex.memory_breakdown = memory_breakdown
ex.container_size_gb = container_size_gb
ex.shuffle_partitions_for = shuffle_partitions_for
ex.size_cluster = size_cluster
ex.classify_oom = classify_oom
ex.spill_levers = spill_levers

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Be able to draw the heap from memory: 300 MB reserved | 60% unified (split 50/50 into
    storage and execution, soft boundary) | 40% user. Then overhead on TOP of the heap.
  * The three OOMs have three different fixes: driver -> stop collecting; executor heap ->
    more partitions and fix skew; overhead -> raise memoryOverhead and LOWER cores per
    executor (each Python worker lives outside the heap).
  * 4-5 cores per executor is the empirical sweet spot, between long GC pauses / IO contention
    (fat) and duplicated broadcasts + per-executor overhead (thin).
  * Sizing is a first guess, then you measure. Say that in the interview -- candidates who
    produce an exact number from a formula and stop there are the ones who have not done it.
  * Memory is the LAST lever for spill. Reaching for it first is how teams double their bill
    and keep the same runtime.
""")
