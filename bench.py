"""Micro-benchmark for crashkv: sequential put() throughput per sync mode.

Usage: python3 bench.py [n_writes] [value_size]
"""

import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from crashkv import KVStore  # noqa: E402


def bench(sync: str, n: int, value_size: int) -> float:
    d = tempfile.mkdtemp(prefix="crashkv-bench-")
    path = os.path.join(d, "bench.log")
    value = os.urandom(value_size)
    try:
        with KVStore(path, sync=sync) as kv:
            start = time.perf_counter()
            for i in range(n):
                kv.put("key-%08d" % i, value)
            elapsed = time.perf_counter() - start
        return n / elapsed
    finally:
        shutil.rmtree(d, ignore_errors=True)


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    value_size = int(sys.argv[2]) if len(sys.argv) > 2 else 100
    print("value size: %d bytes" % value_size)
    for sync, default_n in (("always", n or 2000), ("os", n or 200000)):
        rate = bench(sync, default_n, value_size)
        print("sync=%-7s %8d writes  %12.0f writes/sec" % (sync, default_n, rate))


if __name__ == "__main__":
    main()
