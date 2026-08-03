"""Tests for crashkv, centered on crash simulation.

Three families of destructive tests:

1. Subprocess crash tests: a child process writes records and dies with
   os._exit(1) (or is SIGKILLed) mid-stream. The parent reopens the log
   and verifies every write the child acknowledged is present.
2. Torn-write tests: the log is truncated at every possible byte offset
   and has bytes flipped; reopen must recover all intact records and
   drop only the corrupted tail.
3. Compaction-crash tests: failure is injected at each stage of the
   compaction protocol; the store must reopen with correct data in
   every case.
"""

import os
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from crashkv import KVStore, _encode_record, _HEADER_SIZE  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


class BaseCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="crashkv-test-")
        self.path = os.path.join(self.dir, "store.log")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)


# ----------------------------------------------------------------------
# Basic correctness
# ----------------------------------------------------------------------


class TestBasics(BaseCase):
    def test_put_get(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("a", b"1")
            kv.put("b", b"2")
            self.assertEqual(kv.get("a"), b"1")
            self.assertEqual(kv.get("b"), b"2")
            self.assertIsNone(kv.get("missing"))
            self.assertEqual(kv.get("missing", b"dflt"), b"dflt")

    def test_overwrite(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("k", b"v1")
            kv.put("k", b"v2")
            self.assertEqual(kv.get("k"), b"v2")
            self.assertEqual(len(kv), 1)

    def test_empty_value(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("empty", b"")
            self.assertEqual(kv.get("empty"), b"")
            self.assertIn("empty", kv)

    def test_delete_and_tombstone(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("k", b"v")
            self.assertTrue(kv.delete("k"))
            self.assertFalse(kv.delete("k"))
            self.assertIsNone(kv.get("k"))
            self.assertNotIn("k", kv)
        # Tombstone must persist across reopen.
        with KVStore(self.path, sync="os") as kv:
            self.assertIsNone(kv.get("k"))
            self.assertEqual(kv.keys(), [])

    def test_keys_and_len(self):
        with KVStore(self.path, sync="os") as kv:
            for i in range(10):
                kv.put("k%d" % i, str(i).encode())
            kv.delete("k3")
            self.assertEqual(len(kv), 9)
            self.assertEqual(sorted(kv.keys()), sorted("k%d" % i for i in range(10) if i != 3))

    def test_unicode_keys(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("clave-ñ-鍵", b"value")
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(kv.get("clave-ñ-鍵"), b"value")

    def test_large_values(self):
        big = os.urandom(4 * 1024 * 1024)  # 4 MiB
        with KVStore(self.path, sync="os") as kv:
            kv.put("big", big)
            kv.put("after", b"x")
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(kv.get("big"), big)
            self.assertEqual(kv.get("after"), b"x")

    def test_reopen_persistence(self):
        with KVStore(self.path, sync="always") as kv:
            for i in range(50):
                kv.put("key-%03d" % i, ("val-%d" % i).encode())
        with KVStore(self.path, sync="os") as kv:
            for i in range(50):
                self.assertEqual(kv.get("key-%03d" % i), ("val-%d" % i).encode())

    def test_type_errors(self):
        with KVStore(self.path, sync="os") as kv:
            with self.assertRaises(TypeError):
                kv.put(b"bytes-key", b"v")
            with self.assertRaises(TypeError):
                kv.put("k", "str-value")

    def test_closed_store_raises(self):
        kv = KVStore(self.path, sync="os")
        kv.close()
        with self.assertRaises(ValueError):
            kv.get("k")
        with self.assertRaises(ValueError):
            kv.put("k", b"v")
        kv.close()  # idempotent

    def test_bad_sync_mode(self):
        with self.assertRaises(ValueError):
            KVStore(self.path, sync="never")


# ----------------------------------------------------------------------
# Subprocess crash tests
# ----------------------------------------------------------------------

CHILD_SCRIPT = r"""
import os, sys
sys.path.insert(0, %(here)r)
from crashkv import KVStore

path = %(path)r
n = %(n)d
mode = %(mode)r

kv = KVStore(path, sync="always")
for i in range(n):
    kv.put("key-%%05d" %% i, ("value-%%d" %% i).encode() * 3)
    # Acknowledge each durable write on stdout, flushed immediately.
    sys.stdout.write("ACK %%d\n" %% i)
    sys.stdout.flush()
if mode == "exit":
    os._exit(1)  # die without closing anything
elif mode == "spin":
    sys.stdout.write("SPINNING\n")
    sys.stdout.flush()
    while True:
        kv.put("hot", os.urandom(64))
"""


class TestSubprocessCrash(BaseCase):
    def _run_child(self, n, mode):
        script = CHILD_SCRIPT % {"here": HERE, "path": self.path, "n": n, "mode": mode}
        return subprocess.Popen(
            [sys.executable, "-c", script],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    def test_child_os_exit_after_acks(self):
        """Child writes N records with sync=always then os._exit(1).
        Every acknowledged record must survive."""
        n = 200
        proc = self._run_child(n, "exit")
        out, err = proc.communicate(timeout=60)
        self.assertEqual(proc.returncode, 1, err.decode())
        acked = [int(l.split()[1]) for l in out.decode().splitlines() if l.startswith("ACK")]
        self.assertEqual(len(acked), n)

        with KVStore(self.path, sync="os") as kv:
            for i in acked:
                self.assertEqual(
                    kv.get("key-%05d" % i),
                    ("value-%d" % i).encode() * 3,
                    "acknowledged write %d lost after crash" % i,
                )

    def test_child_sigkill_mid_write(self):
        """Child writes N records, then hot-loops appending; parent
        SIGKILLs it mid-stream. All N acknowledged records must survive;
        the torn tail (if any) is discarded cleanly."""
        n = 100
        proc = self._run_child(n, "spin")
        acked = []
        deadline = time.time() + 60
        spinning = False
        while time.time() < deadline:
            line = proc.stdout.readline().decode()
            if line.startswith("ACK"):
                acked.append(int(line.split()[1]))
            elif line.startswith("SPINNING"):
                spinning = True
                break
        self.assertTrue(spinning, "child never reached spin phase")
        time.sleep(0.05)  # let it get some writes in flight
        proc.kill()
        proc.wait(timeout=30)
        self.assertEqual(proc.returncode, -signal.SIGKILL)
        self.assertEqual(len(acked), n)

        with KVStore(self.path, sync="os") as kv:
            for i in acked:
                self.assertEqual(kv.get("key-%05d" % i), ("value-%d" % i).encode() * 3)


# ----------------------------------------------------------------------
# Torn-write / corruption tests
# ----------------------------------------------------------------------


class TestTornWrites(BaseCase):
    def _seed(self, n=10):
        records = []
        with KVStore(self.path, sync="os") as kv:
            for i in range(n):
                key, val = "k%d" % i, ("payload-%d" % i).encode()
                kv.put(key, val)
                records.append((key, val))
        return records

    def _record_boundaries(self):
        """Offsets at which each record ends."""
        bounds = []
        size = os.path.getsize(self.path)
        with open(self.path, "rb") as f:
            off = 0
            while off + _HEADER_SIZE <= size:
                (length,) = struct.unpack("<I", f.read(4))
                f.read(4)
                f.seek(length, os.SEEK_CUR)
                off += _HEADER_SIZE + length
                bounds.append(off)
        return bounds

    def test_truncate_every_offset(self):
        """Truncate the log at EVERY byte offset; each reopen must yield
        exactly the records that fit intact before the cut."""
        records = self._seed(6)
        bounds = self._record_boundaries()
        with open(self.path, "rb") as f:
            full = f.read()
        for cut in range(len(full) + 1):
            with open(self.path, "wb") as f:
                f.write(full[:cut])
            intact = sum(1 for b in bounds if b <= cut)
            with KVStore(self.path, sync="os") as kv:
                self.assertEqual(
                    len(kv), intact, "cut at %d: expected %d records" % (cut, intact)
                )
                for key, val in records[:intact]:
                    self.assertEqual(kv.get(key), val, "cut at %d lost %r" % (cut, key))
            # Reopen truncated the tail: log must now end on a boundary.
            self.assertEqual(
                os.path.getsize(self.path),
                bounds[intact - 1] if intact else 0,
            )

    def test_corrupt_byte_in_tail_record(self):
        """Flip a byte inside the last record: only that record dies."""
        records = self._seed(5)
        bounds = self._record_boundaries()
        with open(self.path, "rb") as f:
            full = f.read()
        last_start = bounds[-2]
        for pos in range(last_start, len(full)):
            data = bytearray(full)
            data[pos] ^= 0xFF
            with open(self.path, "wb") as f:
                f.write(bytes(data))
            with KVStore(self.path, sync="os") as kv:
                self.assertEqual(len(kv), 4, "corrupt byte at %d" % pos)
                for key, val in records[:4]:
                    self.assertEqual(kv.get(key), val)

    def test_garbage_appended_after_valid_log(self):
        records = self._seed(4)
        with open(self.path, "ab") as f:
            f.write(os.urandom(37))
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(len(kv), 4)
            for key, val in records:
                self.assertEqual(kv.get(key), val)

    def test_length_field_overrun(self):
        """A tail record whose length field claims more bytes than exist
        must be dropped, not read past EOF."""
        records = self._seed(3)
        # Append a header claiming a huge payload.
        with open(self.path, "ab") as f:
            f.write(struct.pack("<II", 0x7FFFFFFF, 0) + b"short")
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(len(kv), 3)
            for key, val in records:
                self.assertEqual(kv.get(key), val)

    def test_recovery_after_truncation_can_keep_writing(self):
        self._seed(5)
        with open(self.path, "rb") as f:
            full = f.read()
        with open(self.path, "wb") as f:
            f.write(full[: len(full) - 3])  # tear the last record
        with KVStore(self.path, sync="os") as kv:
            kv.put("new", b"after-recovery")
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(kv.get("new"), b"after-recovery")
            self.assertEqual(len(kv), 5)  # 4 survivors + new

    def test_tombstone_in_torn_tail_resurrects_nothing_extra(self):
        """If the DELETE tombstone is the torn record, the key legitimately
        comes back (the delete was never acknowledged as durable...
        it *was* with sync=os only in page cache). Verify replay semantics."""
        with KVStore(self.path, sync="os") as kv:
            kv.put("k", b"v")
            kv.delete("k")
        with open(self.path, "rb") as f:
            full = f.read()
        with open(self.path, "wb") as f:
            f.write(full[:-1])  # tear the tombstone
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(kv.get("k"), b"v")


# ----------------------------------------------------------------------
# Compaction
# ----------------------------------------------------------------------


class _Die(Exception):
    pass


class TestCompaction(BaseCase):
    def _seed(self):
        kv = KVStore(self.path, sync="os")
        for i in range(20):
            kv.put("k%d" % i, ("v%d" % i).encode())
        for i in range(0, 20, 2):
            kv.delete("k%d" % i)
        kv.put("k1", b"v1-final")
        return kv

    def _expected(self):
        exp = {"k%d" % i: ("v%d" % i).encode() for i in range(1, 20, 2)}
        exp["k1"] = b"v1-final"
        return exp

    def _verify(self, kv):
        exp = self._expected()
        self.assertEqual(sorted(kv.keys()), sorted(exp))
        for k, v in exp.items():
            self.assertEqual(kv.get(k), v)

    def test_compact_shrinks_and_preserves(self):
        kv = self._seed()
        before = os.path.getsize(self.path)
        kv.compact()
        after = os.path.getsize(self.path)
        self.assertLess(after, before)
        self._verify(kv)
        kv.close()
        with KVStore(self.path, sync="os") as kv2:
            self._verify(kv2)

    def test_store_usable_after_compact(self):
        kv = self._seed()
        kv.compact()
        kv.put("post", b"compaction-write")
        kv.delete("k1")
        kv.close()
        with KVStore(self.path, sync="os") as kv2:
            self.assertEqual(kv2.get("post"), b"compaction-write")
            self.assertIsNone(kv2.get("k1"))

    def test_crash_at_every_compaction_stage(self):
        """Simulate death at each failure point of the compaction
        protocol. In every case, reopening the store must yield exactly
        the correct live data."""
        for stage in ("after_write", "after_fsync", "after_replace"):
            with self.subTest(stage=stage):
                shutil.rmtree(self.dir, ignore_errors=True)
                os.makedirs(self.dir)
                kv = self._seed()

                def die(s, stage=stage):
                    if s == stage:
                        raise _Die(s)

                if stage == "after_replace":
                    # replace already committed: compact() reattaches and
                    # the raised failpoint propagates from inside.
                    with self.assertRaises(_Die):
                        kv.compact(_failpoint=die)
                else:
                    with self.assertRaises(_Die):
                        kv.compact(_failpoint=die)
                    # pre-replace crash: old log must be untouched and
                    # the live store still fully functional.
                    self._verify(kv)
                kv.close()

                # "Restart the process": fresh open must see correct data.
                with KVStore(self.path, sync="os") as kv2:
                    self._verify(kv2)
                # No stray temp file after recovery.
                self.assertFalse(os.path.exists(self.path + ".compact.tmp"))

    def test_stale_tmp_file_is_ignored_on_open(self):
        with KVStore(self.path, sync="os") as kv:
            kv.put("real", b"data")
        # Plant a bogus leftover temp file with different contents.
        with open(self.path + ".compact.tmp", "wb") as f:
            f.write(_encode_record(1, "fake", b"should-not-appear"))
        with KVStore(self.path, sync="os") as kv:
            self.assertEqual(kv.keys(), ["real"])
            self.assertEqual(kv.get("real"), b"data")
        self.assertFalse(os.path.exists(self.path + ".compact.tmp"))

    def test_compact_in_subprocess_killed(self):
        """Belt-and-braces: run repeated compactions in a child and
        SIGKILL it; parent must always reopen a correct store."""
        seed_and_spin = r"""
import os, sys
sys.path.insert(0, %(here)r)
from crashkv import KVStore
kv = KVStore(%(path)r, sync="os")
for i in range(50):
    kv.put("key-%%d" %% i, b"x" * 100)
sys.stdout.write("SEEDED\n"); sys.stdout.flush()
while True:
    kv.put("churn", os.urandom(200))
    kv.compact()
""" % {"here": HERE, "path": self.path}
        proc = subprocess.Popen(
            [sys.executable, "-c", seed_and_spin],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        line = proc.stdout.readline().decode()
        self.assertEqual(line.strip(), "SEEDED")
        time.sleep(0.1)  # let compactions churn
        proc.kill()
        proc.wait(timeout=30)
        with KVStore(self.path, sync="os") as kv:
            for i in range(50):
                self.assertEqual(kv.get("key-%d" % i), b"x" * 100)


if __name__ == "__main__":
    unittest.main(verbosity=2)
