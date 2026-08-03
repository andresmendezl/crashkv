# crashkv

A crash-safe persistent key-value store in pure Python (standard library only, single file). It demonstrates the storage-engine fundamentals underneath systems like Bitcask, LevelDB's log, and database WALs: append-only write-ahead logging, checksummed records, torn-write recovery, fsync discipline, and atomic compaction.

The test suite is the point: it kills real subprocesses mid-write, truncates the log at every byte offset, flips bytes, and injects failures between every step of compaction — and proves no acknowledged write is ever lost.

## Usage

```python
from crashkv import KVStore

with KVStore("data.log") as kv:          # sync="always" by default
    kv.put("user:1", b'{"name": "ada"}')
    kv.get("user:1")                      # b'{"name": "ada"}'
    kv.delete("user:1")
    kv.keys()                             # list of live keys
    kv.compact()                          # reclaim space from dead records
```

Keys are `str`, values are `bytes`. No dependencies; requires Python 3.8+.

## Durability guarantees

Stated precisely:

- **`sync="always"` (default):** `put()` and `delete()` return only after the record's bytes have been written and `os.fsync` has returned. Any write that returned survives process death (`kill -9`, `os._exit`, segfault) and OS crash, to the extent the storage stack honors flush (see scope notes on macOS).
- **`sync="os"`:** the record is written and flushed to the OS page cache before returning. Writes survive *process* death but not kernel panic or power loss. Intended for tests and bulk loads.
- **In both modes:** a crash mid-append can only produce a *torn tail* — a partial final record. Recovery detects it (length/CRC validation) and truncates it. Records before the tail are never affected, because the log is append-only: committed bytes are never rewritten in place.
- **Recovery is idempotent** and itself crash-safe: it only ever truncates bytes that were never acknowledged.

What is *not* guaranteed: a write that never returned (crash inside `put()`) may or may not be present after recovery — that is inherent to any WAL; the contract covers acknowledged writes only.

## Record format

Little-endian, length-prefixed, CRC-protected:

```
+-------------+-------------+--------------------------------------------+
|  length     |  crc32      |  payload  (`length` bytes)                 |
|  uint32 LE  |  uint32 LE  |                                            |
+-------------+-------------+--------------------------------------------+

payload:
+-----------+-------------+---------------------+------------------------+
|  op       |  key_len    |  key (UTF-8)        |  value (raw bytes)     |
|  uint8    |  uint32 LE  |  key_len bytes      |  remaining bytes       |
+-----------+-------------+---------------------+------------------------+

op = 1  PUT      (value follows the key)
op = 2  DELETE   (tombstone; no value)
```

The CRC32 covers the payload. The length field is validated structurally: a record whose payload would extend past end-of-file is invalid by construction, so a huge garbage length can never cause an over-read.

## Recovery algorithm

On open, the log is replayed from offset 0:

1. Read the 8-byte header. Short read → stop (clean EOF or torn header).
2. If `offset + 8 + length` exceeds the file size → stop (torn/garbage length).
3. Read `length` payload bytes; if `crc32(payload)` does not match the stored CRC → stop (torn or corrupt record).
4. Decode the payload; structural nonsense (unknown op, key overrunning the payload, invalid UTF-8 key, tombstone with a value) → stop.
5. Apply to the in-memory index: PUT records the value's file offset and length; DELETE removes the key. Advance and repeat.

Whatever offset replay stopped at is the last committed byte; the file is truncated there (and fsynced) so future appends start on a clean record boundary. Since corruption from a crash can only occur at the tail of an append-only file, stopping at the first bad record loses nothing that was ever acknowledged.

Reads are then served by `pread` at the indexed offset — values are not held in memory, only `key -> (offset, length)`.

## Compaction protocol

Dead bytes (overwritten values, tombstoned keys) accumulate forever in a pure log. `compact()` reclaims them:

1. Write every live record (current value per live key) to `<log>.compact.tmp` in the same directory.
2. `flush` + `fsync` the temp file — its contents are durable *before* it can ever be named as the log.
3. `os.replace(tmp, log)` — an atomic rename on POSIX. This is the single commit point.
4. `fsync` the directory, making the rename itself durable.

Why it is crash-safe at every step:

- **Death during step 1 or 2:** the real log was never touched; the temp file is garbage and is deleted on next open (a leftover `.compact.tmp` is *always* garbage — either the rename never happened, or the same bytes already live under the real name).
- **Death between 2 and 3:** same — old log intact, temp discarded.
- **Death between 3 and 4:** the rename may or may not have reached disk. Either file is a complete, valid, fully-fsynced log containing the same live data, so recovery succeeds from whichever the filesystem kept.
- **Death after 4:** compaction fully committed.

There is no window in which the store's data is only partially present on disk. The tests inject a failure at each of these points (plus a subprocess test that SIGKILLs a process in a tight put/compact loop) and verify a fresh open always yields exactly the correct live set.

## Benchmark

Sequential `put()` throughput, 100-byte values, measured with the included `bench.py` on an Apple M4 (macOS 26.5, APFS, Python 3.9):

```
$ python3 bench.py
value size: 100 bytes
sync=always      2000 writes         46040 writes/sec
sync=os        200000 writes        395124 writes/sec
```

`sync="always"` costs one `fsync` per write, which is the honest price of the durability guarantee; batching multiple keys per sync (group commit) is the standard mitigation and is out of scope here.

## Scope notes

Deliberate simplifications — this is a teaching-sized engine, not a database:

- **Single process, single writer.** No file locking, no concurrent access, no thread safety.
- **The whole keyspace's index lives in memory** (values do not). Bitcask has the same property.
- **macOS fsync caveat:** on Darwin, `os.fsync` flushes to the drive but does not force the drive's own cache (`F_FULLFSYNC` would). The `sync="always"` numbers above are fast partly for this reason. On Linux, `fsync` is the full guarantee the kernel can give. This is a property of the platform, not the log design.
- **CRC32 detects corruption; it does not correct it.** Bit rot in the *middle* of a log (bad disk, not a crash) will cut off replay at that point — by design, since a WAL cannot distinguish it from a torn tail without record-level recovery policies.
- **Compaction is stop-the-world** relative to writes (it runs inline in `compact()`); no background merging, no size-tiering, no hint files.
- **No range scans, TTLs, batches, or transactions.**

## Running the tests

```
$ python3 -m unittest test_crashkv -v
```

24 tests: basic correctness, tombstones, large values, reopen persistence, subprocess `os._exit`/SIGKILL crash recovery, exhaustive truncate-at-every-offset and bit-flip torn-write recovery, and compaction failure injection at every protocol stage.

## License

MIT — see [LICENSE](LICENSE).
