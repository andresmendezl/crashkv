"""crashkv: a crash-safe persistent key-value store in pure Python.

Single-file storage engine backed by an append-only write-ahead log.
Every record is length-prefixed and protected by a CRC32 checksum, so a
torn write from a crash is detected on the next open and truncated away
without disturbing earlier committed records.

Record layout (little-endian):

    +----------+----------+---------------------------------------+
    | length   | crc32    | payload (`length` bytes)              |
    | uint32   | uint32   |                                       |
    +----------+----------+---------------------------------------+

    payload := op (uint8) | key_len (uint32) | key (utf-8) | value

    op: 1 = PUT (value follows the key)
        2 = DELETE (tombstone, no value)

The CRC covers the payload only; the length field is validated
structurally (a record must fit inside the file). Any record whose
header is short, whose payload is short, or whose CRC does not match is
treated as the torn tail: the log is truncated at the start of that
record and replay stops. Records are only ever appended, so corruption
can only appear at the tail in a crash scenario.

Durability contract:

* ``sync="always"`` (default): ``put``/``delete`` return only after the
  record bytes have been handed to the disk via ``os.fsync``. Every
  acknowledged write survives process death and OS crash (subject to the
  disk honoring flush).
* ``sync="os"``: data is written to the OS page cache (``flush`` only).
  Writes survive process death but not OS/power failure. Intended for
  tests and bulk loads.

Compaction rewrites only the live records to a temporary file in the
same directory, fsyncs it, then atomically publishes it with
``os.replace`` followed by a directory fsync. The old log remains the
valid store until the rename commits, so a crash at any intermediate
step leaves a consistent store.
"""

from __future__ import annotations

import os
import struct
import zlib

__all__ = ["KVStore", "CorruptRecordError"]

_HEADER = struct.Struct("<II")  # length, crc32
_HEADER_SIZE = _HEADER.size  # 8
_PAYLOAD_FIXED = struct.Struct("<BI")  # op, key_len
_PAYLOAD_FIXED_SIZE = _PAYLOAD_FIXED.size  # 5

_OP_PUT = 1
_OP_DELETE = 2

_TMP_SUFFIX = ".compact.tmp"


class CorruptRecordError(Exception):
    """Raised internally when a record fails validation during replay."""


def _fsync_dir(path: str) -> None:
    """fsync the directory containing *path* so renames/creates are durable."""
    dirpath = os.path.dirname(os.path.abspath(path)) or "."
    fd = os.open(dirpath, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _encode_record(op: int, key: str, value: bytes) -> bytes:
    key_bytes = key.encode("utf-8")
    payload = _PAYLOAD_FIXED.pack(op, len(key_bytes)) + key_bytes + value
    return _HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload


def _decode_payload(payload: bytes):
    """Return (op, key, value). Raises CorruptRecordError on structural rot."""
    if len(payload) < _PAYLOAD_FIXED_SIZE:
        raise CorruptRecordError("payload shorter than fixed header")
    op, key_len = _PAYLOAD_FIXED.unpack_from(payload, 0)
    if op not in (_OP_PUT, _OP_DELETE):
        raise CorruptRecordError("unknown op %d" % op)
    key_end = _PAYLOAD_FIXED_SIZE + key_len
    if key_end > len(payload):
        raise CorruptRecordError("key overruns payload")
    try:
        key = payload[_PAYLOAD_FIXED_SIZE:key_end].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CorruptRecordError("key is not valid utf-8") from exc
    value = payload[key_end:]
    if op == _OP_DELETE and value:
        raise CorruptRecordError("tombstone carries a value")
    return op, key, value


class KVStore:
    """Append-only, log-structured key-value store.

    Keys are ``str``, values are ``bytes``. All reads are served from an
    in-memory index of ``key -> (offset, length)`` into the log file,
    rebuilt by replaying the log on open.
    """

    def __init__(self, path: str, sync: str = "always"):
        if sync not in ("always", "os"):
            raise ValueError("sync must be 'always' or 'os', got %r" % (sync,))
        self.path = os.path.abspath(path)
        self.sync = sync
        self._closed = False
        # key -> (payload_offset, op, value_offset, value_len) is overkill;
        # we keep key -> value offsets so `get` never re-parses headers.
        self._index = {}  # key -> (value_offset, value_len)
        self._recover_and_open()

    # ------------------------------------------------------------------
    # Open / recovery
    # ------------------------------------------------------------------

    def _recover_and_open(self) -> None:
        # A leftover compaction temp file is always garbage: either the
        # rename never happened (old log is authoritative) or it landed
        # under the real name already. Remove it.
        tmp = self.path + _TMP_SUFFIX
        if os.path.exists(tmp):
            os.unlink(tmp)

        # Create the log if missing, then replay it.
        exists = os.path.exists(self.path)
        if not exists:
            fd = os.open(self.path, os.O_CREAT | os.O_WRONLY, 0o644)
            os.close(fd)
            _fsync_dir(self.path)

        valid_end = self._replay()

        # Truncate a torn tail so future appends start on a clean boundary.
        actual = os.path.getsize(self.path)
        if valid_end < actual:
            with open(self.path, "r+b") as f:
                f.truncate(valid_end)
                f.flush()
                os.fsync(f.fileno())

        self._file = open(self.path, "ab")
        # 'ab' positions at end-of-file; remember it for offset bookkeeping.
        self._offset = self._file.tell()
        assert self._offset == valid_end
        # 'ab' is write-only; reads use a separate O_RDONLY descriptor.
        self._read_fd = os.open(self.path, os.O_RDONLY)

    def _replay(self) -> int:
        """Rebuild the in-memory index. Returns the offset of the last
        byte of the last valid record (i.e. where the log should end)."""
        index = {}
        valid_end = 0
        with open(self.path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            offset = 0
            while True:
                header = f.read(_HEADER_SIZE)
                if len(header) < _HEADER_SIZE:
                    break  # clean EOF or torn header
                length, crc = _HEADER.unpack(header)
                payload_offset = offset + _HEADER_SIZE
                if payload_offset + length > size:
                    break  # record claims more bytes than the file has
                payload = f.read(length)
                if len(payload) < length:
                    break  # short read (shouldn't happen after size check)
                if zlib.crc32(payload) & 0xFFFFFFFF != crc:
                    break  # torn/corrupt record
                try:
                    op, key, value = _decode_payload(payload)
                except CorruptRecordError:
                    break
                if op == _OP_PUT:
                    key_bytes_len = len(key.encode("utf-8"))
                    value_offset = (
                        payload_offset + _PAYLOAD_FIXED_SIZE + key_bytes_len
                    )
                    index[key] = (value_offset, len(value))
                else:
                    index.pop(key, None)
                offset = payload_offset + length
                valid_end = offset
        self._index = index
        return valid_end

    # ------------------------------------------------------------------
    # Core API
    # ------------------------------------------------------------------

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("store is closed")

    def _append(self, record: bytes) -> None:
        self._file.write(record)
        self._file.flush()
        if self.sync == "always":
            os.fsync(self._file.fileno())

    def put(self, key: str, value: bytes) -> None:
        """Store *value* under *key*. Returns after the record is durable
        (per the configured sync mode)."""
        self._check_open()
        if not isinstance(key, str):
            raise TypeError("key must be str")
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError("value must be bytes-like")
        value = bytes(value)
        record = _encode_record(_OP_PUT, key, value)
        self._append(record)
        key_bytes_len = len(key.encode("utf-8"))
        value_offset = (
            self._offset + _HEADER_SIZE + _PAYLOAD_FIXED_SIZE + key_bytes_len
        )
        self._index[key] = (value_offset, len(value))
        self._offset += len(record)

    def get(self, key: str, default=None):
        """Return the value for *key*, or *default* if absent."""
        self._check_open()
        entry = self._index.get(key)
        if entry is None:
            return default
        value_offset, value_len = entry
        if value_len == 0:
            return b""
        # pread on a dedicated read descriptor: no seek state to disturb.
        return os.pread(self._read_fd, value_len, value_offset)

    def delete(self, key: str) -> bool:
        """Delete *key*. Returns True if it existed. Writes a tombstone
        record either way only when the key exists."""
        self._check_open()
        if key not in self._index:
            return False
        record = _encode_record(_OP_DELETE, key, b"")
        self._append(record)
        del self._index[key]
        self._offset += len(record)
        return True

    def keys(self):
        """Return a list of live keys (snapshot)."""
        self._check_open()
        return list(self._index)

    def __contains__(self, key: str) -> bool:
        self._check_open()
        return key in self._index

    def __len__(self) -> int:
        self._check_open()
        return len(self._index)

    # ------------------------------------------------------------------
    # Compaction
    # ------------------------------------------------------------------

    def compact(self, _failpoint=None) -> None:
        """Rewrite the log keeping only live records.

        Crash-safe protocol:
          1. Write every live record to ``<log>.compact.tmp``.
          2. Flush + fsync the temp file.
          3. ``os.replace(tmp, log)`` — atomic on POSIX.
          4. fsync the directory so the rename itself is durable.

        A crash before step 3 leaves the old log untouched (the stray
        temp file is deleted on next open). A crash at/after step 3 means
        the new, fully-synced log is in place. There is no intermediate
        state in which data is lost.

        *_failpoint* is a test hook: a callable invoked with a stage name
        (``"after_write"``, ``"after_fsync"``, ``"after_replace"``) that
        may raise to simulate dying at that point.
        """
        self._check_open()

        def hit(stage):
            if _failpoint is not None:
                _failpoint(stage)

        tmp = self.path + _TMP_SUFFIX
        new_index = {}
        offset = 0
        tmp_file = open(tmp, "wb")
        try:
            # Snapshot the live set; iterate deterministically.
            for key in list(self._index):
                value = self.get(key)
                record = _encode_record(_OP_PUT, key, value)
                tmp_file.write(record)
                key_bytes_len = len(key.encode("utf-8"))
                new_index[key] = (
                    offset + _HEADER_SIZE + _PAYLOAD_FIXED_SIZE + key_bytes_len,
                    len(value),
                )
                offset += len(record)
            tmp_file.flush()
            hit("after_write")
            os.fsync(tmp_file.fileno())
            hit("after_fsync")
        except BaseException:
            tmp_file.close()
            # Leave/remove the temp file; old log is still authoritative.
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
        tmp_file.close()

        # Atomic publish. Close the old write handle first so we never
        # append to an unlinked file if replace succeeds but reopen fails.
        self._file.close()
        try:
            os.replace(tmp, self.path)
            # The compacted log is now the store; switch the index over
            # before any injected failure so in-memory state matches disk.
            self._index = new_index
            hit("after_replace")
            _fsync_dir(self.path)
        finally:
            # Whatever happened, reattach to whichever file now lives at
            # self.path — that file is a valid log in every crash state.
            self._file = open(self.path, "ab")
            self._offset = self._file.tell()
            os.close(self._read_fd)
            self._read_fd = os.open(self.path, os.O_RDONLY)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        if self._closed:
            return
        self._file.flush()
        if self.sync == "always":
            os.fsync(self._file.fileno())
        self._file.close()
        os.close(self._read_fd)
        self._closed = True

    def __enter__(self) -> "KVStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return "<KVStore %r (%s, sync=%s, %d keys)>" % (
            self.path,
            state,
            self.sync,
            len(self._index),
        )
