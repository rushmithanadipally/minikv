"""Bitcask-style key-value store.

Writes append a record to a log file. An in-memory dict maps each key to the
file offset of its latest record, so reads need one seek. Compaction rewrites
the log with only live keys. Records are checksummed, and a torn final record
(from a crash mid-write) is discarded on startup.

Record layout: crc32 (4B) | key_len (4B) | val_len (4B) | flags (1B) | key | value
flags: 0 = put, 1 = delete (tombstone)
"""
import os
import struct
import threading
import zlib

HEADER = struct.Struct(">IIIB")
PUT, DEL = 0, 1


class KVStore:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.RLock()
        self._index: dict[bytes, tuple[int, int]] = {}  # key -> (value offset, value length)
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._f = open(path, "a+b")
        self._recover()

    def _recover(self) -> None:
        """Rebuild the index by scanning the log; truncate any corrupt tail."""
        f = self._f
        f.seek(0)
        pos = 0
        while True:
            head = f.read(HEADER.size)
            if len(head) < HEADER.size:
                break
            crc, klen, vlen, flag = HEADER.unpack(head)
            body = f.read(klen + vlen)
            if len(body) < klen + vlen or zlib.crc32(head[4:] + body) != crc:
                break
            key = body[:klen]
            if flag == DEL:
                self._index.pop(key, None)
            else:
                self._index[key] = (pos + HEADER.size + klen, vlen)
            pos += HEADER.size + klen + vlen
        f.truncate(pos)
        f.seek(0, os.SEEK_END)

    def _append(self, key: bytes, value: bytes, flag: int) -> int:
        payload = struct.pack(">IIB", len(key), len(value), flag) + key + value
        record = struct.pack(">I", zlib.crc32(payload)) + payload
        self._f.seek(0, os.SEEK_END)
        pos = self._f.tell()
        self._f.write(record)
        self._f.flush()
        os.fsync(self._f.fileno())
        return pos

    def put(self, key: bytes, value: bytes) -> None:
        with self._lock:
            pos = self._append(key, value, PUT)
            self._index[key] = (pos + HEADER.size + len(key), len(value))

    def get(self, key: bytes) -> bytes | None:
        with self._lock:
            loc = self._index.get(key)
            if loc is None:
                return None
            self._f.seek(loc[0])
            return self._f.read(loc[1])

    def delete(self, key: bytes) -> bool:
        with self._lock:
            if key not in self._index:
                return False
            self._append(key, b"", DEL)
            del self._index[key]
            return True

    def keys(self) -> list[bytes]:
        with self._lock:
            return sorted(self._index)

    def compact(self) -> int:
        """Rewrite the log with only live keys. Returns bytes reclaimed."""
        with self._lock:
            before = os.path.getsize(self.path)
            tmp = self.path + ".compact"
            live = {k: self.get(k) for k in self._index}
            self._f.close()
            with open(tmp, "wb") as out:
                for k, v in live.items():
                    payload = struct.pack(">IIB", len(k), len(v), PUT) + k + v
                    out.write(struct.pack(">I", zlib.crc32(payload)) + payload)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, self.path)  # atomic swap
            self._index.clear()
            self._f = open(self.path, "a+b")
            self._recover()
            return before - os.path.getsize(self.path)

    def close(self) -> None:
        with self._lock:
            self._f.close()

    def __len__(self) -> int:
        return len(self._index)
