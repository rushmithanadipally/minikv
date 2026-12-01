# minikv: a persistent key-value store from scratch

A small Redis-like key-value store in pure Python (no dependencies). It follows the Bitcask design: an append-only log on disk plus an in-memory index, so writes are sequential and reads take one seek. Inspired by the "build your own database" guides in [build-your-own-x](https://github.com/codecrafters-io/build-your-own-x).

## Features

- **Durable writes**: each write is appended and `fsync`ed.
- **Crash recovery**: records carry a CRC32 checksum. On startup the log is replayed to rebuild the index, and a torn or corrupt tail is truncated.
- **Deletes** via tombstone records.
- **Compaction**: rewrites the log with only live keys and swaps it in atomically with `os.replace`.
- **Thread-safe** store, plus a **threaded TCP server** with a text protocol.

## Run

```bash
python -m minikv.server 7379 data/minikv.log
```

In another terminal (`nc localhost 7379` or `telnet localhost 7379`):

```
SET name rushmitha     -> OK
GET name               -> rushmitha
DEL name               -> 1
KEYS                   -> (empty)
COMPACT                -> OK reclaimed 0 bytes
QUIT
```

Use as a library:

```python
from minikv.store import KVStore
db = KVStore("data/my.log")
db.put(b"k", b"v"); print(db.get(b"k"))
```

## Tests

```bash
pip install -r requirements.txt
pytest
```

Tests cover persistence across restarts, a simulated crash mid-write, compaction, concurrent writers, and the TCP protocol.

## Tradeoffs and next steps

- The whole key set lives in memory (a known Bitcask limit). Values stay on disk.
- A single log file. Next: segment files with rotation, background compaction, TTLs, and a binary protocol.
