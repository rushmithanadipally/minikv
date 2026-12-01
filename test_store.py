import socket
import threading

from minikv.server import Server
from minikv.store import KVStore


def test_put_get_delete(tmp_path):
    s = KVStore(str(tmp_path / "db.log"))
    s.put(b"a", b"1")
    s.put(b"a", b"2")
    assert s.get(b"a") == b"2"
    assert s.delete(b"a") is True
    assert s.get(b"a") is None
    assert s.delete(b"a") is False


def test_persistence_across_restart(tmp_path):
    p = str(tmp_path / "db.log")
    s = KVStore(p)
    s.put(b"k", b"v")
    s.put(b"gone", b"x")
    s.delete(b"gone")
    s.close()
    s2 = KVStore(p)
    assert s2.get(b"k") == b"v"
    assert s2.get(b"gone") is None


def test_torn_write_is_discarded(tmp_path):
    p = str(tmp_path / "db.log")
    s = KVStore(p)
    s.put(b"good", b"1")
    s.close()
    with open(p, "ab") as f:
        f.write(b"\x00\x01\x02garbage")  # simulated crash mid-write
    s2 = KVStore(p)
    assert s2.get(b"good") == b"1"
    s2.put(b"after", b"2")
    s2.close()
    assert KVStore(p).get(b"after") == b"2"


def test_compaction_shrinks_and_preserves(tmp_path):
    p = str(tmp_path / "db.log")
    s = KVStore(p)
    for i in range(200):
        s.put(b"hot", str(i).encode())
    s.put(b"cold", b"keep")
    assert s.compact() > 0
    assert s.get(b"hot") == b"199" and s.get(b"cold") == b"keep"
    s.put(b"new", b"1")
    s.close()
    assert KVStore(p).get(b"new") == b"1"


def test_concurrent_writes(tmp_path):
    s = KVStore(str(tmp_path / "db.log"))
    def work(n):
        for i in range(50):
            s.put(f"{n}-{i}".encode(), b"x")
    ts = [threading.Thread(target=work, args=(n,)) for n in range(8)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert len(s) == 400


def test_tcp_protocol(tmp_path):
    srv = Server(("127.0.0.1", 0), KVStore(str(tmp_path / "db.log")))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = socket.create_connection(srv.server_address)
    f = c.makefile("rw")
    def cmd(x):
        f.write(x + "\n"); f.flush()
        return f.readline().strip()
    assert cmd("SET name rush") == "OK"
    assert cmd("GET name") == "rush"
    assert cmd("GET nope") == "(nil)"
    assert cmd("DEL name") == "1"
    assert cmd("BOGUS") .startswith("ERR")
    srv.shutdown()
