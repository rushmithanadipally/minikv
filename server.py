"""Threaded TCP server speaking a tiny line protocol.

Commands (one per line): SET key value | GET key | DEL key | KEYS | COMPACT | QUIT
Replies: OK, the value, (nil), 1/0, or ERR message.
"""
import socketserver
import sys

from .store import KVStore


class Handler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        store: KVStore = self.server.store
        for raw in self.rfile:
            line = raw.decode("utf-8", "replace").strip()
            if not line:
                continue
            reply = self.execute(store, line)
            if reply is None:
                return
            self.wfile.write((reply + "\n").encode())

    @staticmethod
    def execute(store: KVStore, line: str) -> str | None:
        parts = line.split(" ", 2)
        cmd = parts[0].upper()
        try:
            if cmd == "SET" and len(parts) == 3:
                store.put(parts[1].encode(), parts[2].encode())
                return "OK"
            if cmd == "GET" and len(parts) == 2:
                v = store.get(parts[1].encode())
                return "(nil)" if v is None else v.decode()
            if cmd == "DEL" and len(parts) == 2:
                return "1" if store.delete(parts[1].encode()) else "0"
            if cmd == "KEYS":
                return " ".join(k.decode() for k in store.keys()) or "(empty)"
            if cmd == "COMPACT":
                return f"OK reclaimed {store.compact()} bytes"
            if cmd == "QUIT":
                return None
        except Exception as e:  # keep the connection alive on bad input
            return f"ERR {e}"
        return "ERR unknown command or wrong arguments"


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr, store: KVStore):
        super().__init__(addr, Handler)
        self.store = store


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 7379
    path = sys.argv[2] if len(sys.argv) > 2 else "data/minikv.log"
    with Server(("127.0.0.1", port), KVStore(path)) as srv:
        print(f"minikv listening on 127.0.0.1:{port}, log at {path}")
        srv.serve_forever()


if __name__ == "__main__":
    main()
