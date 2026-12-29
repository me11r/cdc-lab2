"""One node implementing Lamport clocks, vector clocks, causal broadcast, and replicated KV store."""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]  # e.g. "node-a"
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]  # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()
lamport = 0
vc = {}
seq = 0
log = []
log_counts = {}
seen_ids = set()
pending = []

kv_store = {}
kv_counter = {}

PEER_IDS = [p.split(":")[0] for p in PEERS]
balance = 1000
snapshots = {}

peer_queues = {peer: queue.Queue() for peer in PEERS}


def vc_before(a, b):
    """Return True if vector clock `a` strictly happened before `b`."""
    keys = set(a.keys()) | set(b.keys())
    return all(a.get(k, 0) <= b.get(k, 0) for k in keys) and any(a.get(k, 0) < b.get(k, 0) for k in keys)


def merge_kv_version(key, version):
    """Merge a version into `kv_store[key]`, keeping concurrent versions and dropping superseded ones."""
    versions = kv_store.setdefault(key, [])
    new_vc = version["vc"]
    kv_counter[key] = max(kv_counter.get(key, 0), new_vc.get(NODE_ID, 0))
    for existing in versions:
        if existing["vc"] == new_vc or vc_before(new_vc, existing["vc"]):
            return
    kv_store[key] = [v for v in versions if not vc_before(v["vc"], new_vc)]
    kv_store[key].append(version)


def can_deliver(msg_seen):
    """Return True once this node has delivered at least as many messages per sender as `msg_seen`."""
    return all(log_counts.get(k, 0) >= v for k, v in msg_seen.items())


def deliver_message(msg):
    """Deliver a chat message and advance Lamport and vector clocks."""
    global lamport
    lamport = max(lamport, msg["lamport"]) + 1
    for k, v in msg["vc"].items():
        vc[k] = max(vc.get(k, 0), v)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    sender = msg["from"]
    log_counts[sender] = log_counts.get(sender, 0) + 1
    log.append({
        "text": msg["text"],
        "from": sender,
        "lamport": msg["lamport"],
        "vc": msg["vc"],
    })


def drain_pending():
    """Deliver any buffered messages whose causal dependencies are now satisfied."""
    progressed = True
    while progressed:
        progressed = False
        remaining = []
        for m in pending:
            if can_deliver(m["seen"]):
                deliver_message(m)
                progressed = True
            else:
                remaining.append(m)
        pending[:] = remaining


def peer_worker(peer, q):
    """Deliver queued RPCs to a single peer in FIFO order, retrying on failure/partition."""
    while True:
        path, payload = q.get()
        data = json.dumps(payload).encode()
        url = f"http://{peer}{path}"
        while True:
            try:
                req = urllib.request.Request(
                    url,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=1.0) as resp:
                    if 200 <= resp.status < 300:
                        break
            except Exception:
                time.sleep(0.2)
        q.task_done()


for _peer, _q in peer_queues.items():
    threading.Thread(target=peer_worker, args=(_peer, _q), daemon=True).start()


def broadcast(path, payload):
    """Enqueue an RPC for every peer."""
    for q in peer_queues.values():
        q.put((path, payload))


def init_snapshot(snap_id):
    """Record local balance and start recording incoming channels for `snap_id` (caller holds `lock`)."""
    snapshots[snap_id] = {
        "balance": balance,
        "in_flight": {p: [] for p in PEER_IDS},
        "recording": {p: True for p in PEER_IDS},
        "done": len(PEER_IDS) == 0,
    }


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length > 0 else b""
        return json.loads(raw) if raw else {}

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(log)})
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with lock:
                return self.reply(200, {"versions": list(kv_store.get(key, []))})
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            snap_id = self.path[10:]
            with lock:
                snap = snapshots.get(snap_id)
                if snap is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {
                    "done": snap["done"],
                    "balance": snap["balance"],
                    "in_flight": {k: list(v) for k, v in snap["in_flight"].items()},
                })
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport, seq
        if self.path == "/say":
            data = self.body()
            text = data.get("text", "")
            with lock:
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                seq += 1
                msg_id = f"{NODE_ID}:{seq}"
                msg_vc = dict(vc)
                msg_seen = dict(log_counts)
                msg = {
                    "id": msg_id,
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": msg_vc,
                    "seen": msg_seen,
                }
                seen_ids.add(msg_id)
                log_counts[NODE_ID] = log_counts.get(NODE_ID, 0) + 1
                log.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": msg_vc,
                })
                drain_pending()
                broadcast("/internal/msg", msg)
            return self.reply(200, {"ok": True})

        if self.path == "/internal/msg":
            msg = self.body()
            msg_id = msg["id"]
            with lock:
                if msg_id in seen_ids:
                    return self.reply(200, {"ok": True})
                seen_ids.add(msg_id)
                if can_deliver(msg["seen"]):
                    deliver_message(msg)
                    drain_pending()
                else:
                    pending.append(msg)
            return self.reply(200, {"ok": True})

        if self.path == "/internal/kv":
            payload = self.body()
            with lock:
                merge_kv_version(payload["key"], payload["version"])
            return self.reply(200, {"ok": True})

        if self.path == "/transfer":
            global balance
            data = self.body()
            to_node = data["to"]
            amount = data["amount"]
            if to_node == NODE_ID:
                return self.reply(200, {"ok": True})
            target_peer = next((p for p in PEERS if p.split(":")[0] == to_node), None)
            if not target_peer:
                return self.reply(400, {"error": f"unknown peer {to_node}"})
            # Enqueue under lock so a concurrent snapshot cannot observe the debit and send its marker first.
            with lock:
                balance -= amount
                peer_queues[target_peer].put(("/internal/transfer", {"from": NODE_ID, "amount": amount}))
            return self.reply(200, {"ok": True})

        if self.path == "/internal/transfer":
            data = self.body()
            sender = data["from"]
            amount = data["amount"]
            with lock:
                balance += amount
                for snap in snapshots.values():
                    if snap["recording"].get(sender, False):
                        snap["in_flight"][sender].append(amount)
            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snap_id = f"{NODE_ID}-{uuid.uuid4().hex[:8]}"
            # Broadcast markers under lock to preserve FIFO ordering relative to queued transfers.
            with lock:
                init_snapshot(snap_id)
                broadcast("/internal/marker", {"id": snap_id, "from": NODE_ID})
            return self.reply(200, {"id": snap_id})

        if self.path == "/internal/marker":
            data = self.body()
            snap_id = data["id"]
            sender = data["from"]
            with lock:
                if snap_id not in snapshots:
                    init_snapshot(snap_id)
                    broadcast("/internal/marker", {"id": snap_id, "from": NODE_ID})
                snapshots[snap_id]["recording"][sender] = False
                snapshots[snap_id]["done"] = not any(snapshots[snap_id]["recording"].values())
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            data = self.body()
            value = data.get("value")
            context = data.get("context") or {}
            with lock:
                new_vc = dict(context)
                next_cnt = max(kv_counter.get(key, 0), new_vc.get(NODE_ID, 0)) + 1
                kv_counter[key] = next_cnt
                new_vc[NODE_ID] = next_cnt
                version = {"value": value, "vc": new_vc}
                merge_kv_version(key, version)
                broadcast("/internal/kv", {"key": key, "version": version})
            return self.reply(200, {"ok": True, "vc": new_vc})
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.daemon_threads = True
    server.serve_forever()
