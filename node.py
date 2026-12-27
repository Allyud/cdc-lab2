"""One node for the logical clocks lab."""
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ["PEERS"].split(",") if peer.strip()]
PEER_NAMES = {peer.split(":", 1)[0]: peer for peer in PEERS}

lamport = 0
vector_clock = {NODE_ID: 0}
messages = []
seen_ids = set()
pending = []
pending_ids = set()
store = {}
store_counters = {}
store_seen_ids = set()
balance = 1000
transfer_seen_ids = set()
snapshots = {}
channel_queues = {peer: queue.Queue() for peer in PEERS}
state_lock = threading.Lock()


def log_counts():
    counts = {}
    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1
    return counts


def dependencies_satisfied(required):
    counts = log_counts()
    return all(counts.get(node, 0) >= count for node, count in required.items())


def show_message(message):
    """Record one causally-ready message and advance clocks for its delivery."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vector_clock[node] = max(vector_clock.get(node, 0), count)
    vector_clock[NODE_ID] += 1
    messages.append({key: message[key] for key in ("text", "from", "lamport", "vc", "seen")})
    seen_ids.add(message["id"])
    pending_ids.discard(message["id"])


def drain_pending():
    """Show all buffered messages whose causal dependencies have arrived."""
    while True:
        for index, message in enumerate(pending):
            if dependencies_satisfied(message["seen"]):
                pending.pop(index)
                show_message(message)
                break
        else:
            return


def vc_before(left, right):
    nodes = left.keys() | right.keys()
    less_or_equal = all(left.get(node, 0) <= right.get(node, 0) for node in nodes)
    return less_or_equal and any(left.get(node, 0) < right.get(node, 0) for node in nodes)


def apply_version(key, version_id, value, vc):
    """Merge a replicated version, retaining only maximal causal versions."""
    store_counters[key] = max(store_counters.get(key, 0), vc.get(NODE_ID, 0))
    if version_id in store_seen_ids:
        return
    store_seen_ids.add(version_id)
    current = store.setdefault(key, [])
    if any(existing["vc"] == vc for existing in current):
        return
    if any(vc_before(vc, existing["vc"]) for existing in current):
        return
    store[key] = [existing for existing in current if not vc_before(existing["vc"], vc)]
    store[key].append({"value": value, "vc": dict(vc)})


def replicate_version_until_accepted(peer, version):
    url = f"http://{peer}/store-deliver"
    payload = json.dumps(version).encode()
    while True:
        request = Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urlopen(request, timeout=1) as response:
                if 200 <= response.status < 300:
                    return
        except (HTTPError, URLError, TimeoutError, OSError):
            pass
        time.sleep(0.5)


def enqueue_channel(peer, path, payload):
    """Queue transfers and markers together to preserve per-channel FIFO order."""
    channel_queues[peer].put((path, payload))


def channel_worker(peer):
    while True:
        path, payload = channel_queues[peer].get()
        encoded = json.dumps(payload).encode()
        while True:
            request = Request(
                f"http://{peer}{path}", encoded,
                {"Content-Type": "application/json"}, method="POST"
            )
            try:
                with urlopen(request, timeout=1) as response:
                    if 200 <= response.status < 300:
                        break
            except (HTTPError, URLError, TimeoutError, OSError):
                pass
            time.sleep(0.5)
        channel_queues[peer].task_done()


def begin_snapshot(snapshot_id):
    snapshots[snapshot_id] = {
        "done": False,
        "balance": balance,
        "in_flight": {name: [] for name in PEER_NAMES},
        "recording": set(PEER_NAMES),
    }
    marker = {"id": snapshot_id, "from": NODE_ID}
    for peer in PEERS:
        enqueue_channel(peer, "/marker", marker)


def record_marker(snapshot_id, source):
    if snapshot_id not in snapshots:
        begin_snapshot(snapshot_id)
    snapshot = snapshots[snapshot_id]
    snapshot["recording"].discard(source)
    snapshot["done"] = not snapshot["recording"]


def deliver_until_accepted(peer, message):
    """Retry delivery so messages sent during a partition arrive after healing."""
    url = f"http://{peer}/deliver"
    payload = json.dumps(message).encode()
    while True:
        request = Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urlopen(request, timeout=1) as response:
                if 200 <= response.status < 300:
                    return
        except (HTTPError, URLError, TimeoutError, OSError):
            pass
        time.sleep(0.5)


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
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/balance":
            with state_lock:
                current_balance = balance
            return self.reply(200, {"balance": current_balance})
        if self.path == "/log":
            with state_lock:
                snapshot = list(messages)
            return self.reply(200, {"messages": snapshot})
        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]
            with state_lock:
                versions = [
                    {"value": version["value"], "vc": dict(version["vc"])}
                    for version in store.get(key, [])
                ]
            return self.reply(200, {"versions": versions})
        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path[len("/snapshot/"):]
            with state_lock:
                snapshot = snapshots.get(snapshot_id)
                if snapshot is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                result = {
                    "done": snapshot["done"],
                    "balance": snapshot["balance"],
                    "in_flight": {peer: list(amounts) for peer, amounts in snapshot["in_flight"].items()},
                }
            return self.reply(200, result)
        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport, balance
        if self.path == "/say":
            data = self.body()
            if "text" not in data:
                return self.reply(400, {"error": "missing text"})

            message_id = str(uuid.uuid4())
            with state_lock:
                lamport += 1
                vector_clock[NODE_ID] += 1
                sent_vc = dict(vector_clock)
                seen = log_counts()
                message = {
                    "id": message_id,
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": sent_vc,
                    "seen": seen,
                }
                seen_ids.add(message_id)
                messages.append({key: message[key] for key in ("text", "from", "lamport", "vc", "seen")})

            # Start one independent retry loop per peer; the client gets its reply now.
            for peer in PEERS:
                threading.Thread(target=deliver_until_accepted, args=(peer, message), daemon=True).start()
            return self.reply(200, {"ok": True})

        if self.path == "/deliver":
            data = self.body()
            required = ("id", "text", "from", "lamport", "vc", "seen")
            if any(key not in data for key in required):
                return self.reply(400, {"error": "invalid message"})
            try:
                received_time = int(data["lamport"])
            except (TypeError, ValueError):
                return self.reply(400, {"error": "invalid lamport time"})
            received_vc = data["vc"]
            received_seen = data["seen"]
            if not isinstance(received_vc, dict) or any(
                not isinstance(node, str) or not isinstance(count, int) or isinstance(count, bool) or count < 0
                for node, count in received_vc.items()
            ):
                return self.reply(400, {"error": "invalid vector clock"})
            if not isinstance(received_seen, dict) or any(
                not isinstance(node, str) or not isinstance(count, int) or isinstance(count, bool) or count < 0
                for node, count in received_seen.items()
            ):
                return self.reply(400, {"error": "invalid seen counts"})

            with state_lock:
                if data["id"] not in seen_ids and data["id"] not in pending_ids:
                    message = {
                        "id": data["id"],
                        "text": data["text"],
                        "from": data["from"],
                        "lamport": received_time,
                        "vc": dict(received_vc),
                        "seen": dict(received_seen),
                    }
                    pending.append(message)
                    pending_ids.add(data["id"])
                    drain_pending()
            return self.reply(200, {"ok": True})

        if self.path == "/store-deliver":
            data = self.body()
            if any(field not in data for field in ("id", "key", "value", "vc")):
                return self.reply(400, {"error": "invalid version"})
            vc = data["vc"]
            if not isinstance(vc, dict) or any(
                not isinstance(node, str) or not isinstance(count, int) or isinstance(count, bool) or count < 0
                for node, count in vc.items()
            ):
                return self.reply(400, {"error": "invalid version clock"})
            with state_lock:
                apply_version(data["key"], data["id"], data["value"], vc)
            return self.reply(200, {"ok": True})

        if self.path == "/transfer":
            data = self.body()
            target = data.get("to")
            amount = data.get("amount")
            if target not in PEER_NAMES or not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})
            transfer = {"id": str(uuid.uuid4()), "from": NODE_ID, "amount": amount}
            with state_lock:
                balance -= amount
                enqueue_channel(PEER_NAMES[target], "/transfer-deliver", transfer)
            return self.reply(200, {"ok": True})

        if self.path == "/transfer-deliver":
            data = self.body()
            if any(field not in data for field in ("id", "from", "amount")):
                return self.reply(400, {"error": "invalid transfer"})
            amount = data["amount"]
            if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
                return self.reply(400, {"error": "invalid transfer amount"})
            source = data["from"]
            if source not in PEER_NAMES:
                return self.reply(400, {"error": "invalid transfer source"})
            with state_lock:
                if data["id"] not in transfer_seen_ids:
                    transfer_seen_ids.add(data["id"])
                    for snapshot in snapshots.values():
                        if source in snapshot["recording"]:
                            snapshot["in_flight"][source].append(amount)
                    balance += amount
            return self.reply(200, {"ok": True})

        if self.path == "/marker":
            data = self.body()
            if any(field not in data for field in ("id", "from")):
                return self.reply(400, {"error": "invalid marker"})
            if data["from"] not in PEER_NAMES:
                return self.reply(400, {"error": "invalid marker source"})
            with state_lock:
                record_marker(data["id"], data["from"])
            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())
            with state_lock:
                begin_snapshot(snapshot_id)
            return self.reply(200, {"id": snapshot_id})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if not self.path.startswith("/kv/") or self.path == "/kv/":
            return self.reply(404, {"error": "not found"})
        key = self.path[len("/kv/"):]
        data = self.body()
        if "value" not in data or not isinstance(data.get("context", {}), dict):
            return self.reply(400, {"error": "invalid write"})
        context = data.get("context", {})
        if any(
            not isinstance(node, str) or not isinstance(count, int) or isinstance(count, bool) or count < 0
            for node, count in context.items()
        ):
            return self.reply(400, {"error": "invalid context"})
        version_id = str(uuid.uuid4())
        with state_lock:
            counter = max(store_counters.get(key, 0), context.get(NODE_ID, 0)) + 1
            vc = dict(context)
            vc[NODE_ID] = counter
            version = {"id": version_id, "key": key, "value": data["value"], "vc": vc}
            apply_version(key, version_id, data["value"], vc)
        for peer in PEERS:
            threading.Thread(
                target=replicate_version_until_accepted, args=(peer, version), daemon=True
            ).start()
        return self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


for channel_peer in PEERS:
    threading.Thread(target=channel_worker, args=(channel_peer,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
