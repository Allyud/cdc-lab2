"""One node for the logical clocks lab."""
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ["PEERS"].split(",") if peer.strip()]

lamport = 0
vector_clock = {NODE_ID: 0}
messages = []
seen_ids = set()
pending = []
pending_ids = set()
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
        if self.path == "/log":
            with state_lock:
                snapshot = list(messages)
            return self.reply(200, {"messages": snapshot})
        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport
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

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        return self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
