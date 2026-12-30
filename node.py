import json
import os
import time
import uuid
import threading
import queue
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {}
seen = {}
pending = {}
store = {}
key_counters = {}
balance = 1000
snapshots = {}
transfer_ids = set()

peer_by_id = {
    peer.rsplit(":", 1)[0]: peer
    for peer in PEERS
}
messages = []
received_ids = set()
lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            conn = None
            try:
                conn = http.client.HTTPConnection(peer, timeout=1)
                conn.request(
                    "POST",
                    message.get("_path", "/internal/message"),
                    json.dumps(message),
                    {"Content-Type": "application/json"}
                )
                response = conn.getresponse()
                response.read()

                if response.status == 200:
                    break

            except (OSError, http.client.HTTPException):
                pass

            finally:
                if conn is not None:
                    conn.close()

            time.sleep(0.2)

        outboxes[peer].task_done()



def append_chat(message):
    sender = message["from"]

    received_ids.add(message["id"])

    messages.append({
        "text": message["text"],
        "from": sender,
        "lamport": message["lamport"],
        "vc": message["vc"],
        "seen": message["seen"]
    })

    seen[sender] = seen.get(sender, 0) + 1


def drain_pending():
    global lamport

    while True:
        delivered = False

        for message_id, message in list(pending.items()):

            ready = all(
                seen.get(node, 0) >= counter
                for node, counter in message["seen"].items()
            )

            if not ready:
                continue

            lamport = max(lamport, message["lamport"]) + 1

            for node, counter in message["vc"].items():
                vc[node] = max(vc.get(node, 0), counter)

            vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

            append_chat(message)
            del pending[message_id]

            delivered = True

        if not delivered:
            break



def clock_before(x, y):
    nodes = set(x) | set(y)

    return (
        all(x.get(n, 0) <= y.get(n, 0) for n in nodes)
        and
        any(x.get(n, 0) < y.get(n, 0) for n in nodes)
    )


def merge_version(key, version):
    versions = store.get(key, [])
    incoming = version["vc"]

    for old in versions:
        if old["vc"] == incoming:
            return

        if clock_before(incoming, old["vc"]):
            return

    versions = [
        old for old in versions
        if not clock_before(old["vc"], incoming)
    ]

    versions.append(version)
    store[key] = versions



# Part 6: Snapshot
# Assigned defense section: Gulzada Marat

def start_snapshot(snapshot_id):
    snapshots[snapshot_id] = {
        "balance": balance,
        "open": set(peer_by_id),
        "in_flight": {
            node: [] for node in peer_by_id
        }
    }

    marker = {
        "_path": "/internal/marker",
        "id": snapshot_id,
        "from": NODE_ID
    }

    for peer in PEERS:
        outboxes[peer].put(marker)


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
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})



        if self.path == "/balance":
            with lock:
                result = balance

            return self.reply(200, {"balance": result})

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path.split("/", 2)[2]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    result = None
                else:
                    result = {
                        "done": not snapshot["open"],
                        "balance": snapshot["balance"],
                        "in_flight": {
                            node: list(amounts)
                            for node, amounts
                            in snapshot["in_flight"].items()
                        }
                    }

            if result is None:
                return self.reply(404, {"error": "unknown snapshot"})

            return self.reply(200, result)

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport, balance


        if self.path == "/transfer":
            try:
                data = self.body()
            except ValueError:
                return self.reply(400, {"error": "invalid JSON"})
            target = data.get("to") if isinstance(data, dict) else None
            amount = data.get("amount") if isinstance(data, dict) else None

            if (
                not isinstance(target, str)
                or target not in peer_by_id
                or type(amount) not in (int, float)
                or not (0 < amount < float("inf"))
            ):
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                balance -= amount

                packet = {
                    "_path": "/internal/transfer",
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": amount
                }

                outboxes[peer_by_id[target]].put(packet)

            return self.reply(200, {"ok": True})

        if self.path == "/internal/transfer":
            data = self.body()

            with lock:
                if data["id"] not in transfer_ids:
                    transfer_ids.add(data["id"])
                    balance += data["amount"]

                    for snapshot in snapshots.values():
                        if data["from"] in snapshot["open"]:
                            snapshot["in_flight"][data["from"]].append(
                                data["amount"]
                            )

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            with lock:
                start_snapshot(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/internal/marker":
            data = self.body()
            snapshot_id = data["id"]

            with lock:
                if snapshot_id not in snapshots:
                    start_snapshot(snapshot_id)

                snapshots[snapshot_id]["open"].discard(data["from"])

            return self.reply(200, {"ok": True})

        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": dict(seen)
                }

                append_chat(message)
                drain_pending()

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})



        if self.path == "/internal/replicate":
            data = self.body()

            with lock:
                merge_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/internal/message":
            message = self.body()

            with lock:
                if message["id"] not in received_ids:
                    pending.setdefault(message["id"], message)
                    drain_pending()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not found"})


    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = self.path[4:]
        data = self.body()

        with lock:
            context = dict(data.get("context", {}))

            counter = max(
                key_counters.get(key, 0),
                context.get(NODE_ID, 0)
            ) + 1

            key_counters[key] = counter
            context[NODE_ID] = counter

            version = {
                "value": data["value"],
                "vc": context
            }

            merge_version(key, version)

            packet = {
                "_path": "/internal/replicate",
                "key": key,
                "version": version
            }

            for peer in PEERS:
                outboxes[peer].put(packet)

        return self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
