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
                    "/internal/message",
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

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport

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
                    "vc": dict(vc)
                }

                received_ids.add(message["id"])

                messages.append({
                    "text": message["text"],
                    "from": message["from"],
                    "lamport": message["lamport"],
                    "vc": message["vc"]
                })

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/internal/message":
            message = self.body()

            with lock:
                if message["id"] not in received_ids:
                    received_ids.add(message["id"])

                    lamport = max(lamport, message["lamport"]) + 1

                    for node, counter in message["vc"].items():
                        vc[node] = max(vc.get(node, 0), counter)

                    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                    messages.append({
                        "text": message["text"],
                        "from": message["from"],
                        "lamport": message["lamport"],
                    "vc": message["vc"]
                    })

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
