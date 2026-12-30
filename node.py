"""One in-memory node. All local events are serialized by the same lock."""
import json
import os
import threading
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue

NODE_ID = os.environ["NODE_ID"]
PEERS = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",") if addr}
outboxes = {peer: Queue() for peer in PEERS}
lock = threading.Lock()


def deliver(peer):
    """A blocked connection stalls only this peer's FIFO queue."""
    while True:
        path, body = outboxes[peer].get()
        while True:
            conn = HTTPConnection(PEERS[peer], timeout=0.8)
            try:
                conn.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.15)


def broadcast(path, body):
    for queue in outboxes.values():
        queue.put((path, body))


def merge_clock(target, other):
    for node, value in other.items():
        target[node] = max(target.get(node, 0), value)


class Chat:
    def __init__(self):
        self.log = []
        self.lamport = 0
        self.seen = {}
        self.pending = {}
        self.clock = {NODE_ID: 0}

    def say(self, text):
        self.lamport += 1
        self.clock[NODE_ID] += 1
        message = {
            "from": NODE_ID, "text": text,
            "lamport": self.lamport, "vc": self.clock.copy(),
        }
        # Only messages already visible to the sender are dependencies.
        broadcast("/chat", {"message": message, "seen": self.seen.copy()})
        self.show(message)

    def show(self, message):
        sender = message["from"]
        self.seen[sender] = self.seen.get(sender, 0) + 1
        self.log.append(message)

    def ready(self, seen):
        return all(self.seen.get(node, 0) >= count for node, count in seen.items())

    def receive(self, packet):
        sender = packet["message"]["from"]
        sequence = packet["seen"].get(sender, 0) + 1
        if self.seen.get(sender, 0) >= sequence:
            return
        self.pending[sender, sequence] = packet
        # Delivering a dependency can unblock messages from other senders.
        while self.pending:
            for key, item in self.pending.items():
                if self.ready(item["seen"]):
                    break
            else:
                return
            message = self.pending.pop(key)["message"]
            self.lamport = max(self.lamport, message["lamport"]) + 1
            merge_clock(self.clock, message["vc"])
            self.clock[NODE_ID] += 1
            self.show(message)


chat = Chat()


def handle(method, path, body):
    if method == "GET" and path == "/health":
        return 200, {"node": NODE_ID}
    if method == "GET" and path == "/log":
        return 200, {"messages": chat.log.copy()}
    if method == "POST" and path == "/say":
        chat.say(body["text"])
        return 200, {}
    if method == "POST" and path == "/chat":
        chat.receive(body)
        return 200, {}
    return 404, {"error": "unknown path"}


class Handler(BaseHTTPRequestHandler):
    def request_json(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(size) or b"{}")
            with lock:
                status, answer = handle(self.command, self.path, body)
        except (KeyError, ValueError, TypeError):
            status, answer = 400, {"error": "invalid request"}
        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = request_json

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for peer in PEERS:
        threading.Thread(target=deliver, args=(peer,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
