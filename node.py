"""One in-memory node. All local events are serialized by the same lock."""
import json
import os
import threading
import time
import uuid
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

    def receive(self, packet):
        sender = packet["message"]["from"]
        sequence = packet["seen"].get(sender, 0) + 1
        if self.seen.get(sender, 0) >= sequence:
            return
        self.pending[sender, sequence] = packet
        # Delivering a dependency can unblock messages from other senders.
        while self.pending:
            for key, item in self.pending.items():
                if covers(self.seen, item["seen"]):
                    break
            else:
                return
            message = self.pending.pop(key)["message"]
            self.lamport = max(self.lamport, message["lamport"]) + 1
            merge_clock(self.clock, message["vc"])
            self.clock[NODE_ID] += 1
            self.show(message)


def covers(clock, other):
    """Check component-wise dominance, including equality."""
    return all(clock.get(node, 0) >= count for node, count in other.items())


class Store:
    def __init__(self):
        self.versions = {}
        self.counters = {}

    def write(self, key, value, context):
        clock = context.copy()
        clock[NODE_ID] = max(self.counters.get(key, 0), clock.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": clock}
        self.accept(key, version)
        broadcast("/replicate", {"key": key, "version": version})

    def accept(self, key, version):
        clock = version["vc"]
        current = self.versions.get(key, [])
        if any(covers(old["vc"], clock) for old in current):
            return
        # Keep concurrent siblings until a client sends a context covering both.
        siblings = [old for old in current if not covers(clock, old["vc"])]
        self.versions[key] = siblings + [version]
        self.counters[key] = max(self.counters.get(key, 0), clock.get(NODE_ID, 0))


class Snapshot:
    def __init__(self, balance):
        self.balance = balance
        self.open_channels = set(PEERS)
        self.in_flight = {peer: [] for peer in PEERS}

    def result(self):
        return {
            "done": not self.open_channels,
            "balance": self.balance,
            "in_flight": {peer: amounts.copy() for peer, amounts in self.in_flight.items()},
        }


class Bank:
    def __init__(self):
        self.balance = 1000
        self.sent = 0
        self.last_received = {}
        self.snapshots = {}

    def transfer(self, peer, amount):
        if peer not in PEERS or type(amount) is not int or amount <= 0:
            raise ValueError("invalid transfer")
        self.balance -= amount
        self.sent += 1
        outboxes[peer].put(("/credit", {"from": NODE_ID, "seq": self.sent, "amount": amount}))

    def credit(self, peer, seq, amount):
        # FIFO delivery makes the last accepted sequence sufficient for retries.
        if seq <= self.last_received.get(peer, 0):
            return
        self.last_received[peer] = seq
        self.balance += amount
        for snapshot in self.snapshots.values():
            if peer in snapshot.open_channels:
                snapshot.in_flight[peer].append(amount)

    def mark(self, sid, sender=None):
        # Local transfers and markers enter each FIFO under the same lock.
        if sid not in self.snapshots:
            self.snapshots[sid] = Snapshot(self.balance)
            broadcast("/marker", {"id": sid, "from": NODE_ID})
        if sender is not None:
            self.snapshots[sid].open_channels.discard(sender)


bank = Bank()
chat = Chat()
store = Store()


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
    if path.startswith("/kv/"):
        key = path[4:]
        if method == "GET":
            return 200, {"versions": store.versions.get(key, [])}
        if method == "PUT":
            store.write(key, body["value"], body.get("context", {}))
            return 200, {}
    if method == "POST" and path == "/replicate":
        store.accept(body["key"], body["version"])
        return 200, {}
    if method == "GET" and path == "/balance":
        return 200, {"balance": bank.balance}
    if method == "GET" and path.startswith("/snapshot/"):
        snapshot = bank.snapshots.get(path.removeprefix("/snapshot/"))
        if snapshot is None:
            return 404, {"error": "unknown snapshot"}
        return 200, snapshot.result()
    if method == "POST" and path == "/transfer":
        bank.transfer(body["to"], body["amount"])
        return 200, {}
    if method == "POST" and path == "/credit":
        bank.credit(body["from"], body["seq"], body["amount"])
        return 200, {}
    if method == "POST" and path == "/snapshot":
        sid = uuid.uuid4().hex
        bank.mark(sid)
        return 200, {"id": sid}
    if method == "POST" and path == "/marker":
        bank.mark(body["id"], body["from"])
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
