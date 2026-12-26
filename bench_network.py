"""Linux only. Use a disposable mongod on loopback port 27081."""

import os
import time
import threading
import socket
import select
import json
import http.server
from pathlib import Path
from uuid import uuid4
from collections import Counter

if __name__ != "__main__" or os.getenv("JOINBOT_LOCAL_TEST") != "1":
    raise SystemExit("Run only with JOINBOT_LOCAL_TEST=1 on disposable MongoDB")
name = "meter_" + uuid4().hex
os.environ.update(BOT_TOKEN="", MONGODB_URI="", OWNER_IDS="11", BOT_DISPLAY_NAME="Demo", BOT_USERNAME="demo")
t = time.monotonic
begin = t()
import bot  # noqa: E402
import requests  # noqa: E402
import pymongo  # noqa: E402

c = Counter()
lock = threading.Lock()


def relay(a, port, label):
    b = socket.create_connection(("127.0.0.1", port))
    with a, b:
        while True:
            for s in select.select([a, b], [], [])[0]:
                d = s.recv(65536)
                if not d:
                    return
                with lock:
                    c[label + ("_out" if s == a else "_in")] += len(d)
                (b if s == a else a).sendall(d)


def serve(port, dest, label):
    with socket.create_server(("127.0.0.1", port)) as server:
        while True:
            a, _ = server.accept()
            threading.Thread(target=relay, args=(a, dest, label), daemon=True).start()


def run(f, *args):
    threading.Thread(target=f, args=args, daemon=True).start()


class API(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        json.loads(self.rfile.read(int(self.headers["content-length"])))
        m = self.path.split("/")[-1]
        with lock:
            c[m] += 1
        result = True
        if m == "getUpdates":
            n = c[m]
            if n == 1:
                result = []
            elif n == 2:
                time.sleep(25)
                result = []
            elif n == 3:
                time.sleep(25)
                result = []
            elif n == 4:
                launch.wait()
                result = [
                    {
                        "update_id": i,
                        "chat_join_request": {"chat": {"id": -77}, "from": {"id": i}, "user_chat_id": i},
                    }
                    for i in range(1, 101)
                ]
            else:
                time.sleep(25)
                result = []
        if m == "approveChatJoinRequest":
            time.sleep(0.002)
        if m == "sendMessage":
            result = {"message_id": 13}
        body = json.dumps(dict(ok=True, result=result)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


launch = threading.Event()
run(http.server.ThreadingHTTPServer(("127.0.0.1", 20203), API).serve_forever)
run(serve, 20202, 20203, "api")
run(serve, 20201, 27081, "mongo")
post = requests.Session.post


def local(self, url, *args, **kw):
    self.trust_env = False
    return post(self, "http://127.0.0.1:20202/" + url.split("/")[-1], *args, **kw)


requests.Session.post = local
bot.MONGODB_URI = f"mongodb://127.0.0.1:20201/{name}?directConnection=true"
with pymongo.MongoClient("mongodb://127.0.0.1:27081/?directConnection=true") as cl:
    cl[name].settings.insert_one(
        {"_id": "join_message", "enabled": True, "text": "hello", "content_type": "text"}
    )
bot.BOT_TOKEN = "local"
bot.start_poller()
while not bot.poller_state["last_success"] and t() - begin < 12:
    time.sleep(0.005)


def stats(label, st, cpu, old):
    print(
        label,
        round(t() - st, 4),
        round(time.process_time() - cpu, 4),
        next(
            line.split()[1]
            for line in Path("/proc/self/status").read_text().splitlines()
            if line.startswith("VmHWM:")
        ),
        threading.active_count(),
        next(
            line.split()[1]
            for line in Path("/proc/self/status").read_text().splitlines()
            if line.startswith("VmRSS:")
        ),
        dict(c - old),
        flush=True,
    )


stats("startup", begin, 0, Counter())
time.sleep(0.25)
st = t()
cpu = time.process_time()
old = c.copy()
# release second poll with an empty response during idle
time.sleep(52)
stats("idle", st, cpu, old)
st = t()
cpu = time.process_time()
old = c.copy()
launch.set()
while c["sendMessage"] < 100 and t() - st < 20:
    time.sleep(0.005)
bot.drain()
stats("active", st, cpu, old)
bot.stop.set()

assert c["sendMessage"] == c["approveChatJoinRequest"] == 100
with pymongo.MongoClient("mongodb://127.0.0.1:27081/?directConnection=true") as client:
    client.drop_database(name)
