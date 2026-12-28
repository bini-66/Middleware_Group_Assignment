"""Replication measurements for the report.

    python -m tools.cluster down
    python -m tools.measure

Starts its own 3 nodes in a temporary folder, so data/ is not touched.
"""
import os
import subprocess
import sys
import tempfile
import threading
import time

TMP = tempfile.mkdtemp(prefix="measure_")
os.environ["LOG_DIR"] = TMP                      # set before importing the project

from client import client_config as cc           # noqa: E402
from client.chat_client import ChatClient        # noqa: E402
from tools import fault                          # noqa: E402

NODES = ("node1", "node2", "node3")
procs = {}


class QuietClient(ChatClient):
    def _log(self, **fields):                    # no line for every request
        pass


def start(node, folder):
    procs[node] = subprocess.Popen(
        [sys.executable, "-m", "nodes.node", node],
        env={**os.environ, "DATA_DIR": os.path.join(folder, node)},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(node):
    procs[node].kill()
    procs[node].wait()


def leader():
    for _ in range(100):
        for node in NODES:
            s = fault.status(node)
            if s and s.role == "leader":
                return node
        time.sleep(0.1)
    raise RuntimeError("no leader was elected")


def send(client, text, ok, refused, times):
    began = time.perf_counter()
    if client.send(text):
        ok.append(text)
        times.append((time.perf_counter() - began) * 1000)
    else:
        refused.append(text)


def normal(folder, ok, refused, times):
    client = QuietClient("alice")
    for i in range(50):
        send(client, f"m{i}", ok, refused, times)


def two_clients(folder, ok, refused, times):
    def run(name):
        client = QuietClient(name)
        for i in range(30):
            send(client, f"{name}{i}", ok, refused, times)
    threads = [threading.Thread(target=run, args=(n,)) for n in ("alice", "bob")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def leader_crash(folder, ok, refused, times):
    client = QuietClient("alice")
    for i in range(30):
        if i == 10:
            old = leader()
            stop(old)
        send(client, f"m{i}", ok, refused, times)
    start(old, folder)


def partition(folder, ok, refused, times):
    client = QuietClient("alice")
    for i in range(10):
        send(client, f"before{i}", ok, refused, times)
    old = leader()
    fault.main(["partition", old, ",".join(n for n in NODES if n != old)])
    cut_off = QuietClient("bob")
    cut_off.hint = old
    cc.MAX_ATTEMPTS = 1
    send(cut_off, "minority", ok, refused, times)    # only the old leader gets this
    cc.MAX_ATTEMPTS = 8
    time.sleep(4)                                    # other two elect a leader
    client.hint = next(n for n in NODES if n != old)
    for i in range(10):
        send(client, f"during{i}", ok, refused, times)
    fault.main(["heal"])
    time.sleep(3)


def run(title, scenario):
    folder = tempfile.mkdtemp(dir=TMP)
    ok, refused, times = [], [], []
    try:
        for node in NODES:
            start(node, folder)
        leader()
        time.sleep(1)
        scenario(folder, ok, refused, times)
        time.sleep(3)
        send(QuietClient("check"), "final", ok, refused, [])
        time.sleep(3)
        logs = [[e.text for e in QuietClient("reader").read(n) or []] for n in NODES]
    finally:
        for node in list(procs):
            stop(node)
    lost = [t for t in ok if any(t not in log for log in logs)]
    print(f"\n=== {title} ===")
    print(f"accepted (OK):            {len(ok)}")
    print(f"not accepted:             {len(refused)}")
    print(f"accepted but missing:     {len(lost)}")
    print(f"duplicates:               {sum(len(log) - len(set(log)) for log in logs)}")
    print(f"same order on all nodes:  {'yes' if logs[0] == logs[1] == logs[2] else 'NO'}")
    print(f"messages per node:        {[len(log) for log in logs]}")
    print(f"refused but shown later:  {sum(any(t in log for log in logs) for t in refused)}")
    if times:
        print(f"write time (ms):          average {sum(times) / len(times):.1f}, "
              f"slowest {max(times):.1f}")


if __name__ == "__main__":
    if any(fault.status(n) for n in NODES):
        sys.exit("Nodes are already running. Run: python -m tools.cluster down")
    run("Normal sending", normal)
    run("Two clients at once", two_clients)
    run("Leader stopped while sending", leader_crash)
    run("Network split, then fixed", partition)
