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

def wait_for(check, label):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.05)
    raise RuntimeError(
        f"Timed out waiting for {label}"
    )

def agreement(nodes):

    states = [
        fault.status(n)
        for n in nodes
    ]

    if None in states:
        return None

    leaders = [
        s for s in states
        if s.role == "leader"
    ]

    if len(leaders) != 1:
        return None

    key = (
        leaders[0].node_id,
        leaders[0].term
    )

    if all(
        (s.leader_id, s.term) == key
        for s in states
    ):
        return key

def measure_consensus():

    folder = tempfile.mkdtemp(dir=TMP) #tmp storage for this experiment

    client = QuietClient("consensus")

    times = []

    expected = []

    def write_and_check(nodes, target, text):

        client.hint = target

        reply = client.send(text)

        if not reply or reply.index != len(expected) + 1:
            raise RuntimeError(
                f"Write failed or wrong index: {text}"
            )

        log = client.read(target)

        if (
            not log
            or log[:-1] != expected
            or log[-1].text != text
        ):
            raise RuntimeError(
                f"Unexpected committed log: {text}"
            )

        expected.append(log[-1])

        wait_for(
            lambda: all(
                client.read(n) == expected
                for n in nodes
            ),
            "matching committed logs"
        )

    try:

        began = time.perf_counter()

        for n in NODES:
            start(n, folder)

        first = wait_for(
            lambda: agreement(NODES),
            "initial leader"
        )

        print(
            f"Startup to agreement: "
            f"{time.perf_counter() - began:.3f} s"
        )

        fault.apply(
            "node2",
            clock_offset=5
        )

        for _ in range(20):

            time.sleep(0.2)

            if agreement(NODES) != first:
                raise RuntimeError(
                    "Lost agreement during clock skew"
                )

        fault.apply(
            "node2",
            clock_offset=0
        )

        print("Clock skew passed")

        for trial in range(1, 6):

            old, term = wait_for(
                lambda: agreement(NODES),
                "leader"
            )

            live = [
                n for n in NODES
                if n != old
            ]

            write_and_check(
                NODES,
                old,
                f"before-{trial}"
            )

            stop(old)

            began = time.perf_counter()

            new, next_term = wait_for(
                lambda: agreement(live),
                "replacement"
            )

            elapsed = time.perf_counter() - began

            if (
                next_term <= term
                or client.read(new) != expected
            ):
                raise RuntimeError(
                    "Invalid term or changed committed history"
                )

            times.append(elapsed)

            write_and_check(
                live,
                new,
                f"after-{trial}"
            )

            wait_for(
                lambda: all(
                    (s := fault.status(n)) is not None
                    and old not in s.alive_peers
                    for n in live
                ),
                "failure detection"
            )

            start(old, folder)

            wait_for(
                lambda: agreement(NODES) == (new, next_term),
                "rejoin"
            )

            wait_for(
                lambda: all(
                    client.read(n) == expected
                    for n in NODES
                ),
                "catch-up"
            )

            print(
                f"{trial}: {old}/{term} -> "
                f"{new}/{next_term}, "
                f"{elapsed:.3f} s, "
                f"{len(expected)} entries agree"
            )

        print(
            f"Mean {sum(times)/len(times):.3f} s, "
            f"min {min(times):.3f} s, "
            f"max {max(times):.3f} s"
        )

    finally:

        client._logfile.close()

        for n in list(procs):
            stop(n)


if __name__ == "__main__":

    if any(fault.status(n) for n in NODES):
        sys.exit(
            "Nodes are already running. "
            "Run: python -m tools.cluster down"
        )

    # Consensus evaluation
    if sys.argv[1:] == ["consensus"]:

        measure_consensus()

        sys.exit(0)

    # Replication evaluation
    run("Normal sending", normal)

    run("Two clients at once", two_clients)

    run(
        "Leader stopped while sending",
        leader_crash
    )

    run(
        "Network split, then fixed",
        partition
    )
