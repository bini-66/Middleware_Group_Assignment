"""Smoke test for the foundation: boots a real 3-node cluster as processes.
Run from repo root:   python -m unittest tests.test_foundation -v
"""
import os
import subprocess
import sys
import tempfile
import time
import unittest

os.environ["CLUSTER_SIZE"] = "3"
os.environ["LOG_DIR"] = tempfile.mkdtemp(prefix="cluster_test_")

from client.chat_client import ChatClient          # noqa: E402  (after env setup)
from tools import fault                            # noqa: E402


class FoundationTest(unittest.TestCase):
    procs = {}

    @classmethod
    def start_node(cls, node):
        data = os.path.join(os.environ["LOG_DIR"], "data_" + node)
        cls.procs[node] = subprocess.Popen(
            [sys.executable, "-m", "nodes.node", node],
            env={**os.environ, "DATA_DIR": data},
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    @classmethod
    def setUpClass(cls):
        for n in ("node1", "node2", "node3"):
            cls.start_node(n)
        time.sleep(1.5)

    @classmethod
    def tearDownClass(cls):
        for p in cls.procs.values():
            p.kill()
            p.wait()

    def log_len(self, node):
        s = fault.status(node)
        return None if s is None else s.log_length

    def wait_until(self, check, timeout=10):
        end = time.time() + timeout
        while time.time() < end:
            if check():
                return
            time.sleep(0.1)
        self.fail("timed out while waiting")

    def current_leader(self):
        for n in self.procs:
            s = fault.status(n)
            if s and s.role == "leader":
                return n
        self.fail("no leader")

    def leader_sees(self, node):
        for n in self.procs:
            s = fault.status(n)
            if s and s.role == "leader":
                return node in s.alive_peers
        return False

    def test_end_to_end(self):
        alice = ChatClient("alice")
        self.addCleanup(alice._logfile.close)

        # 1. a client that starts at a follower is redirected to the leader
        alice.hint = "node3"
        self.assertTrue(alice.send("hello").ok)
        for i in range(2):
            self.assertTrue(alice.send(f"msg {i}").ok)
        time.sleep(0.3)
        self.assertEqual([self.log_len(n) for n in ("node1", "node2", "node3")], [3, 3, 3])

        # Lamport timestamps strictly increase along the log
        entries = alice.read("node2")
        stamps = [e.lamport for e in entries]
        self.assertEqual(stamps, sorted(set(stamps)))

        # 2. crash a follower: writes still succeed (2 of 3 = majority)
        self.procs["node3"].kill(); self.procs["node3"].wait()
        time.sleep(2.8)                                  # let the detector notice
        self.assertIn("node3", [n for n in ("node3",) if fault.status(n) is None])
        self.assertTrue(alice.send("while node3 down").ok)
        self.assertTrue(alice.send("still fine").ok)

        # 3. restart it: empty log, then catches up on the next write (gap -> SyncLog)
        self.start_node("node3")
        self.wait_until(lambda: self.leader_sees("node3"))
        self.assertTrue(alice.send("after restart").ok)
        self.wait_until(lambda: self.log_len("node3") == 6)

        # 4. partition the CURRENT leader from both followers: no quorum -> write fails
        import client.client_config as cc
        self.addCleanup(setattr, cc, "MAX_ATTEMPTS", cc.MAX_ATTEMPTS)
        old = self.current_leader()
        others = [n for n in self.procs if n != old]
        fault.main(["partition", old, ",".join(others)])
        time.sleep(2.8)
        stuck = ChatClient("bob"); stuck.hint = old
        self.addCleanup(stuck._logfile.close)
        cc.MAX_ATTEMPTS = 1                  # only ever ask the cut-off leader
        self.assertIsNone(stuck.send("should not commit"))
        self.assertNotIn("should not commit", [e.text for e in stuck.read(old)])

        # 5. heal: writes work again
        fault.main(["heal"])
        time.sleep(1.5)
        cc.MAX_ATTEMPTS = 8
        self.assertTrue(alice.send("after heal").ok)


if __name__ == "__main__":
    unittest.main()