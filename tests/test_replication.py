"""Tests for Role 4 (replication).
Run from the repo root:   python -m unittest tests.test_replication -v
"""
import logging
import tempfile
import unittest
from types import SimpleNamespace

from mechanisms.replication import Replication
from middleware import node_pb2 as pb


def message(index, term, text):
    return pb.LogEntry(index=index, term=term, message_id=text, sender="alice", text=text)


class ReplicationTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()     # empty folder for each test
        self.addCleanup(folder.cleanup)
        self.node = SimpleNamespace(data_dir=folder.name, log=logging.getLogger("test"))
        self.node.peers = SimpleNamespace(call=lambda *args: None)   # no network
        self.replication = Replication(self.node)

    def save(self, entry):
        return self.replication.handle_replicate(pb.ReplicateRequest(entry=entry), "node2")

    def texts(self):
        # a new object reads the file again, like a restarted node
        restarted = Replication(self.node)
        restarted.set_commit(restarted.last_index)
        return [e.text for e in restarted.read()]

    def test_messages_survive_restart(self):
        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "two"))
        self.assertEqual(self.texts(), ["one", "two"])

    def test_wrong_message_is_replaced(self):
        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "wrong"))
        self.assertTrue(self.save(message(2, 2, "right")).ok)
        self.assertEqual(self.texts(), ["one", "right"])

    def test_old_leader_entries_are_repaired(self):
        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "old"))          # never reached a majority
        leader = [message(1, 1, "one"), message(2, 2, "new"), message(3, 2, "next")]
        self.node.peers = SimpleNamespace(call=lambda peer, method, req:
            pb.SyncReply(entries=leader[req.from_index - 1:]))
        self.assertTrue(self.save(leader[2]).ok)
        self.assertEqual(self.texts(), ["one", "new", "next"])

    def test_commit_stops_at_last_message(self):
        self.save(message(1, 1, "one"))
        self.replication.set_commit(10)
        self.assertEqual(self.replication.commit_index, 1)


if __name__ == "__main__":
    unittest.main()