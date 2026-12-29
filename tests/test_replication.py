"""Tests for Role 4 (replication).
Run from the repo root:   python -m unittest tests.test_replication -v
"""
import logging
import tempfile
import threading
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

    def test_retry_is_saved_only_once(self):
        ok = pb.ReplicateReply(ok=True)                    # pretend node2 saves it
        self.node.peers = SimpleNamespace(call=lambda *args: ok)
        self.node.id = "node1"
        self.node.peer_ids = ["node2"]
        self.node.detector = SimpleNamespace(is_alive=lambda peer: True, on_up=lambda cb: None)
        self.node.consensus = SimpleNamespace(is_leader=lambda: True, term=1)
        self.node.clock = SimpleNamespace(tick=lambda: 1)
        self.node.now = lambda: 0.0
        request = pb.ChatRequest(message_id="abc", sender="alice", text="hi")
        first = self.replication.client_write(request)
        second = self.replication.client_write(request)    # same message ID again
        self.assertTrue(first.ok and second.ok)
        self.assertEqual(first.index, second.index)
        self.assertEqual(self.texts(), ["hi"])

    def test_committed_message_is_not_replaced(self):
        self.save(message(1, 1, "one"))
        self.replication.set_commit(1)
        self.assertFalse(self.save(message(1, 2, "other")).ok)
        self.assertEqual(self.texts(), ["one"])

    def test_sync_cannot_replace_committed_message(self):
        self.save(message(1, 1, "one"))
        self.replication.set_commit(1)
        bad = pb.SyncReply(entries=[message(1, 2, "other")])   # wrong on purpose
        self.node.peers = SimpleNamespace(call=lambda *args: bad)
        self.save(message(3, 2, "later"))                      # gap, so it syncs
        self.assertEqual(self.texts(), ["one"])

    def leader_with_followers(self, saved):
        reply = pb.ReplicateReply(ok=saved)          # do the followers save it?
        self.node.peers = SimpleNamespace(call=lambda *args: reply)
        self.node.id = "node1"
        self.node.peer_ids = ["node2", "node3"]
        self.node.detector = SimpleNamespace(is_alive=lambda p: True, on_up=lambda cb: None)
        self.node.consensus = SimpleNamespace(is_leader=lambda: True, term=1)
        self.node.clock = SimpleNamespace(tick=lambda: 1)
        self.node.now = lambda: 0.0

    def test_no_majority_is_not_committed(self):
        self.leader_with_followers(saved=False)
        request = pb.ChatRequest(message_id="abc", sender="alice", text="hi")
        self.assertEqual(self.replication.client_write(request).error, "NO_QUORUM")
        self.assertEqual(self.replication.commit_index, 0)

    def test_retry_after_restart_is_saved_once(self):
        self.leader_with_followers(saved=True)
        request = pb.ChatRequest(message_id="abc", sender="alice", text="hi")
        self.replication.client_write(request)
        restarted = Replication(self.node)
        restarted.client_write(request)              # same message ID again
        self.assertEqual(restarted.last_index, 1)

    def test_old_term_retry_is_not_reported_ok(self):
        self.save(message(1, 1, "abc"))                    # saved, never committed
        self.leader_with_followers(saved=True)
        self.node.consensus.term = 2                       # now in a newer term
        request = pb.ChatRequest(message_id="abc", sender="alice", text="abc")
        self.assertFalse(self.replication.client_write(request).ok)

    def test_half_written_line_is_dropped(self):
        self.save(message(1, 1, "one"))
        with open(self.node.data_dir + "/log.jsonl", "a") as f:
            f.write('{"index": "2", "te')                  # crash while writing
        self.assertEqual(self.texts(), ["one"])
        self.save(message(2, 1, "two"))
        self.assertEqual(self.texts(), ["one", "two"])
    def test_new_leader_commits_old_entries(self):
        self.save(message(1, 1, "one"))                    # saved, not yet committed
        self.leader_with_followers(saved=True)
        self.node.consensus.term = 2
        self.replication._commit_old_entries(2)
        self.assertEqual(self.replication.commit_index, 2)
        self.assertEqual([e.text for e in self.replication.read()], ["one"])  # no-op hidden

    def test_old_leader_is_rejected(self):
        self.node.consensus = SimpleNamespace(term=3)
        request = pb.ReplicateRequest(entry=message(1, 1, "old"), leader_term=1)
        self.assertFalse(self.replication.handle_replicate(request, "node2").ok)
        self.assertEqual(self.replication.last_index, 0)

    def test_replaced_message_is_not_reported_ok(self):
        self.leader_with_followers(saved=True)
        def new_leader_takes_over(entry):          # happens during replication
            self.node.consensus.term = 2
            self.replication._remove_from(entry.index)
            self.save(message(1, 2, "other"))
            self.replication.set_commit(1)
            return 2
        self.replication._push = new_leader_takes_over
        request = pb.ChatRequest(message_id="abc", sender="alice", text="hi")
        self.assertFalse(self.replication.client_write(request).ok)
    def test_commit_index_survives_restart(self):
        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "two"))
        self.replication.set_commit(1)                     # only the first one
        restarted = Replication(self.node)                 # no manual commit here
        self.assertEqual([e.text for e in restarted.read()], ["one"])


        
    def test_shorter_follower_rejects_when_it_cannot_sync(self):
        self.node.consensus = SimpleNamespace(term=1)
        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "two"))
        request = pb.ReplicateRequest(entry=message(4, 1, "four"), leader_term=1,
                                      prev_log_index=3, prev_log_term=1)
        self.assertFalse(self.replication.handle_replicate(request, "node2").ok)
        self.assertEqual(self.replication.last_index, 2)      # nothing added

    def test_shorter_follower_catches_up_before_appending(self):
        self.node.consensus = SimpleNamespace(term=1)

        self.save(message(1, 1, "one"))
        self.save(message(2, 1, "two"))

        leader_log = [
            message(1, 1, "one"),
            message(2, 1, "two"),
            message(3, 1, "three")
        ]

        self.node.peers = SimpleNamespace(
            call=lambda peer, method, req:
                pb.SyncReply(
                    entries=leader_log[req.from_index - 1:]
                ) if method == "SyncLog" else None
        )

        request = pb.ReplicateRequest(
            entry=message(4, 1, "four"),
            leader_term=1,
            prev_log_index=3,
            prev_log_term=1
        )

        reply = self.replication.handle_replicate(request, "node2")

        self.assertTrue(reply.ok)
        self.assertEqual(self.replication.last_index, 4)

        self.replication.set_commit(4)
        self.assertEqual(
            [e.text for e in self.replication.read()],
            ["one", "two", "three", "four"]
        )
        
    def test_later_write_finishing_first_is_safe(self):
        self.leader_with_followers(saved=True)
        self.node.peer_ids = ["node2"]
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        follower = Replication(SimpleNamespace(
            data_dir=folder.name, log=self.node.log, consensus=self.node.consensus,
            peers=SimpleNamespace(call=lambda peer, method, req:
                                  self.replication.handle_sync(req, "node2"))))
        a_sent, release_a = threading.Event(), threading.Event()
        

        def network(peer, method, req):
            if req.entry.text == "A":              # delay the first message
                a_sent.set()
                release_a.wait(5)
            return follower.handle_replicate(req, "node1")
        self.node.peers = SimpleNamespace(call=network)

        def write(text):
            return self.replication.client_write(
                pb.ChatRequest(message_id=text, sender="alice", text=text))
        replies = []
        first = threading.Thread(target=lambda: replies.append(write("A")))
        first.start()
        self.assertTrue(a_sent.wait(5))
        self.assertTrue(write("B").ok)             # B finishes before A
        self.assertEqual(self.replication.commit_index, 2)
        self.assertEqual([e.text for e in follower.read(1)], [])   # not told yet
        self.assertEqual(follower.last_index, 2)   # follower really has A and B
        release_a.set()
        first.join()
        self.assertTrue(replies[0].ok)             # A's own reply
        self.assertEqual(self.replication.commit_index, 2)
        self.assertEqual([e.text for e in self.replication.read()], ["A", "B"])
        follower.set_commit(2)
        self.assertEqual([e.text for e in follower.read()], ["A", "B"])

    def test_commit_stops_at_last_message(self):
        self.save(message(1, 1, "one"))
        self.replication.set_commit(10)
        self.assertEqual(self.replication.commit_index, 1)




if __name__ == "__main__":
    unittest.main()