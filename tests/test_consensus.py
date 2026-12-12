import unittest
from types import SimpleNamespace

from mechanisms.consensus import Consensus
from middleware import node_pb2 as pb


class VoteTest(unittest.TestCase):
    def setUp(self):
        self.node = SimpleNamespace(
            peer_ids=["node2", "node3"],
            replication=SimpleNamespace(last_index=0),
        )
        self.consensus = Consensus(self.node)

    def vote(self, candidate, term, *, sender=None, index=0, log_term=0):
        request = pb.VoteRequest(
            term=term,
            candidate_id=candidate,
            last_log_index=index,
            last_log_term=log_term,
        )
        return self.consensus.handle_request_vote(
            request, candidate if sender is None else sender
        )

    def test_starts_as_follower_with_no_leader(self):
        self.assertEqual(self.consensus.role, "follower")
        self.assertIsNone(self.consensus.leader_id)
        self.assertFalse(self.consensus.is_leader())

    def test_same_candidate_can_retry_but_second_candidate_is_denied(self):
        self.assertTrue(self.vote("node2", 1).vote_granted)
        self.assertTrue(self.vote("node2", 1).vote_granted)
        self.assertFalse(self.vote("node3", 1).vote_granted)

    def test_new_term_allows_new_vote_and_old_term_is_rejected(self):
        self.assertTrue(self.vote("node2", 1).vote_granted)
        self.assertTrue(self.vote("node3", 2).vote_granted)
        reply = self.vote("node2", 1)
        self.assertFalse(reply.vote_granted)
        self.assertEqual(reply.term, 2)

    def test_invalid_sender_cannot_advance_term(self):
        self.assertFalse(self.vote("node2", 5, sender="node3").vote_granted)
        self.assertFalse(self.vote("unknown", 5).vote_granted)
        self.assertEqual(self.consensus.term, 0)

    def test_nonempty_logs_are_outside_day_one_scope(self):
        self.assertFalse(self.vote("node2", 1, index=1, log_term=1).vote_granted)
        self.node.replication.last_index = 1
        self.assertFalse(self.vote("node2", 1).vote_granted)


if __name__ == "__main__":
    unittest.main()