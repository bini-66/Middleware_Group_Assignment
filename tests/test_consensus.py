import logging
import tempfile
import unittest

from types import SimpleNamespace

from mechanisms.consensus import Consensus
from middleware import node_pb2 as pb
from mechanisms.replication import Replication


class VoteTest(unittest.TestCase):

    def setUp(self):

        self.temp_dir = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.log_info = (0, 0)

        self.node = SimpleNamespace(
            id="node1",
            peer_ids=["node2", "node3"],
            data_dir=self.temp_dir.name,
            log=logging.getLogger("test_consensus")
        )

        self.node.replication = Replication(self.node)

        real_info = self.node.replication.last_log_info

        self.node.replication.last_log_info = lambda: (
            real_info()
            if self.node.replication.last_index
            else self.log_info
        )

        self.consensus = Consensus(self.node)

    def vote(
        self,
        candidate,
        term,
        *,
        sender=None,
        index=0,
        log_term=0
    ):

        request = pb.VoteRequest(
            term=term,
            candidate_id=candidate,
            last_log_index=index,
            last_log_term=log_term
        )

        return self.consensus.handle_request_vote(
            request,
            candidate if sender is None else sender
        )
    
    def run_election(self, respond):
        self.node.peers = SimpleNamespace(
            call=respond
        )

        self.consensus._last_contact -= 10

        self.consensus._elect_if_due()

    def beat(self, term=1, sender="node2", **fields):

        req = pb.AppendRequest(
            term=term,
            leader_id="node2",
            **fields
        )

        return self.consensus.handle_append_entries(
            req,
            sender
        )

    # Test 1
    def test_starts_as_follower(self):

        self.assertEqual(
            self.consensus.role,
            "follower"
        )

        self.assertIsNone(self.consensus.leader_id)
        self.assertFalse(self.consensus.is_leader())
        self.assertEqual(self.consensus.term, 0)

    # Test 2
    def test_first_vote_is_granted(self):

        reply = self.vote("node2", 1)

        self.assertTrue(reply.vote_granted)

        self.assertEqual(
            self.consensus._voted_for,
            "node2"
        )

    # Test 3
    def test_same_candidate_can_retry(self):

        self.assertTrue(
            self.vote("node2", 1).vote_granted
        )

        self.assertTrue(
            self.vote("node2", 1).vote_granted
        )

    # Test 4
    def test_cannot_vote_twice_in_same_term(self):

        self.assertTrue(
            self.vote("node2", 1).vote_granted
        )

        self.assertFalse(
            self.vote("node3", 1).vote_granted
        )

    # Test 5
    def test_higher_term_allows_new_vote(self):

        self.assertTrue(
            self.vote("node2", 1).vote_granted
        )

        self.assertTrue(
            self.vote("node3", 2).vote_granted
        )

        self.assertEqual(self.consensus.term, 2)

    # Test 6
    def test_old_term_is_rejected(self):

        self.vote("node2", 3)

        reply = self.vote("node3", 2)

        self.assertFalse(reply.vote_granted)
        self.assertEqual(reply.term, 3)

    # Test 7
    def test_invalid_sender_is_rejected(self):

        reply = self.vote(
            "node2",
            5,
            sender="node3"
        )

        self.assertFalse(reply.vote_granted)
        self.assertEqual(self.consensus.term, 0)

    # Test 8
    def test_unknown_node_is_rejected(self):

        reply = self.vote("unknown", 3)

        self.assertFalse(reply.vote_granted)
        self.assertEqual(self.consensus.term, 0)

    # Test 9
    def test_outdated_log_is_rejected(self):

        self.log_info = (2, 5)

        reply = self.vote(
            "node2",
            3,
            index=4,
            log_term=2
        )

        self.assertFalse(reply.vote_granted)

    # Test 10
    def test_newer_log_is_accepted(self):

        self.log_info = (2, 5)

        reply = self.vote(
            "node2",
            4,
            index=2,
            log_term=3
        )

        self.assertTrue(reply.vote_granted)

    # Test 11
    def test_equal_log_is_accepted(self):

        self.log_info = (2, 5)

        reply = self.vote(
            "node2",
            3,
            index=5,
            log_term=2
        )

        self.assertTrue(reply.vote_granted)

    # Test 12
    def test_longer_but_older_log_is_rejected(self):

        self.log_info = (3, 5)

        reply = self.vote(
            "node2",
            4,
            index=10,
            log_term=2
        )

        self.assertFalse(reply.vote_granted)

    # Test 13
    def test_vote_survives_restart(self):

        self.vote("node2", 3)

        # Simulate a restart using the same storage
        self.consensus = Consensus(self.node)

        self.assertEqual(self.consensus.term, 3)

        self.assertEqual(
            self.consensus._voted_for,
            "node2"
        )

        self.assertFalse(
            self.vote("node3", 3).vote_granted
        )

    # Test 14
    def test_higher_term_causes_step_down(self):

        self.consensus._role = "leader"
        self.consensus.term = 2
        self.consensus.leader_id = "node1"

        self.vote("node2", 3)

        self.assertEqual(
            self.consensus.role,
            "follower"
        )

        self.assertEqual(self.consensus.term, 3)
        self.assertIsNone(self.consensus.leader_id)

    # Test 15
    def test_same_term_preserves_vote(self):

        self.vote("node2", 2)

        self.consensus._become_follower(2)

        self.assertEqual(
            self.consensus._voted_for,
            "node2"
        )

        self.assertFalse(
            self.vote("node3", 2).vote_granted
        )

    # Test 16
    def test_rejected_vote_still_updates_term(self):

        self.log_info = (3, 8)

        reply = self.vote(
            "node2",
            5,
            index=2,
            log_term=2
        )

        self.assertFalse(reply.vote_granted)
        self.assertEqual(self.consensus.term, 5)

        restarted = Consensus(self.node)

        self.assertEqual(restarted.term, 5)


    #Test 17
    def test_majority_wins(self):

        def respond(peer, method, req, timeout):
            self.assertEqual(method, "RequestVote")

            saved = Consensus(self.node)

            self.assertEqual(
                saved._voted_for,
                "node1"
            )

            self.assertEqual(saved.term, req.term)

            return pb.VoteReply(
                term=req.term,
                vote_granted=True
            )

        self.run_election(respond)

        self.assertTrue(
            self.consensus.is_leader()
        )

        self.assertEqual(
            self.consensus.leader_id,
            "node1"
        )

    #Test 18
    def test_no_majority_then_retry(self):

        self.run_election(
            lambda *a, **kw: None
        )

        self.assertEqual(
            self.consensus.role,
            "candidate"
        )

        self.assertEqual(
            self.consensus.term,
            1
        )

        self.run_election(
            lambda *a, **kw: None
        )

        self.assertEqual(
            self.consensus.term,
            2
        )

        self.assertFalse(
            self.consensus.is_leader()
        )

    #Test 19
    def test_higher_reply_steps_down(self):

        self.run_election(
            lambda *a, **kw: pb.VoteReply(
                term=5,
                vote_granted=False
            )
        )

        self.assertEqual(
            self.consensus.role,
            "follower"
        )

        self.assertEqual(
            Consensus(self.node).term,
            5
        )

    #test 20
    def test_old_reply_ignored(self):

        self.run_election(
            lambda *a, **kw: pb.VoteReply(
                term=0,
                vote_granted=True
            )
        )

        self.assertFalse(
            self.consensus.is_leader()
        )

    #Test 21
    def test_vote_arrives_after_step_down(self):

        def respond(peer, method, req, timeout):

            self.consensus._become_follower(
                req.term + 1
            )

            return pb.VoteReply(
                term=req.term,
                vote_granted=True
            )

        self.run_election(respond)

        self.assertEqual(
            self.consensus.role,
            "follower"
        )

# Test 22
    def test_heartbeat_resets_timer(self):

        c = self.consensus
        c._last_contact -= 10

        self.assertTrue(
            self.beat().success
        )

        c._elect_if_due()

        self.assertEqual(
            (c.role, c.leader_id),
            ("follower", "node2")
        )

    #Test 23
    def test_stale_or_invalid_contact(self):

        self.beat(3)

        before = self.consensus._last_contact

        # Outdated term
        self.assertFalse(
            self.beat(2).success
        )

        # Sender does not match leader_id
        self.assertFalse(
            self.beat(4, "node3").success
        )

        self.assertEqual(
            self.consensus.term,
            3
        )

        self.assertEqual(
            self.consensus._last_contact,
            before
        )

#Test 24
    def test_candidate_steps_down(self):

        #unsuccessful election
        self.run_election(
            lambda *a, **kw: None
        )

        #valid hearbeat
        self.assertTrue(
            self.beat(1).success
        )

        self.assertEqual(
            self.consensus.role,
            "follower"
        )

        self.assertEqual(
            self.consensus._voted_for,
            "node1"
        )

#Test 25
    def test_higher_heartbeat_reply(self):

        c = self.consensus

        c._role = "leader"
        c.leader_id = "node1"
        c.term = 1

        # Simulate a higher-term response
        self.node.peers = SimpleNamespace(
            call=lambda *a, **kw: pb.AppendReply(
                term=4
            )
        )

        c._send_heartbeats_if_due()

        self.assertEqual(
            c.role,
            "follower"
        )

        self.assertEqual(
            Consensus(self.node).term,
            4
        )

#Test 26
    def test_no_false_log_ack(self):

        reply = self.beat(
            entries=[
                pb.LogEntry(index=1)
            ]
        )

        self.assertFalse(reply.success)

# Test 27
    def test_commit_heartbeat(self):

        r = self.node.replication

        entry = pb.LogEntry(
            index=1,
            term=2,
            message_id="m1"
        )

        r.handle_replicate(
            pb.ReplicateRequest(entry=entry),
            "node2"
        )

        reply = self.beat(
            3,
            prev_log_index=1,
            prev_log_term=2,
            leader_commit=1
        )

        self.assertTrue(reply.success)

        self.assertEqual(
            (reply.match_index, r.commit_index),
            (1, 1)
        )

        self.assertEqual(
            r.heartbeat_info(),
            (1, 2, 1)
        )

#Test 28
    def test_bad_prefix(self):

        r = self.node.replication

        entry = pb.LogEntry(
            index=1,
            term=2,
            message_id="m1"
        )

        r.handle_replicate(
            pb.ReplicateRequest(entry=entry),
            "node2"
        )

        for index, term in [
            (1, 1),
            (2, 2),
            (0, 2),
            (-1, 0)
        ]:

            reply = self.beat(
                3,
                prev_log_index=index,
                prev_log_term=term,
                leader_commit=1
            )

            self.assertFalse(reply.success)

            self.assertEqual(
                r.commit_index,
                0
            )

# Test 29
    def test_commit_limit(self):

        r = self.node.replication

        for i in (1, 2):

            entry = pb.LogEntry(
                index=i,
                term=2,
                message_id=str(i)
            )

            r.handle_replicate(
                pb.ReplicateRequest(entry=entry),
                "node2"
            )

        for commit in (2, 0):

            self.beat(
                3,
                prev_log_index=1,
                prev_log_term=2,
                leader_commit=commit
            )

            self.assertEqual(
                r.commit_index,
                1
            )

#Test 30
    def test_leader_sends_commit(self):

        r = self.node.replication

        entry = pb.LogEntry(
            index=1,
            term=2,
            message_id="m1"
        )

        r.handle_replicate(
            pb.ReplicateRequest(entry=entry),
            "node2"
        )

        r.set_commit(1)

        sent = []

        self.node.peers = SimpleNamespace(
            call=lambda peer, method, req, timeout:
                sent.append(req)
        )

        c = self.consensus

        c.term = 3
        c._role = "leader"

        c._send_heartbeats_if_due()

        self.assertEqual(len(sent), 2)

        for req in sent:

            self.assertEqual(
                (
                    req.term,
                    req.prev_log_index,
                    req.prev_log_term,
                    req.leader_commit
                ),
                (3, 1, 2, 1)
            )

if __name__ == "__main__":
    unittest.main()