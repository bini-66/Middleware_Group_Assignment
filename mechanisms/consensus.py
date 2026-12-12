"""ROLE 2 - Consensus / leader election.

PLACEHOLDER: leader is statically 'node1' so the rest of the system can be
built and tested. THIS IS NOT SAFE under failures - replace it with real
(Raft-style) election and log agreement.

Interface other roles rely on (keep these names):
    consensus.is_leader()   -> bool
    consensus.leader_id     -> str | None     (None while no leader is known)
    consensus.term          -> int
    consensus.role          -> "leader" | "follower" | "candidate"
    consensus.start() / .stop()
    consensus.handle_request_vote(req, sender)    -> VoteReply
    consensus.handle_append_entries(req, sender)  -> AppendReply
Use node.detector.is_alive(peer) / on_down callbacks for failure info, and
node.peers.call(peer, "RequestVote", ...) to talk to other nodes.
Replication asks you "am I leader?" before accepting client writes.
"""
import threading

from middleware import config
from middleware import node_pb2 as pb


class Consensus:
    def __init__(self, node):
        self.node = node
        self.term = 0
        self.leader_id = None
        self._voted_for = None
        self._lock = threading.Lock()

    def start(self):
        self.node.log.info("consensus ready to recieve votes")

    def stop(self):
        pass

    def is_leader(self):
        return self.role == "leader"

    @property
    def role(self):
        return "follower"

    def handle_request_vote(self, req, sender):
        with self._lock:
            if sender not in self.node.peer_ids or sender != req.candidate_id:
                return pb.VoteReply(term=self.term, vote_granted=False)
            if req.term <= 0 or req.term < self.term:
                return pb.VoteReply(term=self.term, vote_granted=False)

            if req.term > self.term:
                self.term = req.term
                self.leader_id = None
                self._voted_for = None

            empty_logs = (
                self.node.replication.last_index == 0
                and req.last_log_index == 0
                and req.last_log_term == 0
            )
            grant = empty_logs and self._voted_for in (None, sender)
            if grant:
                self._voted_for = sender
            return pb.VoteReply(term=self.term, vote_granted=grant)

    def handle_append_entries(self, req, sender):
        with self._lock:
            return pb.AppendReply(term=self.term, success=False, match_index=0)
