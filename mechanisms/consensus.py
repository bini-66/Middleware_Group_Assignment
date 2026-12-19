import threading
import json
import os
import time
from pathlib import Path

from middleware import node_pb2 as pb


class Consensus:

    def __init__(self, node):
        self.node = node

        self.term = 0
        self._role = "follower"
        self.leader_id = None
        self._voted_for = None

        self._lock = threading.RLock()

        self._last_contact = time.monotonic()

        self._state_file = Path(node.data_dir) / "consensus.json"
        self._storage_failed = False

        self._load_state()


    def start(self):
        self.node.log.info(
            "Consensus started | role=%s term=%d voted_for=%s",
            self.role,
            self.term,
            self._voted_for
        )

    def stop(self):
        pass

    @property
    def role(self):
        with self._lock:
            return self._role

    def is_leader(self):
        with self._lock:
            return (
                self._role == "leader"
                and not self._storage_failed
            )

    def handle_request_vote(self, req, sender):
        with self._lock:

            #reject requests if vote is failed
            if self._storage_failed:
                return pb.VoteReply(
                    term=self.term,
                    vote_granted=False
                )

            #validating the sender
            if (
                sender not in self.node.peer_ids
                or sender != req.candidate_id
            ):
                return pb.VoteReply(
                    term=self.term,
                    vote_granted=False
                )

            #reject invalid or outdated terms
            if req.term <= 0 or req.term < self.term:
                return pb.VoteReply(
                    term=self.term,
                    vote_granted=False
                )

            #update to a newer term
            if req.term > self.term:
                self._become_follower(req.term)

            #Check if we can vote
            can_vote = self._voted_for in (
                None,
                sender
            )

            #Check candidate's log
            log_up_to_date = self._is_log_up_to_date(req)

            #Decides wheter to grant the votes
            grant = can_vote and log_up_to_date

            if grant:
                self._voted_for = sender

                self._save_state() #save before replying

                self._last_contact = time.monotonic()

                self.node.log.info(
                    "Vote granted | candidate=%s term=%d",
                    sender,
                    self.term
                )

            else:
                self.node.log.info(
                    "Vote rejected | candidate=%s term=%d",
                    sender,
                    self.term
                )

            #return the gRPC response
            return pb.VoteReply(
                term=self.term,
                vote_granted=grant
            )



    def _load_state(self):
        if not self._state_file.exists():
            return

        with self._state_file.open(
            "r", encoding="utf-8"
        ) as file:
            state = json.load(file)

        term = state["current_term"]
        voted_for = state["voted_for"]

        if type(term) is not int or term < 0:
            raise ValueError("Invalid saved consensus term")

        if voted_for is not None and not isinstance(
            voted_for, str
        ):
            raise ValueError("Invalid saved vote")

        self.term = term
        self._voted_for = voted_for

    def _save_state(self):
        state = {
            "current_term": self.term,
            "voted_for": self._voted_for
        }

        temp_file = self._state_file.with_suffix(".tmp")

        try:
            with temp_file.open(
                "w", encoding="utf-8"
            ) as file:
                json.dump(state, file, indent=4)

                file.flush()
                os.fsync(file.fileno())

            os.replace(temp_file, self._state_file)

        except OSError:
            self._storage_failed = True
            self._role = "follower"
            self.leader_id = None
            raise

    def _become_follower(self, term, leader_id=None):
        with self._lock:

            if term < self.term:
                return False

            if term > self.term:
                self.term = term
                self._voted_for = None
                self._save_state()

            self._role = "follower"
            self.leader_id = leader_id

            self.node.log.info(
                "Became follower | term=%d leader=%s",
                self.term,
                self.leader_id
            )

            return True
         
    def _is_log_up_to_date(self, req):
        local_term, local_index = (
            self.node.replication.last_log_info()
        )

        candidate_term = req.last_log_term
        candidate_index = req.last_log_index

        candidate_log = (candidate_term, candidate_index)
        local_log = (local_term, local_index)

        return candidate_log >= local_log
    
    def handle_append_entries(self, req, sender):
        with self._lock:
            return pb.AppendReply(
                term=self.term,
                success=False,
                match_index=0
            )