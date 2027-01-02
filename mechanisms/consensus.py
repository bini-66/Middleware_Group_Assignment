import threading
import json
import os
import time
import random
from pathlib import Path

from middleware import config
from middleware import node_pb2 as pb


class Consensus:

    def __init__(self, node):
        self.node = node

        self.term = 0
        self._role = "follower"
        self.leader_id = None
        self._voted_for = None

        self._lock = threading.RLock()

        self._reset_timer()

        self._state_file = (Path(node.data_dir) / "consensus.json")
        self._storage_failed = False

        self._stop = threading.Event()
        self._worker = None
        self._next_heartbeat = 0.0

        self._load_state()

    def _reset_timer(self):
        self._last_contact = time.monotonic()
        self._timeout = random.uniform(1.0, 2.0)    

    def start(self):
        with self._lock:

            if self._worker is not None:
                return

            self._reset_timer()

            self._worker = threading.Thread(
                target=self._election_loop,
                name=f"election-{self.node.id}",
                daemon=True
            )

            self._worker.start()

    def stop(self):
        self._stop.set()

        if self._worker is not None:
            self._worker.join()

    def _election_loop(self):
        while not self._stop.wait(0.05):

            try:
                self._elect_if_due()

                self._send_heartbeats_if_due()

            except OSError:
                self.node.log.exception(
                    "Consensus storage failure"
                )
                return

    def _elect_if_due(self):
        with self._lock:

            # shutdown and storage status
            if self._stop.is_set() or self._storage_failed:
                return

            #leaders cannot start elections
            if self._role == "leader":
                return

            #check election timeoout
            if time.monotonic() - self._last_contact < self._timeout:
                return

            #follower -> candidate
            self.term += 1
            self._role = "candidate"
            self.leader_id = None

            #Self vote
            self._voted_for = self.node.id

            self._save_state()

            #new rand. timer
            self._reset_timer()

            #Get latest log  info
            last_term, last_index = (
                self.node.replication.last_log_info()
            )

            #Create gRPC vote request
            request = pb.VoteRequest(
                term=self.term,
                candidate_id=self.node.id,
                last_log_term=last_term,
                last_log_index=last_index
            )

            votes = {self.node.id} #count the self vote

            self.node.log.info(
                "Candidate in term %d",
                self.term
            )

            if self._check_majority(votes):
                return

        #request votes from others
        for peer in self.node.peer_ids:

            with self._lock:
                if not self._still_running(request.term):
                    return

            reply = self.node.peers.call(
                peer,
                "RequestVote",
                request,
                timeout=0.2
            )

            #Ignore unreachable nodes
            if reply is None:
                continue

            with self._lock:

                if self._storage_failed or self._stop.is_set():
                    return

                #give change to a higer term
                if reply.term > self.term:
                    self._become_follower(reply.term)
                    return

                #ignore outdated election responses
                if not self._still_running(request.term):
                    return

                #Valid vote count
                if (
                    reply.term == request.term
                    and reply.vote_granted
                ):
                    votes.add(peer)

                    if self._check_majority(votes):
                        return

    def _still_running(self, term):
        return (
            not self._stop.is_set()
            and not self._storage_failed
            and self._role == "candidate"
            and self.term == term
        )

    def _check_majority(self, votes):

        if len(votes) < config.MAJORITY:
            return False

        self._role = "leader"

        #send first heartbeat
        self._next_heartbeat = 0.0

        self.leader_id = self.node.id

        self.node.log.info(
            "Elected leader %s in term %d with %d votes",
            self.node.id,
            self.term,
            len(votes)
        )
        # commit entries left over from earlier terms
        on_leader = getattr(self.node.replication, "on_leader", None)
        if on_leader:
            on_leader(self.term)
        return True
       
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

                self._reset_timer()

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

    def _send_heartbeats_if_due(self):

        with self._lock:

            # Only a healthy leader sends heartbeats
            if self._role != "leader" or self._storage_failed:
                return

            # Check whether the next heartbeat is due
            now = time.monotonic()

            if now < self._next_heartbeat:
                return

            # Schedule the next heartbeat
            self._next_heartbeat = now + 0.2

            # Get log and commit information
            index, term, committed = (
                self.node.replication.heartbeat_info()
            )

            # Create heartbeat with log metadata
            request = pb.AppendRequest(
                term=self.term,
                leader_id=self.node.id,
                prev_log_index=index,
                prev_log_term=term,
                leader_commit=committed
            )

        # Send heartbeats to every peer
        for peer in self.node.peer_ids:

            with self._lock:

                # Confirm that we are still the leader
                if (
                    self._stop.is_set()
                    or not self.is_leader()
                    or self.term != request.term
                ):
                    return

            # Send the gRPC request outside the lock
            reply = self.node.peers.call(
                peer,
                "AppendEntries",
                request,
                timeout=0.15
            )

            # Ignore unreachable peers
            if reply is None:
                continue

            with self._lock:

                # Step down if a newer term is discovered
                if reply.term > self.term:
                    self._become_follower(reply.term)
                    return

                # Ignore replies from an outdated leadership round
                if (
                    self._stop.is_set()
                    or not self.is_leader()
                    or self.term != request.term
                ):
                    return

            # Request background recovery outside the consensus lock
            if reply.term == request.term and not reply.success:
                self.node.replication.request_repair(
                    peer,
                    request.term
                )
                
    def handle_append_entries(self, req, sender):

        with self._lock:

            #Reject invalid or outdated requests
            if (
                self._storage_failed
                or self._stop.is_set()
                or sender not in self.node.peer_ids
                or sender != req.leader_id
                or req.term <= 0
                or req.term < self.term
            ):
                return pb.AppendReply(
                    term=self.term,
                    success=False
                )

            #Reject conflicting leaders
            if (
                req.term == self.term
                and self.leader_id not in (None, sender)
            ):
                return pb.AppendReply(
                    term=self.term,
                    success=False
                )

            # current leader recognition
            if (
                req.term > self.term
                or self._role != "follower"
                or self.leader_id != sender
            ):
                self._become_follower(
                    req.term,
                    sender
                )

            self._reset_timer()

            if req.entries:
                return pb.AppendReply(
                    term=self.term,
                    success=False
                )

            matched = (
                self.node.replication.confirm_prefix(
                    req.prev_log_index,
                    req.prev_log_term,
                    req.leader_commit
                )
            )

            return pb.AppendReply(
                term=self.term,
                success=matched,
                match_index=(
                    req.prev_log_index if matched else 0
                )
            )