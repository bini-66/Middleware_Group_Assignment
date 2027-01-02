import threading
import os
import time
from google.protobuf import json_format
from concurrent.futures import ThreadPoolExecutor

from middleware import config
from middleware import node_pb2 as pb


class Replication:
    def __init__(self, node):
        self.node = node
        self._lock = threading.RLock()
        self._log = []            #entry i has index i+1
        self._seen = {} 
        self.commit_index = 0          
        self._pool = ThreadPoolExecutor(max_workers=16)
        self._repairing = set()

        path = os.path.join(node.data_dir, "log.jsonl")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                lines = f.readlines()
            for number, line in enumerate(lines, 1):
                try:
                    entry = json_format.Parse(line, pb.LogEntry())
                except json_format.ParseError:
                    if number < len(lines):
                        raise                      # damage in the middle: stop
                    with open(path, "w", encoding="utf-8") as f:
                        f.writelines(lines[:-1])   # drop the half-written last line
                    break
                self._log.append(entry)
                self._seen[entry.message_id] = entry.index

        self._commit_path = os.path.join(node.data_dir, "commit.txt")
        if os.path.exists(self._commit_path):
            with open(self._commit_path, encoding="utf-8") as f:
                self.commit_index = min(int(f.read()), len(self._log))

        detector = getattr(node, "detector", None)   # unit tests have none
        if detector:
            detector.on_up(self._sync_peer)

    @property
    def last_index(self):
        return len(self._log)

    def last_log_info(self):
        with self._lock:
            if not self._log:
                return (0, 0)
            last = self._log[-1]
            return (last.term, last.index)

    def heartbeat_info(self):
        with self._lock:

            term, index = self.last_log_info()

            return index, term, self.commit_index

    def confirm_prefix(
        self,
        index,
        term,
        leader_commit
    ):
        with self._lock:

            # reject invalid, missing poritons
            if (
                index < 0
                or index > len(self._log)
                or leader_commit < 0
            ):
                return False

            if index == 0: #0-empty prefix
                local_term = 0

            else:
                local_term = self._log[index - 1].term

            if local_term != term:
                return False

            self.set_commit(
                min(leader_commit, index)
            )

            return True

    # ------------------------------------------------------------ client write
    def client_write(self, req):
        n = self.node
        if not n.consensus.is_leader():
            return pb.ChatReply(ok=False, error="NOT_LEADER",
                                leader_id=n.consensus.leader_id or "")
        with self._lock:
            idx = self._seen.get(req.message_id)
            if idx is None:
                entry = pb.LogEntry(
                    index=len(self._log) + 1, term=n.consensus.term,
                    message_id=req.message_id, sender=req.sender, text=req.text,
                    lamport=n.clock.tick(), wall_time=n.now())
                self._append(entry)
            else:
                entry = self._log[idx - 1]
        acks = 1 + self._push(entry)
        if acks < config.MAJORITY:
            n.log.warning("write #%d lacks quorum (%d/%d)", entry.index, acks, config.MAJORITY)
            return pb.ChatReply(ok=False, error="NO_QUORUM", leader_id=n.id, index=entry.index)
        with self._lock:
            if entry.term == n.consensus.term:
                self.set_commit(entry.index)
            if (self.commit_index < entry.index       # not committed, or replaced
                    or self._log[entry.index - 1].message_id != entry.message_id):
                return pb.ChatReply(ok=False, error="NO_QUORUM", leader_id=n.id,
                                    index=entry.index)
        n.log.info("write #%d '%s: %s' acks=%d lamport=%d",
                   entry.index, entry.sender, entry.text, acks, entry.lamport)
        return pb.ChatReply(ok=True, leader_id=n.id, index=entry.index, lamport=entry.lamport)

    def _request(self, entry):
        with self._lock:
            prev = entry.index - 1
            return pb.ReplicateRequest(
                entry=entry, leader_term=self.node.consensus.term,
                prev_log_index=prev,
                prev_log_term=self._log[prev - 1].term if prev else 0)

    def _push(self, entry):
        """Send entry to every peer believed alive; return number of acks."""
        request = self._request(entry)
        targets = [p for p in self.node.peer_ids if self.node.detector.is_alive(p)]
        replies = self._pool.map(
            lambda p: self.node.peers.call(p, "Replicate", request),
            targets)
        return sum(1 for r in replies if r is not None and r.ok)

    # -- follower side --
    def handle_replicate(self, req, sender):
        entry = req.entry
        with self._lock:
            if req.leader_term:
                if req.leader_term < self.node.consensus.term:     # old leader
                    return pb.ReplicateReply(ok=False, last_index=len(self._log))
                prev = req.prev_log_index
                if 0 < prev <= len(self._log) and self._log[prev - 1].term != req.prev_log_term:
                    self._catch_up(sender)
                    if prev > len(self._log) or self._log[prev - 1].term != req.prev_log_term:
                        return pb.ReplicateReply(ok=False, last_index=len(self._log))
            stale_tail = (entry.index == len(self._log) + 1 and self._log
                          and self._log[-1].term < entry.term)
            if stale_tail:             # our last entries may be from an old leader
                self._catch_up(sender)
            if entry.index <= len(self._log):
                old = self._log[entry.index - 1]
                if old.message_id == entry.message_id and old.term == entry.term:
                    return pb.ReplicateReply(ok=True, last_index=len(self._log))
                if entry.index <= self.commit_index:    # never replace committed
                    return pb.ReplicateReply(ok=False, last_index=len(self._log))
                if entry.term < old.term:    # sender is an old leader
                    return pb.ReplicateReply(ok=False, last_index=len(self._log))
                self._catch_up(sender)           # repairs earlier entries too
                if entry.index <= len(self._log):
                    old = self._log[entry.index - 1]
                    if old.message_id == entry.message_id and old.term == entry.term:
                        return pb.ReplicateReply(ok=True, last_index=len(self._log))
                    self._remove_from(entry.index)
            if entry.index > len(self._log) + 1:                    # gap -> catch up
                self.node.log.warning("gap: have %d, got %d -> syncing from %s",
                                      len(self._log), entry.index, sender)
                self._catch_up(sender)
            if entry.index == len(self._log) + 1:
                self._append(entry)
                return pb.ReplicateReply(ok=True, last_index=len(self._log))
                        # catching up may already have brought this entry
            saved = (entry.index <= len(self._log)
                     and self._log[entry.index - 1].message_id == entry.message_id
                     and self._log[entry.index - 1].term == entry.term)
            return pb.ReplicateReply(ok=saved, last_index=len(self._log))

    def _catch_up(self, source):
        if not source:
            return
        reply = self.node.peers.call(
            source, "SyncLog", pb.SyncRequest(from_index=self.commit_index + 1))
        if reply is None:
            return
        for e in reply.entries:
            if e.index <= self.commit_index:     # never touch committed
                continue
            if e.index <= len(self._log):
                old = self._log[e.index - 1]
                if old.message_id != e.message_id or old.term != e.term:
                    self._remove_from(e.index)   # differs from the leader
            if e.index == len(self._log) + 1:
                self._append(e)
        self.node.log.info("caught up to index %d", len(self._log))

    def handle_sync(self, req, sender):
        with self._lock:
            return pb.SyncReply(entries=self._log[max(req.from_index - 1, 0):])

    #-- reads --
    def read(self, from_index=1):
        with self._lock:
            return [e for e in self._log[max(from_index - 1, 0):self.commit_index]
                    if not (e.message_id.startswith("noop-") and not e.sender)]

    def set_commit(self, leader_commit):
        with self._lock:
            newest = min(leader_commit, len(self._log))
            if newest <= self.commit_index:
                return
            self.commit_index = newest
            with open(self._commit_path + ".tmp", "w", encoding="utf-8") as f:
                f.write(str(newest))
                f.flush()
                os.fsync(f.fileno())
            os.replace(self._commit_path + ".tmp", self._commit_path)
            
    def max_lamport(self):
        with self._lock:
            return max((e.lamport for e in self._log), default=0)

    def request_repair(self, peer, term):
        """Schedule background recovery for a lagging follower."""

        with self._lock:
            if peer in self._repairing:
                return

            self._repairing.add(peer)

        self._pool.submit(
            self._repair_peer,
            peer,
            term
        )

    def _repair_peer(self, peer, term):
        """Send the latest entry to trigger follower synchronization."""

        try:
            with self._lock:

                if not self._log:
                    return

                req = self._request(self._log[-1])

            c = self.node.consensus

            if c.is_leader() and c.term == term == req.leader_term:
                self.node.peers.call(
                    peer,
                    "Replicate",
                    req
                )

        except Exception:
            self.node.log.exception(
                "Repair failed for %s",
                peer
            )

        finally:
            with self._lock:
                self._repairing.discard(peer)

    def on_leader(self, term):
        """Called by consensus when this node wins an election."""
        threading.Thread(target=self._commit_old_entries, args=(term,), daemon=True).start()

    def _commit_old_entries(self, term):
        n = self.node
        with self._lock:
            if len(self._log) <= self.commit_index:
                return                               # nothing is waiting
            entry = pb.LogEntry(index=len(self._log) + 1, term=term,
                                message_id=f"noop-{term}", lamport=n.clock.tick(),
                                wall_time=n.now())
            self._append(entry)
        while n.consensus.is_leader() and n.consensus.term == term:
            if 1 + self._push(entry) >= config.MAJORITY:
                with self._lock:
                    if n.consensus.term == term:
                        self.set_commit(entry.index)
                return
            time.sleep(0.2)

    def _sync_peer(self, peer):
        if not self.node.consensus.is_leader():
            return
        with self._lock:
            if not self._log:
                return
            entry = self._log[-1]
        self.node.peers.call(peer, "Replicate", self._request(entry))

    def _remove_from(self, index):
        del self._log[index - 1:]
        self._seen = {e.message_id: e.index for e in self._log}

        path = os.path.join(self.node.data_dir, "log.jsonl")
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            for e in self._log:
                f.write(json_format.MessageToJson(e, indent=None) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(path + ".tmp", path)

    def _append(self, entry):
        self._log.append(entry)
        self._seen[entry.message_id] = entry.index

        path = os.path.join(self.node.data_dir, "log.jsonl")
        with open(path, "a", encoding="utf-8") as f:
            f.write(json_format.MessageToJson(entry, indent=None) + "\n")
            f.flush()
            os.fsync(f.fileno())