"""ROLE 3 - Fault Tolerance.

Adaptive heartbeat-based failure detection,
failure notification and recovery detection.
"""

import threading
import time

from middleware import config
from middleware import node_pb2 as pb


class FailureDetector:

    MAX_RTO = 2.0

    def __init__(self, node):

        self.node = node

        now = time.monotonic()

        self._last_seen = {
            peer: now for peer in node.peer_ids
        }

        self._alive = set(node.peer_ids)

        self._down_cbs = []
        self._up_cbs = []

        self._lock = threading.Lock()
        self._running = False

        self._srtt = {
            peer: None for peer in node.peer_ids
        }

        self._rttvar = {
            peer: None for peer in node.peer_ids
        }

        self._rto = {
            peer: max(
                config.RPC_TIMEOUT,
                config.HEARTBEAT_INTERVAL
            )
            for peer in node.peer_ids
        }

        self._failure_times = {}
        self._recovery_times = {}
        self._failure_last_seen = {}

    # ------------------------------------------------
    # PUBLIC API
    # ------------------------------------------------

    def is_alive(self, peer):

        with self._lock:
            return peer in self._alive

    def alive_peers(self):

        with self._lock:
            return sorted(self._alive)

    def on_down(self, cb):

        with self._lock:
            self._down_cbs.append(cb)

    def on_up(self, cb):

        with self._lock:
            self._up_cbs.append(cb)

    # ------------------------------------------------
    # HEARTBEAT HANDLING
    # ------------------------------------------------

    def handle_heartbeat(self, req, sender):

        c = self.node.consensus

        return pb.HeartbeatReply(
            node_id=self.node.id,
            role=c.role,
            term=c.term
        )

    # ------------------------------------------------
    # LIFECYCLE
    # ------------------------------------------------

    def start(self):

        with self._lock:

            if self._running:
                return

            self._running = True

        for peer in self.node.peer_ids:

            threading.Thread(
                target=self._monitor,
                args=(peer,),
                daemon=True
            ).start()

    def stop(self):

        with self._lock:
            self._running = False

    # ------------------------------------------------
    # ADAPTIVE TIMEOUT CALCULATION
    # ------------------------------------------------

    def _update_rto(self, peer, sample):

        with self._lock:

            old_srtt = self._srtt[peer]
            old_rttvar = self._rttvar[peer]

            if old_srtt is None:

                self._srtt[peer] = sample
                self._rttvar[peer] = sample / 2

            else:

                self._rttvar[peer] = (
                    0.75 * old_rttvar
                    + 0.25 * abs(old_srtt - sample)
                )

                self._srtt[peer] = (
                    0.875 * old_srtt
                    + 0.125 * sample
                )

            new_rto = (
                self._srtt[peer]
                + 4 * self._rttvar[peer]
            )

            self._rto[peer] = max(
                config.HEARTBEAT_INTERVAL,
                min(new_rto, self.MAX_RTO)
            )

            self.node.log.info(
                "detector: %s RTT=%.3fs SRTT=%.3fs "
                "RTTVAR=%.3fs RTO=%.3fs",
                peer,
                sample,
                self._srtt[peer],
                self._rttvar[peer],
                self._rto[peer]
            )

    def _backoff_rto(self, peer):

        with self._lock:

            old_rto = self._rto[peer]

            new_rto = min(
                old_rto * 2,
                self.MAX_RTO
            )

            self._rto[peer] = max(
                config.HEARTBEAT_INTERVAL,
                new_rto
            )

            self.node.log.warning(
                "detector: %s heartbeat timeout; "
                "increasing RTO from %.3fs to %.3fs",
                peer,
                old_rto,
                self._rto[peer]
            )

    def _get_rto(self, peer):

        with self._lock:
            return self._rto[peer]

    # ------------------------------------------------
    # FAILURE DETECTION
    # ------------------------------------------------

    def _monitor(self, peer):

        while True:

            with self._lock:
                if not self._running:
                    break

            start_time = time.monotonic()

            timeout = self._get_rto(peer)

            reply = self.node.peers.call(
                peer,
                "Heartbeat",
                pb.HeartbeatRequest(
                    sender=self.node.id
                ),
                timeout=timeout
            )

            now = time.monotonic()

            # ----------------------------------------
            # PEER RESPONDED
            # ----------------------------------------

            if reply is not None:

                rtt = now - start_time
                self._update_rto(peer, rtt)

                callback_list = None

                with self._lock:

                    self._last_seen[peer] = now

                    if peer not in self._alive:

                        self._alive.add(peer)
                        self._recovery_times[peer] = now

                        failure_time = self._failure_times.get(peer)

                        if failure_time is not None:

                            recovery_duration = now - failure_time

                            self.node.log.warning(
                                "detector: %s is UP again "
                                "(recovery time: %.3fs)",
                                peer,
                                recovery_duration
                            )

                        callback_list = list(self._up_cbs)

                if callback_list is not None:
                    self._fire(callback_list, peer)

            # ----------------------------------------
            # HEARTBEAT TIMEOUT
            # ----------------------------------------

            else:

                # Increase RTO after a failed heartbeat.
                self._backoff_rto(peer)

                callback_list = None

                with self._lock:

                    failure_timeout = max(
                        config.FAILURE_TIMEOUT,
                        3 * self._rto[peer]
                    )

                    silent_time = now - self._last_seen[peer]

                    if (
                        peer in self._alive
                        and silent_time > failure_timeout
                    ):

                        self._alive.discard(peer)

                        self._failure_times[peer] = now
                        self._failure_last_seen[peer] = (
                            self._last_seen[peer]
                        )

                        detection_time = (
                            now - self._failure_last_seen[peer]
                        )

                        self.node.log.warning(
                            "detector: %s failure detected "
                            "(detection time: %.3fs)",
                            peer,
                            detection_time
                        )

                        self.node.log.warning(
                            "detector: %s is DOWN "
                            "(silent for %.2fs)",
                            peer,
                            silent_time
                        )

                        callback_list = list(self._down_cbs)

                if callback_list is not None:
                    self._fire(callback_list, peer)

            time.sleep(config.HEARTBEAT_INTERVAL)

    # ------------------------------------------------
    # PERFORMANCE MEASUREMENTS
    # ------------------------------------------------

    def get_detection_time(self, peer):

        with self._lock:

            failure_time = self._failure_times.get(peer)
            last_seen = self._failure_last_seen.get(peer)

            if failure_time is None or last_seen is None:
                return None

            return failure_time - last_seen

    def get_recovery_time(self, peer):

        with self._lock:

            recovery_time = self._recovery_times.get(peer)
            failure_time = self._failure_times.get(peer)

            if recovery_time is None or failure_time is None:
                return None

            return recovery_time - failure_time

    # ------------------------------------------------
    # CALLBACK EXECUTION
    # ------------------------------------------------

    @staticmethod
    def _fire(callbacks, peer):

        for cb in callbacks:

            try:
                cb(peer)

            except Exception:
                pass