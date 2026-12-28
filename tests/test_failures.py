import unittest
import threading
import time
from unittest.mock import MagicMock

from mechanisms.fault_tolerance import FailureDetector
from middleware import config


class TestFailureDetector(unittest.TestCase):

    def setUp(self):
        # Create a mock node
        self.node = MagicMock()

        self.node.id = "node1"
        self.node.peer_ids = ["node2", "node3"]

        # Create the failure detector
        self.detector = FailureDetector(self.node)

    def test_initial_peers_are_alive(self):
        """All peers should initially be considered alive."""

        self.assertTrue(self.detector.is_alive("node2"))
        self.assertTrue(self.detector.is_alive("node3"))

        self.assertEqual(
            self.detector.alive_peers(),
            ["node2", "node3"]
        )

    def test_initial_rto(self):
        """Initial RTO should use the configured timeout."""

        expected = max(
            config.RPC_TIMEOUT,
            config.HEARTBEAT_INTERVAL
        )

        self.assertEqual(
            self.detector._get_rto("node2"),
            expected
        )

    def test_adaptive_timeout_increases(self):
        """RTO should adapt when heartbeat response time increases."""

        self.detector._update_rto("node2", 0.2)

        first_rto = self.detector._get_rto("node2")

        self.detector._update_rto("node2", 0.5)

        second_rto = self.detector._get_rto("node2")

        self.assertGreater(second_rto, first_rto)

    def test_minimum_timeout_limit(self):
        """RTO should not fall below the heartbeat interval."""

        self.detector._update_rto("node2", 0.001)

        self.assertGreaterEqual(
            self.detector._get_rto("node2"),
            config.HEARTBEAT_INTERVAL
        )

    def test_maximum_timeout_limit(self):
        """RTO should not exceed 2 seconds."""

        self.detector._update_rto("node2", 10.0)

        self.assertLessEqual(
            self.detector._get_rto("node2"),
            2.0
        )

    def test_down_callback_registration(self):
        """DOWN callbacks should be registered."""

        callback = MagicMock()

        self.detector.on_down(callback)

        self.assertIn(callback, self.detector._down_cbs)

    
    def test_up_callback_registration(self):
        """UP callbacks should be registered."""

        callback = MagicMock()

        self.detector.on_up(callback)

        self.assertIn(callback, self.detector._up_cbs)

    def test_callback_execution(self):
        """Registered callbacks should execute."""

        callback = MagicMock()

        self.detector.on_down(callback)

        self.detector._fire(
            self.detector._down_cbs,
            "node2"
        )

        callback.assert_called_once_with("node2")
        

    def test_detection_time(self):
        """Detection time should measure heartbeat silence."""

        self.detector._failure_last_seen["node2"] = 10.0
        self.detector._failure_times["node2"] = 12.5

        result = self.detector.get_detection_time("node2")

        self.assertEqual(result, 2.5)

    def test_recovery_time(self):
        """Recovery time should measure DOWN-to-UP duration."""

        self.detector._failure_times["node2"] = 12.0
        self.detector._recovery_times["node2"] = 15.0

        result = self.detector.get_recovery_time("node2")

        self.assertEqual(result, 3.0)

    def test_monitor_detects_node_down(self):
        """Monitor should detect an unresponsive peer."""

        callback = MagicMock()
        self.detector.on_down(callback)

        self.detector._last_seen["node2"] = (
            time.monotonic() - 10
        )

        self.node.peers.call.return_value = None
        self.detector._running = True

        monitor_thread = threading.Thread(
            target=self.detector._monitor,
            args=("node2",),
            daemon=True
        )

        monitor_thread.start()
        time.sleep(0.2)

        self.detector.stop()
        monitor_thread.join(timeout=1)

        self.assertFalse(self.detector.is_alive("node2"))
        callback.assert_called_once_with("node2")

    def test_monitor_detects_node_recovery(self):
        """Monitor should detect a recovered peer."""

        callback = MagicMock()
        self.detector.on_up(callback)

        with self.detector._lock:
            self.detector._alive.discard("node2")

        self.node.peers.call.return_value = MagicMock()
        self.detector._running = True

        monitor_thread = threading.Thread(
            target=self.detector._monitor,
            args=("node2",),
            daemon=True
        )

        monitor_thread.start()
        time.sleep(0.2)

        self.detector.stop()
        monitor_thread.join(timeout=1)

        self.assertTrue(self.detector.is_alive("node2"))
        callback.assert_called_once_with("node2")


if __name__ == "__main__":
    unittest.main()