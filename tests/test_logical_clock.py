
import unittest
import threading

from mechanisms.logical_clock import LamportClock


class TestLamportClock(unittest.TestCase):

    def setUp(self):
        """Create a fresh clock before every test."""
        self.clock = LamportClock()

    def test_initial_clock_is_zero(self):
        """A new logical clock should start at zero."""
        self.assertEqual(self.clock.get_time(), 0)

    def test_local_event_increments_clock(self):
        """A local event should increment the clock by one."""
        self.assertEqual(self.clock.tick(), 1)
        self.assertEqual(self.clock.tick(), 2)

    def test_send_event_increments_clock(self):
        """Sending a message should increment the clock."""
        timestamp = self.clock.send_event()

        self.assertEqual(timestamp, 1)
        self.assertEqual(self.clock.get_time(), 1)

    def test_receive_higher_timestamp(self):
        """Receiving a higher timestamp should update the clock."""
        self.clock.tick()

        result = self.clock.receive_event(5)

        self.assertEqual(result, 6)

    def test_receive_lower_timestamp(self):
        """Receiving a lower timestamp should still increment
        the local clock by one."""
        for _ in range(4):
            self.clock.tick()

        result = self.clock.receive_event(2)

        self.assertEqual(result, 5)

    def test_two_nodes_communicate(self):
        """Test logical clock updates between two nodes."""
        node1 = LamportClock()
        node2 = LamportClock()

        node1.tick()
        timestamp = node1.send_event()

        received_time = node2.receive_event(timestamp)

        self.assertEqual(timestamp, 2)
        self.assertEqual(received_time, 3)

    def test_three_nodes_communicate(self):
        """Test message ordering across three independent nodes."""
        node1 = LamportClock()
        node2 = LamportClock()
        node3 = LamportClock()

        # Node 1 sends a message to Node 2
        node1.tick()
        message1_timestamp = node1.send_event()

        # Node 2 receives and then sends to Node 3
        node2.receive_event(message1_timestamp)
        message2_timestamp = node2.send_event()

        # Node 3 receives the message
        node3.receive_event(message2_timestamp)

        # Node 1 receives a message from Node 3
        node1.receive_event(node3.send_event())

        self.assertEqual(node1.get_time(), 7)
        self.assertEqual(node2.get_time(), 4)
        self.assertEqual(node3.get_time(), 6)

    def test_receive_same_timestamp(self):
        """Receiving a timestamp equal to the local clock."""
        for _ in range(5):
            self.clock.tick()

        result = self.clock.receive_event(5)

        self.assertEqual(result, 6)

    def test_receive_zero_timestamp(self):
        """Receiving timestamp zero should increment the local clock."""
        result = self.clock.receive_event(0)

        self.assertEqual(result, 1)

    def test_causal_ordering_property(self):
        """The receiving event must have a higher timestamp than the sending event."""
        node1 = LamportClock()
        node2 = LamportClock()

        send_timestamp = node1.send_event()
        receive_timestamp = node2.receive_event(send_timestamp)

        self.assertLess(send_timestamp, receive_timestamp)

    def test_concurrent_events(self):
        """Independent events can have the same Lamport timestamp."""
        node1 = LamportClock()
        node2 = LamportClock()

        event1_timestamp = node1.tick()
        event2_timestamp = node2.tick()

        self.assertEqual(event1_timestamp, event2_timestamp)
        self.assertEqual(event1_timestamp, 1)

    def test_clock_recovers_from_previous_timestamp(self):
        clock = LamportClock()

        clock.set_at_least(500)

        self.assertEqual(clock.get_time(), 500)

        clock.tick()

        self.assertEqual(clock.get_time(), 501)

    def test_thread_safe_concurrent_updates(self):
        clock = LamportClock()
        threads = []

        def increment_clock():
            for _ in range(1000):
                clock.tick()

        for _ in range(10):
            thread = threading.Thread(target=increment_clock)
            threads.append(thread)
            thread.start()

        for thread in threads:
            thread.join()

        self.assertEqual(clock.get_time(), 10000)
        
if __name__ == "__main__":
    unittest.main()
