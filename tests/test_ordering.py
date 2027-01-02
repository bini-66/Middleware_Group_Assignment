
import unittest

from mechanisms.logical_clock import LamportClock


class TestOrdering(unittest.TestCase):

    def setUp(self):
        # Simulate two nodes with opposite physical clock offsets.
        self.node1_offset = 10.0
        self.node2_offset = -10.0

        # Both nodes start from the same reference time.
        self.reference_time = 1000.0

        # Each node has its own Lamport clock.
        self.node1_clock = LamportClock()
        self.node2_clock = LamportClock()

    def test_physical_clock_ordering_failure(self):
        # Node 1 creates Event A.
        event_a_physical = self.reference_time + self.node1_offset
        event_a_lamport = self.node1_clock.tick()

        # Node 1 sends its Lamport timestamp to Node 2.
        received_timestamp = event_a_lamport

        # Node 2 receives A.
        self.node2_clock.receive_event(received_timestamp)

        # Node 2 subsequently creates Event B.
        event_b_physical = self.reference_time + self.node2_offset
        event_b_lamport = self.node2_clock.tick()

        # B is causally after A.
        self.assertLess(event_a_lamport, event_b_lamport)

        # Physical timestamps incorrectly suggest B happened first.
        self.assertGreater(event_a_physical, event_b_physical)

        print("\n--- Clock Ordering Experiment ---")
        print(f"Event A: physical={event_a_physical}, Lamport={event_a_lamport}")
        print(f"Event B: physical={event_b_physical}, Lamport={event_b_lamport}")
        print("Physical ordering: INCORRECT")
        print("Lamport ordering: CORRECT")


if __name__ == "__main__":
    unittest.main()
