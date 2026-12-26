import threading

class LamportClock:
    """
    Implements Lamport Logical Clock for ordering events
    in a distributed system.
    """

    def __init__(self):
        # Initially, the logical clock starts at zero.
        self.clock = 0
        self._lock = threading.Lock()

    def tick(self):
        """
        Increment the clock for a local event.
        """
        with self._lock:
            self.clock += 1
            return self.clock

    def send_event(self):
        """
        Increment the clock before sending a message.
        Returns the timestamp to attach to the message.
        """
        with self._lock:
            self.clock += 1
            return self.clock

    def receive_event(self, received_timestamp):
        """
        Update the local clock when receiving a message.

        Formula:
        C = max(local_clock, received_timestamp) + 1
        """
        with self._lock:
            self.clock = max(self.clock, received_timestamp) + 1
            return self.clock

    def get_time(self):
        """
        Return the current logical clock value.
        """
        with self._lock:
            return self.clock

    def update(self, received_timestamp):
        """
        Update the clock when receiving a timestamp from another node.
        """
        return self.receive_event(received_timestamp)

    def set_at_least(self, timestamp):
        """
        Ensure the local clock is not behind a recovered event timestamp.
        """
        with self._lock:
            self.clock = max(self.clock, timestamp)
            return self.clock

    @property
    def time(self):
        """
        Return the current logical clock value.
        """
        return self.get_time()
