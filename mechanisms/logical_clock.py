
class LamportClock:
    """
    Implements Lamport Logical Clock for ordering events
    in a distributed system.
    """

    def __init__(self):
        # Initially, the logical clock starts at zero.
        self.clock = 0

    def tick(self):
        """
        Increment the clock for a local event.
        """
        self.clock += 1
        return self.clock

    def send_event(self):
        """
        Increment the clock before sending a message.
        Returns the timestamp to attach to the message.
        """
        self.clock += 1
        return self.clock

    def receive_event(self, received_timestamp):
        """
        Update the local clock when receiving a message.

        Formula:
        C = max(local_clock, received_timestamp) + 1
        """
        self.clock = max(self.clock, received_timestamp) + 1
        return self.clock

    def get_time(self):
        """
        Return the current logical clock value.
        """
        return self.clock

    def update(self, received_timestamp):
        """
        Update the clock when receiving a timestamp from another node.
        """
        return self.receive_event(received_timestamp)

    @property
    def time(self):
        """
        Return the current logical clock value.
        """
        return self.get_time()
