
import statistics
import time
import grpc

from middleware import config
from middleware import node_pb2 as pb
from middleware import node_pb2_grpc as pb_grpc
from mechanisms.logical_clock import LamportClock


ITERATIONS = 2000
WARMUP_ITERATIONS = 200
REPEATS = 5
TARGET_NODE = "node2"
SENDER_NODE = "node1"


def measure(stub, clock, use_lamport, iterations):
    metadata = None

    start = time.perf_counter_ns()

    for _ in range(iterations):
        if use_lamport:
            timestamp = clock.tick()
            metadata = (
                ("x-sender", SENDER_NODE),
                ("x-lamport", str(timestamp)),
            )
        else:
            metadata = None

        stub.GetTime(
            pb.TimeRequest(),
            timeout=3,
            metadata=metadata
        )

    elapsed = time.perf_counter_ns() - start
    return elapsed / iterations / 1_000_000  # milliseconds per RPC


def main():
    address = config.NODES[TARGET_NODE]

    channel = grpc.insecure_channel(address)
    grpc.channel_ready_future(channel).result(timeout=10)

    stub = pb_grpc.NodeStub(channel)
    clock = LamportClock()

    try:
        print("RPC Lamport Overhead Benchmark")
        print("=" * 55)
        print(f"Target node: {TARGET_NODE}")
        print(f"Iterations per measurement: {ITERATIONS:,}")
        print(f"Warm-up iterations: {WARMUP_ITERATIONS:,}")
        print(f"Measurement repeats: {REPEATS}")

        # Warm up both RPC paths.
        measure(stub, clock, False, WARMUP_ITERATIONS)
        measure(stub, clock, True, WARMUP_ITERATIONS)

        baseline_results = []
        lamport_results = []

        # Alternate measurement order to reduce order bias.
        for i in range(REPEATS):
            if i % 2 == 0:
                baseline_results.append(
                    measure(stub, clock, False, ITERATIONS)
                )
                lamport_results.append(
                    measure(stub, clock, True, ITERATIONS)
                )
            else:
                lamport_results.append(
                    measure(stub, clock, True, ITERATIONS)
                )
                baseline_results.append(
                    measure(stub, clock, False, ITERATIONS)
                )

        baseline_median = statistics.median(baseline_results)
        lamport_median = statistics.median(lamport_results)

        baseline_average = statistics.mean(baseline_results)
        lamport_average = statistics.mean(lamport_results)

        overhead = lamport_median - baseline_median
        percentage = (overhead / baseline_median) * 100

        print("\nResults (milliseconds per RPC)")
        print("-" * 55)
        print(f"Baseline median:       {baseline_median:.4f} ms")
        print(f"Lamport median:        {lamport_median:.4f} ms")
        print(f"Baseline average:      {baseline_average:.4f} ms")
        print(f"Lamport average:       {lamport_average:.4f} ms")
        print("-" * 55)
        print(f"Additional latency:    {overhead:.4f} ms")
        print(f"Relative difference:   {percentage:.2f}%")

    finally:
        channel.close()


if __name__ == "__main__":
    main()
