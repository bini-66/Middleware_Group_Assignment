
import statistics
import time

from mechanisms.logical_clock import LamportClock


ITERATIONS = 1_000_000
WARMUP_ITERATIONS = 100_000
REPEATS = 5


def measure(operation):
    # Warm up before measuring.
    for _ in range(WARMUP_ITERATIONS):
        operation()

    measurements = []

    for _ in range(REPEATS):
        start = time.perf_counter_ns()

        for _ in range(ITERATIONS):
            operation()

        elapsed = time.perf_counter_ns() - start
        measurements.append(elapsed / ITERATIONS)

    return statistics.median(measurements)


def main():
    clock = LamportClock()

    operations = {
        "tick()": clock.tick,
        "receive_event()": lambda: clock.receive_event(0),
        "set_at_least()": lambda: clock.set_at_least(0),
    }

    print("Lamport Clock Performance Benchmark")
    print("=" * 48)
    print(f"Iterations per measurement: {ITERATIONS:,}")
    print(f"Warm-up iterations:         {WARMUP_ITERATIONS:,}")
    print(f"Measurement repeats:        {REPEATS}")
    print("\nResults (median):")
    print("-" * 48)

    for name, operation in operations.items():
        ns_per_operation = measure(operation)
        operations_per_second = 1_000_000_000 / ns_per_operation

        print(f"{name:<20} {ns_per_operation:>10.2f} ns/op")
        print(f"{'':<20} {operations_per_second:>10,.0f} ops/sec")

    print("-" * 48)


if __name__ == "__main__":
    main()
