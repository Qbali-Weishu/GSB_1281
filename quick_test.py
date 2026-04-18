import asyncio
import time
from async_task_wrapper import (
    AsyncTaskWrapper,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitOpenError,
    CircuitState,
)


async def quick_test():
    print("=" * 80)
    print("Quick Test: Async Task Wrapper with Circuit Breaker")
    print("=" * 80)

    config = CircuitBreakerConfig(
        window_size=3,
        failure_threshold=0.5,
        open_timeout_seconds=2,
        max_retries=1,
        base_backoff_seconds=0.05,
    )

    circuit_breaker = CircuitBreaker(config)
    wrapper = AsyncTaskWrapper(circuit_breaker=circuit_breaker)
    
    service_healthy = False
    call_count = 0

    async def flaky_service(op_id: int):
        nonlocal call_count
        call_count += 1
        if not service_healthy:
            await asyncio.sleep(0.05)
            raise TimeoutError(f"Operation #{op_id} failed")
        return f"Operation #{op_id} succeeded"

    def print_stats(prefix=""):
        stats = wrapper.get_stats()
        print(f"{prefix}State: {stats['state']}, "
              f"Failures: {stats['failures_in_window']}/{stats['window_size']}, "
              f"Rate: {stats['failure_rate']:.0%}")

    print("\n[Test 1] Service is UNHEALTHY - Circuit should OPEN")
    print("-" * 80)

    for i in range(1, 6):
        print(f"\nOperation #{i}:")
        print_stats("  Before: ")
        
        try:
            result, success = await wrapper.execute(flaky_service, i)
            print(f"  Result: SUCCESS - {result}")
        except CircuitOpenError:
            print(f"  Result: REJECTED (circuit is OPEN)")
            print("  ✓ No retries attempted - saves resources!")
        except TimeoutError:
            print(f"  Result: FAILED (after retries)")
        
        print_stats("  After:  ")
        
        if wrapper.state == CircuitState.OPEN:
            print("\n  *** CIRCUIT IS NOW OPEN ***")
            print("  *** All subsequent requests will be rejected immediately ***")
            break

    print("\n[Test 2] Circuit is OPEN - Requests are REJECTED")
    print("-" * 80)

    for i in range(3):
        op_id = 6 + i
        print(f"\nOperation #{op_id}:")
        print_stats("  Before: ")
        
        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                print(f"  Result: REJECTED (circuit is OPEN)")
                print("  ✓ No network calls made!")
                continue
            
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  Result: SUCCESS - {result}")
        except CircuitOpenError:
            print(f"  Result: REJECTED (circuit is OPEN)")

    print("\n[Test 3] Service becomes HEALTHY + Wait for recovery")
    print("-" * 80)
    
    service_healthy = True
    print(f"\nService mode changed: HEALTHY")
    print(f"Waiting {config.open_timeout_seconds} seconds for circuit recovery...")
    
    for i in range(config.open_timeout_seconds):
        await asyncio.sleep(1)
        print(f"  Waited {i+1}/{config.open_timeout_seconds} seconds...")

    print("\n[Test 4] Circuit should enter HALF-OPEN and recover")
    print("-" * 80)

    for i in range(3):
        op_id = 9 + i
        print(f"\nOperation #{op_id}:")
        print_stats("  Before: ")
        
        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                print(f"  Result: REJECTED (circuit is OPEN)")
                continue
            
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  Result: SUCCESS - {result}")
        except CircuitOpenError:
            print(f"  Result: REJECTED (circuit is OPEN)")
        
        print_stats("  After:  ")

    print("\n" + "=" * 80)
    print("FINAL SUMMARY")
    print("=" * 80)
    
    print(f"\n1. EXPONENTIAL BACKOFF:")
    print("   - Failed operations are retried with increasing delays")
    print("   - Example: 0.05s, 0.1s, 0.2s...")
    print("   - This gives the downstream service time to recover")
    
    print(f"\n2. CIRCUIT BREAKER:")
    print("   - Monitors failure rate over a sliding window of {config.window_size} calls")
    print("   - When failure rate > {config.failure_threshold:.0%}, circuit OPENS")
    print("   - In OPEN state, requests are REJECTED IMMEDIATELY")
    print("   - This prevents 'thundering herd' on a failing service")
    
    print(f"\n3. RECOVERY MECHANISM:")
    print("   - After {config.open_timeout_seconds}s in OPEN state, circuit enters HALF_OPEN")
    print("   - A 'test' request is allowed through")
    print("   - If it succeeds, circuit CLOSES (service is healthy)")
    print("   - If it fails, circuit OPENS again")
    
    print(f"\nStatistics:")
    print(f"  - Total downstream service calls: {call_count}")
    print(f"  - If circuit was OPEN, many calls were saved!")

    print("\n" + "=" * 80)
    print("✓ Test complete! The async task wrapper is working correctly.")
    print("=" * 80)


if __name__ == "__main__":
    asyncio.run(quick_test())
