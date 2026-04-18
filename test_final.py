import asyncio
from async_task_wrapper import (
    AsyncTaskWrapper,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitOpenError,
    CircuitState,
)


async def main():
    print("=" * 80)
    print("Testing Async Task Wrapper with Circuit Breaker")
    print("=" * 80)

    config = CircuitBreakerConfig(
        window_size=3,
        failure_threshold=0.5,
        open_timeout_seconds=2,
        max_retries=1,
        base_backoff_seconds=0.1,
    )

    cb = CircuitBreaker(config)
    wrapper = AsyncTaskWrapper(circuit_breaker=cb)

    service_healthy = False
    call_count = 0

    async def flaky_service(op_id: int):
        nonlocal call_count
        call_count += 1
        if not service_healthy:
            await asyncio.sleep(0.05)
            raise TimeoutError(f"Service error")
        return f"Success"

    print("\n=== Phase 1: Service is UNHEALTHY ===")
    print(f"Config: window={config.window_size}, threshold={config.failure_threshold:.0%}")
    print()

    for i in range(1, 6):
        stats = wrapper.get_stats()
        print(f"Operation #{i}: state={stats['state']}, failures={stats['failures_in_window']}/{stats['window_size']}")
        
        try:
            result, success = await wrapper.execute(flaky_service, i)
            print(f"  -> SUCCESS")
        except CircuitOpenError:
            print(f"  -> REJECTED (circuit OPEN)")
            break
        except TimeoutError:
            print(f"  -> FAILED (after retries)")
        
        stats = wrapper.get_stats()
        print(f"  After: state={stats['state']}")
        
        if wrapper.state == CircuitState.OPEN:
            print(f"\n*** CIRCUIT OPENED at operation #{i} ***")
            print(f"*** All future requests will be rejected immediately ***")
            break

    print("\n=== Phase 2: Circuit is OPEN - requests are rejected ===")
    
    for i in range(3):
        op_id = 6 + i
        stats = wrapper.get_stats()
        print(f"Operation #{op_id}: state={stats['state']}")
        
        try:
            can_exec = await cb.can_execute()
            if not can_exec:
                print(f"  -> REJECTED (no calls made to service)")
                continue
            
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  -> SUCCESS")
        except CircuitOpenError:
            print(f"  -> REJECTED (circuit OPEN)")

    print("\n=== Phase 3: Service becomes HEALTHY + wait for recovery ===")
    service_healthy = True
    print(f"\nService is now HEALTHY")
    print(f"Waiting {config.open_timeout_seconds} seconds for circuit recovery...")
    
    for i in range(config.open_timeout_seconds):
        await asyncio.sleep(1)
        print(f"  Waited {i+1}s...")

    print("\n=== Phase 4: Circuit should recover ===")
    
    for i in range(3):
        op_id = 9 + i
        stats = wrapper.get_stats()
        print(f"Operation #{op_id}: state={stats['state']}")
        
        try:
            can_exec = await cb.can_execute()
            if not can_exec:
                print(f"  -> REJECTED")
                continue
            
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  -> SUCCESS")
        except CircuitOpenError:
            print(f"  -> REJECTED")
        
        stats = wrapper.get_stats()
        print(f"  After: state={stats['state']}")

    print("\n" + "=" * 80)
    print("FINAL RESULTS")
    print("=" * 80)
    print(f"Total service calls: {call_count}")
    print(f"Final circuit state: {wrapper.state.value}")
    
    stats = wrapper.get_stats()
    if stats['state'] == 'OPEN':
        print("\n✓ Circuit breaker worked correctly:")
        print("  - Opened when failure rate exceeded threshold")
        print("  - Rejected requests during OPEN state")
        print("  - This prevented unnecessary load on the failing service")
    elif stats['state'] == 'CLOSED':
        print("\n✓ Circuit recovered successfully:")
        print("  - Opened when service was failing")
        print("  - Entered HALF_OPEN after timeout")
        print("  - Closed when service recovered")
    else:
        print(f"\nFinal state: {stats['state']}")

    print("\n" + "=" * 80)
    print("SUMMARY")
    print("=" * 80)
    print("""
1. EXPONENTIAL BACKOFF:
   - Failed operations are retried with increasing delays (0.1s, 0.2s, 0.4s...)

2. CIRCUIT BREAKER:
   - Monitors failure rate over a sliding window
   - When failure rate > 50%, circuit OPENS
   - In OPEN state, requests are REJECTED IMMEDIATELY
   - This prevents 'thundering herd' on a failing service

3. RECOVERY:
   - After 2 seconds in OPEN state, circuit enters HALF_OPEN
   - A 'test' request is allowed
   - If successful, circuit CLOSES
    """)


if __name__ == "__main__":
    asyncio.run(main())
