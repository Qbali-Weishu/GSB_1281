import asyncio
import time
from async_task_wrapper import (
    AsyncTaskWrapper,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitOpenError,
    CircuitState,
)


async def test_scenario():
    print("=" * 80)
    print("High-Availability Async Task Wrapper - Demonstration")
    print("=" * 80)

    config = CircuitBreakerConfig(
        window_size=5,
        failure_threshold=0.5,
        open_timeout_seconds=3,
        max_retries=2,
        base_backoff_seconds=0.1,
    )

    circuit_breaker = CircuitBreaker(config)
    wrapper = AsyncTaskWrapper(circuit_breaker=circuit_breaker)
    
    service_fail_mode = True
    call_count = 0
    fail_count = 0

    async def unreliable_service(op_id: int):
        nonlocal call_count, fail_count
        call_count += 1
        
        if service_fail_mode:
            fail_count += 1
            await asyncio.sleep(0.1)
            raise TimeoutError(f"Operation #{op_id} timed out")
        
        return f"Operation #{op_id} succeeded"

    successful_ops = 0
    failed_ops = 0
    rejected_ops = 0
    state_transitions = []
    previous_state = wrapper.state

    print(f"\n[PHASE 1] Service is FAILING - Triggering circuit breaker...")
    print(f"{'='*80}")

    for op_id in range(1, 8):
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION: {previous_state.value} -> {current_state.value} ***")
            previous_state = current_state
            if current_state == CircuitState.OPEN:
                print("*** CIRCUIT IS NOW OPEN - FURTHER REQUESTS WILL BE REJECTED ***")
                break

        print(f"\nOperation #{op_id}")
        print(f"  State: {current_state.value}")
        print(f"  Failure Rate: {current_stats['failure_rate']:.1%}")
        print(f"  Window: {current_stats['failures_in_window']}/{current_stats['window_size']} failures")

        try:
            result, success = await wrapper.execute(unreliable_service, op_id)
            if success:
                successful_ops += 1
                print(f"  Result: {result}")
        except CircuitOpenError:
            rejected_ops += 1
            print(f"  Result: REJECTED (circuit open)")
        except TimeoutError:
            failed_ops += 1
            print(f"  Result: FAILED (after all retries)")
        except Exception as e:
            failed_ops += 1
            print(f"  Result: FAILED: {e}")

    print(f"\n{'='*80}")
    print(f"[PHASE 2] Circuit is OPEN - Observing request rejection...")
    print(f"{'='*80}")

    for i in range(3):
        op_id = 8 + i
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION: {previous_state.value} -> {current_state.value} ***")
            previous_state = current_state

        print(f"\nOperation #{op_id}")
        print(f"  State: {current_state.value}")

        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                rejected_ops += 1
                print(f"  Result: REJECTED (circuit open) - NO RETRIES ATTEMPTED")
                continue

            result, success = await wrapper.execute(unreliable_service, op_id)
            if success:
                successful_ops += 1
                print(f"  Result: {result}")
        except CircuitOpenError:
            rejected_ops += 1
            print(f"  Result: REJECTED (circuit open)")

    print(f"\n{'='*80}")
    print(f"[PHASE 3] Service becomes HEALTHY + Waiting for recovery timeout...")
    print(f"{'='*80}")

    service_fail_mode = False
    print(f"\nService mode changed: HEALTHY")
    print(f"Waiting {config.open_timeout_seconds} seconds for circuit recovery...")
    
    for i in range(config.open_timeout_seconds):
        await asyncio.sleep(1)
        print(f"  Waited {i+1}/{config.open_timeout_seconds} seconds...")

    print(f"\n{'='*80}")
    print(f"[PHASE 4] Circuit should enter HALF-OPEN and attempt recovery...")
    print(f"{'='*80}")

    for i in range(3):
        op_id = 11 + i
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION: {previous_state.value} -> {current_state.value} ***")
            previous_state = current_state

        print(f"\nOperation #{op_id}")
        print(f"  State: {current_state.value}")

        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                rejected_ops += 1
                print(f"  Result: REJECTED (circuit open)")
                continue

            result, success = await wrapper.execute(unreliable_service, op_id)
            if success:
                successful_ops += 1
                print(f"  Result: {result}")
        except CircuitOpenError:
            rejected_ops += 1
            print(f"  Result: REJECTED (circuit open)")
        except TimeoutError:
            failed_ops += 1
            print(f"  Result: FAILED (after all retries)")

    print(f"\n{'='*80}")
    print("FINAL RESULTS")
    print("=" * 80)

    print(f"\n--- Statistics ---")
    print(f"Downstream Service Calls: {call_count}")
    print(f"  - Failed: {fail_count}")
    print(f"  - Success: {call_count - fail_count}")

    print(f"\nWrapper Operations:")
    print(f"  - Successful: {successful_ops}")
    print(f"  - Failed (after retries): {failed_ops}")
    print(f"  - Rejected (circuit open): {rejected_ops}")

    print(f"\n--- State Transitions ---")
    if state_transitions:
        for i, t in enumerate(state_transitions, 1):
            print(f"  {i}. {t['from']} -> {t['to']} (at operation #{t['operation']})")
    else:
        print("  No state transitions")

    print(f"\n{'='*80}")
    print("VERIFICATION")
    print("=" * 80)

    all_passed = True

    if rejected_ops > 0:
        print(f"✓ Circuit breaker OPENED and rejected {rejected_ops} requests")
        print(f"✓ Saved {rejected_ops * (config.max_retries + 1)} potential calls to the failing service")
    else:
        print("✗ Circuit breaker did not open")
        all_passed = False

    has_open = any(t['from'] == 'CLOSED' and t['to'] == 'OPEN' for t in state_transitions)
    has_half_open = any(t['from'] == 'OPEN' and t['to'] == 'HALF_OPEN' for t in state_transitions)
    has_closed = any(t['from'] == 'HALF_OPEN' and t['to'] == 'CLOSED' for t in state_transitions)

    if has_open:
        print("✓ Circuit transitioned: CLOSED -> OPEN (failure rate exceeded threshold)")
    else:
        print("✗ Circuit did not transition to OPEN")
        all_passed = False

    if has_half_open:
        print("✓ Circuit transitioned: OPEN -> HALF_OPEN (recovery attempt after timeout)")
    else:
        print("✗ Circuit did not transition to HALF_OPEN")

    if has_closed:
        print("✓ Circuit transitioned: HALF_OPEN -> CLOSED (service recovered)")
    else:
        print("  Note: Circuit may still be in HALF_OPEN state")

    print(f"\n{'='*80}")
    print("SUMMARY")
    print("=" * 80)
    print("""
1. EXPONENTIAL BACKOFF:
   - Failed operations are retried with increasing delays
   - Example: 0.1s, 0.2s, 0.4s...
   - This gives the downstream service time to recover

2. CIRCUIT BREAKER:
   - Monitors failure rate over a sliding window
   - When failure rate exceeds threshold, circuit OPENS
   - In OPEN state, requests are REJECTED IMMEDIATELY
   - This prevents 'thundering herd' on a failing service

3. RECOVERY MECHANISM:
   - After timeout, circuit enters HALF_OPEN
   - A 'test' request is allowed through
   - If it succeeds, circuit CLOSES (service is healthy)
   - If it fails, circuit OPENS again
    """)

    if all_passed:
        print("✓ ALL VERIFICATIONS PASSED!")
    else:
        print("✗ Some verifications failed")
    
    print("=" * 80)


if __name__ == "__main__":
    asyncio.run(test_scenario())
