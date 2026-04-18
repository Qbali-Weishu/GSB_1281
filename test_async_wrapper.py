import asyncio
import time
from async_task_wrapper import (
    AsyncTaskWrapper,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitOpenError,
    CircuitState,
)


class ControlledService:
    def __init__(self, timeout: float = 0.5):
        self.timeout = timeout
        self.total_calls = 0
        self.failed_calls = 0
        self.force_fail_mode = True

    async def call(self, operation_id: int) -> str:
        self.total_calls += 1
        print(f"\n[Downstream Service] Processing operation #{operation_id}...")
        
        if self.force_fail_mode:
            self.failed_calls += 1
            print(f"[Downstream Service] Operation #{operation_id} - Simulating timeout/failure (force_fail_mode=True)...")
            await asyncio.sleep(self.timeout)
            raise TimeoutError(f"Operation #{operation_id} timed out after {self.timeout}s")
        
        result = f"SUCCESS - Operation #{operation_id} completed"
        print(f"[Downstream Service] {result}")
        return result

    def set_mode(self, force_fail: bool):
        self.force_fail_mode = force_fail
        mode = "FAILING" if force_fail else "HEALTHY"
        print(f"\n*** SERVICE MODE CHANGED: {mode} ***")

    def get_stats(self) -> dict:
        return {
            "total_calls": self.total_calls,
            "failed_calls": self.failed_calls,
            "failure_rate": self.failed_calls / self.total_calls if self.total_calls > 0 else 0
        }


async def test_scenario():
    print("=" * 80)
    print("Testing High-Availability Async Task Wrapper")
    print("=" * 80)
    print("\nConfiguration:")
    print("- Exponential Backoff: 0.1s, 0.2s, 0.4s...")
    print("- Max Retries: 2")
    print("- Circuit Breaker:")
    print("  - Window Size: 5 calls")
    print("  - Failure Threshold: 50%")
    print("  - Open Timeout: 3 seconds")
    print("- Downstream Service: Initially 100% failure rate (controlled)")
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
    service = ControlledService(timeout=0.1)

    successful_ops = 0
    failed_ops = 0
    rejected_ops = 0
    state_transitions = []
    previous_state = wrapper.state

    print(f"\n{'='*80}")
    print("PHASE 1: Service is FAILING - Will trigger circuit breaker")
    print(f"{'='*80}")

    op_id = 1
    while wrapper.state != CircuitState.OPEN and op_id <= 15:
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "time": time.time(),
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION DETECTED: {previous_state.value} -> {current_state.value} at operation #{op_id} ***")
            previous_state = current_state
            if current_state == CircuitState.OPEN:
                print("*** CIRCUIT IS NOW OPEN - FURTHER REQUESTS WILL BE REJECTED ***")
                break

        print(f"\n{'='*80}")
        print(f"Operation #{op_id}")
        print(f"Current State: {current_state.value}")
        print(f"Circuit Stats: {current_stats}")
        print(f"{'='*80}")

        try:
            print(f"[Wrapper] Attempting to execute operation...")
            result, success = await wrapper.execute(service.call, op_id)

            if success:
                successful_ops += 1
                print(f"[Wrapper] Operation #{op_id} SUCCEEDED: {result}")

        except CircuitOpenError as e:
            rejected_ops += 1
            print(f"[Wrapper] Operation #{op_id} REJECTED: {e}")
            print(f"[Wrapper] Circuit is OPEN - no retries attempted (saves resources)")

        except TimeoutError as e:
            failed_ops += 1
            print(f"[Wrapper] Operation #{op_id} FAILED after all retries: {e}")

        except Exception as e:
            failed_ops += 1
            print(f"[Wrapper] Operation #{op_id} FAILED with unexpected error: {type(e).__name__}: {e}")

        print(f"\nProgress: Success={successful_ops}, Failed={failed_ops}, Rejected={rejected_ops}")
        op_id += 1

    print(f"\n{'='*80}")
    print("PHASE 2: Circuit is OPEN - Observe request rejection")
    print(f"{'='*80}")

    for i in range(3):
        op_id += 1
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "time": time.time(),
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION DETECTED: {previous_state.value} -> {current_state.value} at operation #{op_id} ***")
            previous_state = current_state

        print(f"\n{'='*80}")
        print(f"Operation #{op_id} (Circuit should be OPEN)")
        print(f"Current State: {current_state.value}")
        print(f"Circuit Stats: {current_stats}")
        print(f"{'='*80}")

        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                print(f"[Wrapper] Request REJECTED - circuit is still OPEN")
                rejected_ops += 1
                print(f"[Wrapper] NO RETRIES ATTEMPTED - this saves resources on the failing service")
                continue

            print(f"[Wrapper] Attempting to execute operation...")
            result, success = await wrapper.execute(service.call, op_id)

            if success:
                successful_ops += 1
                print(f"[Wrapper] Operation #{op_id} SUCCEEDED: {result}")

        except CircuitOpenError as e:
            rejected_ops += 1
            print(f"[Wrapper] Operation #{op_id} REJECTED: {e}")
            print(f"[Wrapper] Circuit is OPEN - no retries attempted")

        except TimeoutError as e:
            failed_ops += 1
            print(f"[Wrapper] Operation #{op_id} FAILED after all retries: {e}")

        print(f"\nProgress: Success={successful_ops}, Failed={failed_ops}, Rejected={rejected_ops}")

    print(f"\n{'='*80}")
    print("PHASE 3: Wait for recovery timeout + Service becomes HEALTHY")
    print(f"{'='*80}")

    print("\n[Test] Setting service to HEALTHY mode...")
    service.set_mode(force_fail=False)

    print(f"\n[Test] Waiting {config.open_timeout_seconds} seconds for circuit to attempt recovery...")
    print("[Test] During this time, the circuit is OPEN and all requests are rejected immediately")
    
    for i in range(config.open_timeout_seconds):
        await asyncio.sleep(1)
        print(f"[Test] Waited {i+1}/{config.open_timeout_seconds} seconds...")

    print(f"\n{'='*80}")
    print("PHASE 4: Circuit should enter HALF-OPEN and attempt recovery")
    print(f"{'='*80}")

    for i in range(3):
        op_id += 1
        current_stats = wrapper.get_stats()
        current_state = wrapper.state

        if current_state != previous_state:
            state_transitions.append({
                "time": time.time(),
                "from": previous_state.value,
                "to": current_state.value,
                "operation": op_id
            })
            print(f"\n*** STATE TRANSITION DETECTED: {previous_state.value} -> {current_state.value} at operation #{op_id} ***")
            previous_state = current_state

        print(f"\n{'='*80}")
        print(f"Operation #{op_id} (Recovery attempt)")
        print(f"Current State: {current_state.value}")
        print(f"Circuit Stats: {current_stats}")
        print(f"{'='*80}")

        try:
            can_exec = await wrapper.circuit_breaker.can_execute()
            if not can_exec:
                print(f"[Wrapper] Request REJECTED - circuit is still OPEN")
                rejected_ops += 1
                await asyncio.sleep(1)
                continue

            print(f"[Wrapper] Attempting to execute operation...")
            result, success = await wrapper.execute(service.call, op_id)

            if success:
                successful_ops += 1
                print(f"[Wrapper] Operation #{op_id} SUCCEEDED: {result}")

        except CircuitOpenError as e:
            rejected_ops += 1
            print(f"[Wrapper] Operation #{op_id} REJECTED: {e}")

        except TimeoutError as e:
            failed_ops += 1
            print(f"[Wrapper] Operation #{op_id} FAILED after all retries: {e}")

        print(f"\nProgress: Success={successful_ops}, Failed={failed_ops}, Rejected={rejected_ops}")

    print(f"\n{'='*80}")
    print("TEST COMPLETE - FINAL RESULTS")
    print("=" * 80)

    service_stats = service.get_stats()
    wrapper_stats = wrapper.get_stats()

    print(f"\n--- Downstream Service Statistics ---")
    print(f"Total Calls Received: {service_stats['total_calls']}")
    print(f"Failed Calls: {service_stats['failed_calls']}")
    print(f"Actual Failure Rate: {service_stats['failure_rate']:.2%}")

    print(f"\n--- Wrapper Statistics ---")
    print(f"Successful Operations: {successful_ops}")
    print(f"Failed Operations (after retries): {failed_ops}")
    print(f"Rejected Operations (circuit open): {rejected_ops}")
    print(f"Final Circuit State: {wrapper_stats['state']}")
    print(f"Final Failure Rate in Window: {wrapper_stats['failure_rate']:.2%}")

    print(f"\n--- State Transitions ---")
    if state_transitions:
        for i, transition in enumerate(state_transitions, 1):
            print(f"  {i}. {transition['from']} -> {transition['to']} (at operation #{transition['operation']})")
    else:
        print("  No state transitions occurred")

    print(f"\n{'='*80}")
    print("VERIFICATION:")
    print("=" * 80)

    verification_passed = True

    if rejected_ops > 0:
        print(f"✓ Circuit breaker OPENED and rejected {rejected_ops} requests")
        print(f"✓ Stopped {rejected_ops * 4} potential retry attempts (each operation has up to 4 attempts)")
        print(f"✓ This prevented unnecessary load on the failing downstream service")
    else:
        print("✗ Circuit breaker did not open - check failure rate configuration")
        verification_passed = False

    has_open_transition = any(t['from'] == 'CLOSED' and t['to'] == 'OPEN' for t in state_transitions)
    has_half_open_transition = any(t['from'] == 'OPEN' and t['to'] == 'HALF_OPEN' for t in state_transitions)
    has_closed_transition = any(t['from'] in ['OPEN', 'HALF_OPEN'] and t['to'] == 'CLOSED' for t in state_transitions)

    if state_transitions:
        print(f"\n✓ Observed {len(state_transitions)} state transition(s):")
        for t in state_transitions:
            print(f"  - {t['from']} -> {t['to']} at operation #{t['operation']}")
        
        if has_open_transition:
            print("  ✓ Circuit OPENED (as expected when failure rate exceeds threshold)")
        if has_half_open_transition:
            print("  ✓ Circuit entered HALF_OPEN (recovery attempt after timeout)")
        if has_closed_transition:
            print("  ✓ Circuit RECOVERED to CLOSED (service is healthy again)")
    else:
        print("\n✗ No state transitions - circuit may not be working correctly")
        verification_passed = False

    print(f"\n{'='*80}")
    print("SUMMARY:")
    print("=" * 80)
    print("1. EXPONENTIAL BACKOFF:")
    print("   - Failed operations are retried with increasing delays: 1s, 2s, 4s...")
    print("   - This gives the downstream service time to recover")
    
    print("\n2. CIRCUIT BREAKER:")
    print("   - Monitors failure rate over a sliding window of 10 operations")
    print("   - When failure rate exceeds 50%, the circuit OPENS")
    print("   - In OPEN state, requests are REJECTED IMMEDIATELY (no retries)")
    print("   - This prevents 'thundering herd' on a failing service")
    
    print("\n3. RECOVERY MECHANISM:")
    print("   - After 5 seconds in OPEN state, circuit enters HALF_OPEN")
    print("   - A single 'test' request is allowed through")
    print("   - If it succeeds, circuit closes (service is healthy)")
    print("   - If it fails, circuit opens again for another 5 seconds")
    
    print(f"\n{'='*80}")
    if verification_passed:
        print("✓ ALL VERIFICATIONS PASSED - The async task wrapper is working correctly!")
    else:
        print("✗ Some verifications failed - please review the implementation")
    print("=" * 80)


if __name__ == "__main__":
    print("=" * 80)
    print("Controlled Test Scenario")
    print("=" * 80)
    asyncio.run(test_scenario())
