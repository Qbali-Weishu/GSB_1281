import asyncio
from async_task_wrapper import (
    AsyncTaskWrapper,
    CircuitBreaker,
    CircuitBreakerConfig,
    CircuitState,
    CircuitOpenError,
    HalfOpenLimitExceededError,
    NonRetryableError,
    HTTPError,
    TransitionReason,
)


async def test_complete_flow():
    print("\n" + "=" * 80)
    print("Test 1: Complete Flow - Circuit Open/Half-Open/Closed")
    print("=" * 80)
    print("\nThis test verifies:")
    print("  - Circuit opens when failure rate exceeds threshold")
    print("  - Requests are rejected immediately in OPEN state")
    print("  - Circuit enters HALF_OPEN after timeout")
    print("  - Circuit closes when service recovers")
    print("-" * 80)

    config = CircuitBreakerConfig(
        window_size=3,
        failure_threshold=0.5,
        open_timeout_seconds=2,
        max_retries=1,
        base_backoff_seconds=0.05,
        half_open_max_concurrent=1,
    )

    wrapper = AsyncTaskWrapper(config=config)

    service_healthy = False
    call_count = 0

    async def flaky_service(op_id: int):
        nonlocal call_count
        call_count += 1
        if not service_healthy:
            await asyncio.sleep(0.05)
            raise TimeoutError(f"Service timeout")
        return f"Success #{op_id}"

    print("\n[Phase 1] Service is UNHEALTHY - Circuit should OPEN")
    print(f"Config: window={config.window_size}, threshold={config.failure_threshold:.0%}")
    
    for i in range(1, 10):
        print(f"\nOperation #{i}:")
        try:
            result, success = await wrapper.execute(flaky_service, i)
            print(f"  Result: SUCCESS - {result}")
        except CircuitOpenError:
            print(f"  Result: REJECTED (Circuit is OPEN)")
            stats = wrapper.get_stats()
            print(f"  Stats: total={stats['total_requests']}, rejected={stats['rejected_by_circuit']}, retries_saved={stats['retries_saved']}")
            if wrapper.state == CircuitState.OPEN:
                print(f"\n*** Circuit OPENED at operation #{i} ***")
                print(f"*** Actual service calls: {call_count} ***")
                print(f"*** Without circuit breaker: ~{stats['total_requests'] * (config.max_retries + 1)} calls ***")
                break
        except HalfOpenLimitExceededError:
            print(f"  Result: REJECTED (HALF_OPEN limit exceeded)")
        except TimeoutError:
            print(f"  Result: FAILED (after retries)")
        except Exception as e:
            print(f"  Result: FAILED: {type(e).__name__}: {e}")

    print("\n[Phase 2] Circuit is OPEN - Requests are rejected immediately")
    print("-" * 80)
    
    for i in range(3):
        op_id = 10 + i
        print(f"\nOperation #{op_id}:")
        try:
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  Result: SUCCESS")
        except CircuitOpenError:
            print(f"  Result: REJECTED")
            print(f"  Note: No calls made to downstream service! (Total service calls: {call_count})")

    stats = wrapper.get_stats()
    print(f"\nStats after rejection phase:")
    print(f"  Total requests: {stats['total_requests']}")
    print(f"  Rejected by circuit: {stats['rejected_by_circuit']}")
    print(f"  Retries saved: {stats['retries_saved']}")
    print(f"  Actual service calls: {call_count}")

    print("\n[Phase 3] Service becomes HEALTHY + Wait for recovery")
    print("-" * 80)
    
    service_healthy = True
    print(f"\nService is now HEALTHY")
    print(f"Waiting {config.open_timeout_seconds} seconds for circuit recovery...")
    
    for i in range(config.open_timeout_seconds):
        await asyncio.sleep(1)
        print(f"  Waited {i+1}s...")

    print("\n[Phase 4] Circuit should recover to CLOSED")
    print("-" * 80)
    
    for i in range(3):
        op_id = 13 + i
        print(f"\nOperation #{op_id}:")
        print(f"  Current state: {wrapper.state.value}")
        try:
            result, success = await wrapper.execute(flaky_service, op_id)
            print(f"  Result: SUCCESS - {result}")
            print(f"  New state: {wrapper.state.value}")
        except CircuitOpenError:
            print(f"  Result: REJECTED")
        except HalfOpenLimitExceededError:
            print(f"  Result: REJECTED (HALF_OPEN limit exceeded)")
        except Exception as e:
            print(f"  Result: FAILED: {e}")

    stats = wrapper.get_stats()
    print(f"\n=== Final Statistics ===")
    print(f"Total requests: {stats['total_requests']}")
    print(f"Successful: {stats['successful_requests']}")
    print(f"Failed: {stats['failed_requests']}")
    print(f"Rejected by circuit: {stats['rejected_by_circuit']}")
    print(f"Retries attempted: {stats['retries_attempted']}")
    print(f"Retries saved: {stats['retries_saved']}")
    print(f"State transitions: {stats['state_transitions_count']}")
    
    print(f"\n=== State Transitions ===")
    for t in stats['state_transitions']:
        print(f"  {t['from']} -> {t['to']} (reason: {t['reason']})")

    print(f"\n=== Service Calls ===")
    print(f"Actual downstream calls: {call_count}")
    print(f"Without circuit breaker: ~{stats['total_requests'] * (config.max_retries + 1)} calls")
    print(f"Saved: {stats['retries_saved']} calls")


async def test_error_classification():
    print("\n" + "=" * 80)
    print("Test 2: Error Classification - Only retryable errors are retried")
    print("=" * 80)
    print("\nThis test verifies:")
    print("  - NonRetryableError is NOT retried")
    print("  - HTTP 4xx errors (400, 401, 404) are NOT retried")
    print("  - HTTP 5xx retryable errors (500, 502, 503, 504, 429) ARE retried")
    print("  - TimeoutError IS retried")
    print("-" * 80)

    config = CircuitBreakerConfig(
        window_size=10,
        failure_threshold=0.5,
        open_timeout_seconds=5,
        max_retries=2,
        base_backoff_seconds=0.01,
    )

    test_cases = [
        ("NonRetryableError", lambda op_id: NonRetryableError("test"), False),
        ("HTTP 400 Bad Request", lambda op_id: HTTPError(400, "Bad Request"), False),
        ("HTTP 404 Not Found", lambda op_id: HTTPError(404, "Not Found"), False),
        ("HTTP 401 Unauthorized", lambda op_id: HTTPError(401, "Unauthorized"), False),
        ("HTTP 500 Internal Server Error", lambda op_id: HTTPError(500, "Internal Server Error"), True),
        ("HTTP 503 Service Unavailable", lambda op_id: HTTPError(503, "Service Unavailable"), True),
        ("HTTP 502 Bad Gateway", lambda op_id: HTTPError(502, "Bad Gateway"), True),
        ("HTTP 429 Too Many Requests", lambda op_id: HTTPError(429, "Too Many Requests"), True),
        ("TimeoutError", lambda op_id: TimeoutError("timeout"), True),
    ]

    for name, exception_factory, should_retry in test_cases:
        wrapper = AsyncTaskWrapper(config=config)
        
        async def raise_error(op_id):
            raise exception_factory(op_id)
        
        print(f"\nTesting: {name}")
        print(f"  Should retry: {'YES' if should_retry else 'NO'}")
        
        initial_stats = wrapper.get_stats()
        try:
            await wrapper.execute(raise_error, 1)
        except Exception as e:
            print(f"  Exception: {type(e).__name__}: {e}")
        
        final_stats = wrapper.get_stats()
        retries_made = final_stats['retries_attempted'] - initial_stats['retries_attempted']
        
        if should_retry:
            if retries_made == config.max_retries:
                print(f"  ✓ Retried {retries_made} times as expected")
            else:
                print(f"  ✗ Expected {config.max_retries} retries, got {retries_made}")
        else:
            if retries_made == 0:
                print(f"  ✓ No retries made as expected")
            else:
                print(f"  ✗ Expected 0 retries, got {retries_made}")


async def test_custom_http_retryable_statuses():
    print("\n" + "=" * 80)
    print("Test 2b: Custom HTTP Retryable Statuses")
    print("=" * 80)
    print("\nThis test verifies:")
    print("  - Users can customize which HTTP status codes are retryable")
    print("-" * 80)

    custom_statuses = {500, 503}
    
    config = CircuitBreakerConfig(
        window_size=10,
        failure_threshold=0.5,
        max_retries=2,
        base_backoff_seconds=0.01,
        http_retryable_statuses=custom_statuses,
    )

    print(f"\nCustom retryable statuses: {custom_statuses}")
    
    test_cases = [
        ("HTTP 500 (in custom set)", 500, True),
        ("HTTP 503 (in custom set)", 503, True),
        ("HTTP 502 (NOT in custom set)", 502, False),
        ("HTTP 429 (NOT in custom set)", 429, False),
    ]

    for name, status_code, should_retry in test_cases:
        wrapper = AsyncTaskWrapper(config=config)
        
        async def raise_error(op_id):
            raise HTTPError(status_code, f"HTTP {status_code}")
        
        print(f"\nTesting: {name}")
        
        initial_stats = wrapper.get_stats()
        try:
            await wrapper.execute(raise_error, 1)
        except Exception as e:
            print(f"  Exception: {type(e).__name__}: {e}")
        
        final_stats = wrapper.get_stats()
        retries_made = final_stats['retries_attempted'] - initial_stats['retries_attempted']
        
        if should_retry:
            if retries_made == config.max_retries:
                print(f"  ✓ Retried {retries_made} times as expected")
            else:
                print(f"  ✗ Expected {config.max_retries} retries, got {retries_made}")
        else:
            if retries_made == 0:
                print(f"  ✓ No retries made as expected (not in custom set)")
            else:
                print(f"  ✗ Expected 0 retries, got {retries_made}")


async def test_half_open_concurrency_limit():
    print("\n" + "=" * 80)
    print("Test 3: Half-Open Concurrency Limit")
    print("=" * 80)
    print("\nThis test verifies:")
    print("  - In HALF_OPEN state, only N concurrent requests are allowed")
    print("  - Uses ExecutionPermission.acquired_half_open_slot to track slots")
    print("  - Other requests are rejected with HalfOpenLimitExceededError")
    print("-" * 80)

    config = CircuitBreakerConfig(
        window_size=3,
        failure_threshold=0.5,
        open_timeout_seconds=1,
        max_retries=0,
        base_backoff_seconds=0.1,
        half_open_max_concurrent=1,
    )

    wrapper = AsyncTaskWrapper(config=config)

    service_healthy = False

    async def slow_service(op_id: int):
        nonlocal service_healthy
        if not service_healthy:
            raise TimeoutError("Service down")
        
        await asyncio.sleep(0.5)
        return f"Success #{op_id}"

    print("\n[Step 1] Trigger circuit to OPEN")
    for i in range(5):
        try:
            await wrapper.execute(slow_service, i)
        except Exception:
            pass
        if wrapper.state == CircuitState.OPEN:
            print(f"  Circuit is OPEN after {i+1} operations")
            break

    print("\n[Step 2] Make service healthy and wait for recovery")
    service_healthy = True
    await asyncio.sleep(1.1)

    print("\n[Step 3] Send concurrent requests during HALF_OPEN")
    print("  Only 1 request should be allowed, others rejected")

    async def try_operation(op_id: int):
        try:
            result, _ = await wrapper.execute(slow_service, op_id)
            return (op_id, "SUCCESS", result)
        except CircuitOpenError:
            return (op_id, "REJECTED_OPEN", None)
        except HalfOpenLimitExceededError:
            return (op_id, "REJECTED_HALF_OPEN_LIMIT", None)
        except Exception as e:
            return (op_id, f"FAILED: {type(e).__name__}", None)

    results = await asyncio.gather(
        try_operation(100),
        try_operation(101),
        try_operation(102),
    )

    print(f"\nResults:")
    for op_id, status, result in results:
        print(f"  Operation #{op_id}: {status}")

    rejected_count = sum(1 for _, status, _ in results if "REJECTED" in status)
    success_count = sum(1 for _, status, _ in results if status == "SUCCESS")

    print(f"\nSummary:")
    print(f"  Success: {success_count}")
    print(f"  Rejected: {rejected_count}")
    
    if success_count <= config.half_open_max_concurrent:
        print(f"  ✓ Only {success_count} request(s) allowed in HALF_OPEN (expected <= {config.half_open_max_concurrent})")
    else:
        print(f"  ✗ Too many requests allowed in HALF_OPEN")


async def test_config_validation():
    print("\n" + "=" * 80)
    print("Test 4: Configuration Validation")
    print("=" * 80)
    print("\nThis test verifies:")
    print("  - Invalid configurations raise ValueError")
    print("  - Valid configurations pass validation")
    print("-" * 80)

    invalid_configs = [
        ("window_size=1", {"window_size": 1}),
        ("window_size=0", {"window_size": 0}),
        ("failure_threshold=0", {"failure_threshold": 0.0}),
        ("failure_threshold=1.1", {"failure_threshold": 1.1}),
        ("max_retries=-1", {"max_retries": -1}),
        ("half_open_max_concurrent=0", {"half_open_max_concurrent": 0}),
    ]

    for name, params in invalid_configs:
        print(f"\nTesting invalid config: {name}")
        try:
            config = CircuitBreakerConfig(**params)
            config.validate()
            print(f"  ✗ Should have raised ValueError")
        except ValueError as e:
            print(f"  ✓ Correctly raised ValueError: {e}")

    print("\nTesting valid configs:")
    valid_configs = [
        ("default", {}),
        ("window_size=2", {"window_size": 2}),
        ("failure_threshold=0.1", {"failure_threshold": 0.1}),
        ("failure_threshold=1.0", {"failure_threshold": 1.0}),
        ("custom http_retryable_statuses", {"http_retryable_statuses": {500, 503}}),
    ]
    
    for name, params in valid_configs:
        try:
            config = CircuitBreakerConfig(**params)
            config.validate()
            print(f"  ✓ {name}: valid")
        except ValueError as e:
            print(f"  ✗ {name}: should be valid, got error: {e}")


async def main():
    print("=" * 80)
    print("Enhanced Async Task Wrapper - Comprehensive Test Suite")
    print("=" * 80)
    print(f"\nTransitionReason enum values:")
    for reason in TransitionReason:
        print(f"  - {reason.name}: '{reason.value}'")
    
    print(f"\nDefault HTTP retryable statuses: {HTTPError.__module__}")
    from async_task_wrapper import HTTP_RETRYABLE_STATUSES
    print(f"Default HTTP retryable statuses: {HTTP_RETRYABLE_STATUSES}")
    
    await test_complete_flow()
    await test_error_classification()
    await test_custom_http_retryable_statuses()
    await test_half_open_concurrency_limit()
    await test_config_validation()
    
    print("\n" + "=" * 80)
    print("ALL TESTS COMPLETED")
    print("=" * 80)


if __name__ == "__main__":
    asyncio.run(main())
