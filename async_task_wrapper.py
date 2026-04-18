import asyncio
import time
from enum import Enum
from collections import deque
from typing import Callable, Any, Optional, Tuple, Dict, List, Type, Set
import logging
from dataclasses import dataclass, field


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class TransitionReason(str, Enum):
    FAILURE_RATE_EXCEEDED = "failure rate exceeded threshold"
    RECOVERY_TIMEOUT_EXPIRED = "recovery timeout expired"
    RECOVERY_SUCCESSFUL = "recovery successful"
    RECOVERY_FAILED = "recovery attempt failed"


class RetryableError(Exception):
    pass


class NonRetryableError(Exception):
    pass


RETRYABLE_ERROR_TYPES: Tuple[Type[Exception], ...] = (
    TimeoutError,
    ConnectionError,
    OSError,
    asyncio.TimeoutError,
)

HTTP_RETRYABLE_STATUSES: Set[int] = {500, 502, 503, 504, 429}


class HTTPError(Exception):
    def __init__(self, status_code: int, message: str = ""):
        self.status_code = status_code
        super().__init__(f"HTTP {status_code}: {message}")


REJECT_REASON_OPEN = "circuit is OPEN"
REJECT_REASON_HALF_OPEN_LIMIT = "HALF_OPEN limit exceeded"


@dataclass
class CircuitBreakerConfig:
    window_size: int = 10
    failure_threshold: float = 0.5
    open_timeout_seconds: int = 5
    max_retries: int = 3
    base_backoff_seconds: int = 1
    retryable_errors: Tuple[Type[Exception], ...] = field(default_factory=lambda: RETRYABLE_ERROR_TYPES)
    half_open_max_concurrent: int = 1
    http_retryable_statuses: Set[int] = field(default_factory=lambda: HTTP_RETRYABLE_STATUSES.copy())

    def validate(self):
        if self.window_size < 2:
            raise ValueError(f"window_size must be at least 2, got {self.window_size}")
        if not (0.0 < self.failure_threshold <= 1.0):
            raise ValueError(f"failure_threshold must be between 0 and 1, got {self.failure_threshold}")
        if self.open_timeout_seconds < 0:
            raise ValueError(f"open_timeout_seconds must be non-negative, got {self.open_timeout_seconds}")
        if self.max_retries < 0:
            raise ValueError(f"max_retries must be non-negative, got {self.max_retries}")
        if self.base_backoff_seconds < 0:
            raise ValueError(f"base_backoff_seconds must be non-negative, got {self.base_backoff_seconds}")
        if self.half_open_max_concurrent < 1:
            raise ValueError(f"half_open_max_concurrent must be at least 1, got {self.half_open_max_concurrent}")


@dataclass
class CircuitBreakerStats:
    total_requests: int = 0
    rejected_by_circuit: int = 0
    retries_attempted: int = 0
    retries_saved: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    state_transitions: List[Dict[str, Any]] = field(default_factory=list)


class CircuitBreakerError(Exception):
    pass


class CircuitOpenError(CircuitBreakerError):
    pass


class HalfOpenLimitExceededError(CircuitBreakerError):
    pass


@dataclass
class ExecutionPermission:
    can_execute: bool
    reject_reason: Optional[str]
    acquired_half_open_slot: bool


class CircuitBreaker:
    def __init__(self, config: Optional[CircuitBreakerConfig] = None):
        self.config = config or CircuitBreakerConfig()
        self.config.validate()
        
        self._state: CircuitState = CircuitState.CLOSED
        self._failure_window: deque = deque(maxlen=self.config.window_size)
        self._open_at: float = 0.0
        self._lock: asyncio.Lock = asyncio.Lock()
        
        self._half_open_in_progress: int = 0
        
        self._stats: CircuitBreakerStats = CircuitBreakerStats()
        
        self._logger = logging.getLogger("CircuitBreaker")

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def stats(self) -> CircuitBreakerStats:
        return self._stats

    def _get_failure_rate(self) -> float:
        if len(self._failure_window) == 0:
            return 0.0
        return sum(self._failure_window) / len(self._failure_window)

    def _record_attempt(self, success: bool):
        self._failure_window.append(0 if success else 1)

    def _should_open(self) -> bool:
        if len(self._failure_window) < self.config.window_size:
            return False
        return self._get_failure_rate() > self.config.failure_threshold

    def _should_half_open(self) -> bool:
        if self._state != CircuitState.OPEN:
            return False
        return time.time() - self._open_at >= self.config.open_timeout_seconds

    def _transition(self, new_state: CircuitState, reason: TransitionReason):
        old_state = self._state
        
        if old_state == new_state:
            return
        
        self._state = new_state
        
        if new_state == CircuitState.OPEN:
            self._open_at = time.time()
        
        transition_info = {
            "from": old_state.value,
            "to": new_state.value,
            "timestamp": time.time(),
            "reason": reason.value
        }
        self._stats.state_transitions.append(transition_info)
        
        self._logger.info(
            f"State transition: {old_state.value} -> {new_state.value} (reason: {reason.value})"
        )
        
        if new_state == CircuitState.OPEN:
            self._logger.info(
                f"Circuit opened at {self._open_at}, will attempt recovery after {self.config.open_timeout_seconds}s"
            )
        elif new_state == CircuitState.HALF_OPEN:
            self._logger.info(
                f"Circuit entering HALF_OPEN state, allowing {self.config.half_open_max_concurrent} concurrent test request(s)"
            )
        elif new_state == CircuitState.CLOSED:
            self._logger.info("Circuit recovered to CLOSED state")

    async def transition(self, new_state: CircuitState, reason: TransitionReason):
        async with self._lock:
            self._transition(new_state, reason)

    async def can_execute(self) -> ExecutionPermission:
        async with self._lock:
            if self._state == CircuitState.CLOSED:
                return ExecutionPermission(
                    can_execute=True,
                    reject_reason=None,
                    acquired_half_open_slot=False
                )
            
            elif self._state == CircuitState.OPEN:
                if self._should_half_open():
                    self._transition(CircuitState.HALF_OPEN, TransitionReason.RECOVERY_TIMEOUT_EXPIRED)
                    self._half_open_in_progress = 1
                    return ExecutionPermission(
                        can_execute=True,
                        reject_reason=None,
                        acquired_half_open_slot=True
                    )
                return ExecutionPermission(
                    can_execute=False,
                    reject_reason=REJECT_REASON_OPEN,
                    acquired_half_open_slot=False
                )
            
            elif self._state == CircuitState.HALF_OPEN:
                if self._half_open_in_progress < self.config.half_open_max_concurrent:
                    self._half_open_in_progress += 1
                    return ExecutionPermission(
                        can_execute=True,
                        reject_reason=None,
                        acquired_half_open_slot=True
                    )
                return ExecutionPermission(
                    can_execute=False,
                    reject_reason=REJECT_REASON_HALF_OPEN_LIMIT,
                    acquired_half_open_slot=False
                )
            
            return ExecutionPermission(
                can_execute=True,
                reject_reason=None,
                acquired_half_open_slot=False
            )

    async def _release_half_open_slot(self):
        async with self._lock:
            if self._half_open_in_progress > 0:
                self._half_open_in_progress -= 1

    async def on_success(self):
        async with self._lock:
            self._stats.successful_requests += 1
            
            if self._state == CircuitState.HALF_OPEN:
                self._failure_window.clear()
                self._transition(CircuitState.CLOSED, TransitionReason.RECOVERY_SUCCESSFUL)
            
            self._record_attempt(success=True)

    async def on_failure(self):
        async with self._lock:
            self._stats.failed_requests += 1
            self._record_attempt(success=False)
            
            if self._state == CircuitState.HALF_OPEN:
                self._transition(CircuitState.OPEN, TransitionReason.RECOVERY_FAILED)
            elif self._state == CircuitState.CLOSED:
                if self._should_open():
                    self._transition(CircuitState.OPEN, TransitionReason.FAILURE_RATE_EXCEEDED)

    def increment_rejected(self):
        self._stats.rejected_by_circuit += 1

    def increment_retries(self, count: int = 1):
        self._stats.retries_attempted += count

    def increment_retries_saved(self, count: int = 1):
        self._stats.retries_saved += count

    def increment_total(self):
        self._stats.total_requests += 1

    def get_stats(self) -> Dict[str, Any]:
        return {
            "state": self._state.value,
            "failure_rate": self._get_failure_rate(),
            "window_size": len(self._failure_window),
            "failures_in_window": sum(self._failure_window),
            "total_requests": self._stats.total_requests,
            "rejected_by_circuit": self._stats.rejected_by_circuit,
            "retries_attempted": self._stats.retries_attempted,
            "retries_saved": self._stats.retries_saved,
            "successful_requests": self._stats.successful_requests,
            "failed_requests": self._stats.failed_requests,
            "state_transitions_count": len(self._stats.state_transitions),
            "state_transitions": self._stats.state_transitions[-5:],
        }


class AsyncTaskWrapper:
    def __init__(self, circuit_breaker: Optional[CircuitBreaker] = None, config: Optional[CircuitBreakerConfig] = None):
        self.circuit_breaker = circuit_breaker or CircuitBreaker(config)
        self.config = self.circuit_breaker.config
        self._retryable_errors = self.config.retryable_errors
        self._http_retryable_statuses = self.config.http_retryable_statuses
        
        self._logger = logging.getLogger("AsyncTaskWrapper")

    def _is_retryable(self, exception: Exception) -> bool:
        if isinstance(exception, NonRetryableError):
            return False
        
        if isinstance(exception, HTTPError):
            return exception.status_code in self._http_retryable_statuses
        
        if isinstance(exception, self._retryable_errors):
            return True
        
        return False

    async def execute(self, func: Callable[..., Any], *args, **kwargs) -> Tuple[Any, bool]:
        if not asyncio.iscoroutinefunction(func):
            raise ValueError("Function must be an async function")

        self.circuit_breaker.increment_total()

        permission = await self.circuit_breaker.can_execute()
        if not permission.can_execute:
            self.circuit_breaker.increment_rejected()
            potential_retries = self.config.max_retries + 1
            self.circuit_breaker.increment_retries_saved(potential_retries)
            
            stats = self.circuit_breaker.get_stats()
            self._logger.warning(
                f"Request rejected: {permission.reject_reason}. "
                f"Saved {potential_retries} potential calls. Stats: {stats}"
            )
            
            if permission.reject_reason == REJECT_REASON_OPEN:
                raise CircuitOpenError(f"Circuit breaker is {self.circuit_breaker.state.value}")
            else:
                raise HalfOpenLimitExceededError(permission.reject_reason)

        acquired_half_open_slot = permission.acquired_half_open_slot
        last_exception = None
        retries_made = 0
        
        try:
            for attempt in range(1, self.config.max_retries + 2):
                try:
                    self._logger.info(f"Attempt {attempt} of {self.config.max_retries + 1}")
                    result = await func(*args, **kwargs)
                    await self.circuit_breaker.on_success()
                    self._logger.info(f"Attempt {attempt} succeeded")
                    
                    if retries_made > 0:
                        self.circuit_breaker.increment_retries(retries_made)
                    
                    return result, True

                except Exception as e:
                    last_exception = e
                    self._logger.warning(f"Attempt {attempt} failed: {type(e).__name__}: {e}")

                    if not self._is_retryable(e):
                        self._logger.warning(
                            f"Error {type(e).__name__} is not retryable. "
                            f"Not retrying. (retryable errors: {[err.__name__ for err in self._retryable_errors]})"
                        )
                        await self.circuit_breaker.on_failure()
                        if retries_made > 0:
                            self.circuit_breaker.increment_retries(retries_made)
                        raise

                    if attempt <= self.config.max_retries:
                        retries_made += 1
                        backoff = self.config.base_backoff_seconds * (2 ** (attempt - 1))
                        self._logger.info(f"Retrying in {backoff}s (exponential backoff, attempt {attempt} of {self.config.max_retries})")
                        await asyncio.sleep(backoff)
                    else:
                        self._logger.error(f"All {self.config.max_retries + 1} attempts failed")
                        await self.circuit_breaker.on_failure()
                        if retries_made > 0:
                            self.circuit_breaker.increment_retries(retries_made)

            raise last_exception
        
        finally:
            if acquired_half_open_slot:
                await self.circuit_breaker._release_half_open_slot()

    def get_stats(self) -> Dict[str, Any]:
        return self.circuit_breaker.get_stats()

    @property
    def state(self) -> CircuitState:
        return self.circuit_breaker.state
