import asyncio
import time
from enum import Enum
from collections import deque
from typing import Callable, Any, Optional, Tuple, Dict
import logging
from dataclasses import dataclass


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass
class CircuitBreakerConfig:
    window_size: int = 10
    failure_threshold: float = 0.5
    open_timeout_seconds: int = 5
    max_retries: int = 3
    base_backoff_seconds: int = 1


class CircuitBreakerError(Exception):
    pass


class CircuitOpenError(CircuitBreakerError):
    pass


class CircuitBreaker:
    def __init__(self, config: Optional[CircuitBreakerConfig] = None):
        self.config = config or CircuitBreakerConfig()
        self._state: CircuitState = CircuitState.CLOSED
        self._failure_window: deque = deque(maxlen=self.config.window_size)
        self._open_at: float = 0.0
        self._lock: asyncio.Lock = asyncio.Lock()
        
        self._logger = logging.getLogger("CircuitBreaker")
        self._logger.setLevel(logging.INFO)
        handler = logging.StreamHandler()
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        self._logger.addHandler(handler)

    @property
    def state(self) -> CircuitState:
        return self._state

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

    def _transition(self, new_state: CircuitState):
        old_state = self._state
        self._state = new_state
        if new_state == CircuitState.OPEN:
            self._open_at = time.time()
        self._logger.info(f"State transition: {old_state.value} -> {new_state.value}")
        if new_state == CircuitState.OPEN:
            self._logger.info(f"Circuit opened at {self._open_at}, will attempt recovery after {self.config.open_timeout_seconds}s")

    async def transition(self, new_state: CircuitState):
        async with self._lock:
            self._transition(new_state)

    async def can_execute(self) -> bool:
        async with self._lock:
            if self._state == CircuitState.CLOSED:
                return True
            elif self._state == CircuitState.OPEN:
                if self._should_half_open():
                    self._state = CircuitState.HALF_OPEN
                    self._logger.info(f"State transition: OPEN -> HALF_OPEN (recovery attempt)")
                    return True
                return False
            elif self._state == CircuitState.HALF_OPEN:
                return True
            return True

    async def on_success(self):
        async with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._failure_window.clear()
                self._transition(CircuitState.CLOSED)
            self._record_attempt(success=True)

    async def on_failure(self):
        async with self._lock:
            self._record_attempt(success=False)
            if self._state == CircuitState.HALF_OPEN:
                self._transition(CircuitState.OPEN)
            elif self._state == CircuitState.CLOSED:
                if self._should_open():
                    self._transition(CircuitState.OPEN)

    def get_stats(self) -> Dict[str, Any]:
        return {
            "state": self._state.value,
            "failure_rate": self._get_failure_rate(),
            "window_size": len(self._failure_window),
            "failures_in_window": sum(self._failure_window),
        }


class AsyncTaskWrapper:
    def __init__(self, circuit_breaker: Optional[CircuitBreaker] = None, config: Optional[CircuitBreakerConfig] = None):
        self.circuit_breaker = circuit_breaker or CircuitBreaker(config)
        self.config = self.circuit_breaker.config
        self._logger = logging.getLogger("AsyncTaskWrapper")
        self._logger.setLevel(logging.INFO)
        if not self._logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            self._logger.addHandler(handler)

    async def execute(self, func: Callable[..., Any], *args, **kwargs) -> Tuple[Any, bool]:
        if not asyncio.iscoroutinefunction(func):
            raise ValueError("Function must be an async function")

        if not await self.circuit_breaker.can_execute():
            stats = self.circuit_breaker.get_stats()
            self._logger.warning(f"Circuit is OPEN, rejecting request. Stats: {stats}")
            raise CircuitOpenError(f"Circuit breaker is {self.circuit_breaker.state.value}")

        last_exception = None
        for attempt in range(self.config.max_retries + 1):
            try:
                self._logger.info(f"Attempt {attempt + 1}/{self.config.max_retries + 1}")
                result = await func(*args, **kwargs)
                await self.circuit_breaker.on_success()
                self._logger.info(f"Attempt {attempt + 1} succeeded")
                return result, True

            except Exception as e:
                last_exception = e
                self._logger.warning(f"Attempt {attempt + 1} failed: {e}")

                if attempt < self.config.max_retries:
                    backoff = self.config.base_backoff_seconds * (2 ** attempt)
                    self._logger.info(f"Retrying in {backoff}s (exponential backoff)")
                    await asyncio.sleep(backoff)
                else:
                    self._logger.error(f"All {self.config.max_retries + 1} attempts failed")
                    await self.circuit_breaker.on_failure()

        raise last_exception

    def get_stats(self) -> Dict[str, Any]:
        return self.circuit_breaker.get_stats()

    @property
    def state(self) -> CircuitState:
        return self.circuit_breaker.state
