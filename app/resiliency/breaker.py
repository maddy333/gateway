import time
import logging
import asyncio
from enum import Enum
from typing import Optional

logger = logging.getLogger(__name__)

class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_rate_threshold: float = 0.5,
        recovery_timeout_seconds: float = 10.0,
        consecutive_failures_limit: int = 3,
        min_requests_to_trip: int = 5
    ):
        self.name = name
        self.failure_rate_threshold = failure_rate_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.consecutive_failures_limit = consecutive_failures_limit
        self.min_requests_to_trip = min_requests_to_trip

        self.state = CircuitState.CLOSED
        self.last_state_change = time.time()
        self.lock = asyncio.Lock()

        # Stats
        self.consecutive_failures = 0
        self.total_requests = 0
        self.failed_requests = 0
        self.success_count = 0  # Consecutive successes in Half-Open

    async def allow_request(self) -> bool:
        """
        Determines if a request is allowed to pass.
        If state is OPEN and recovery timeout has passed, it transitions to HALF_OPEN.
        """
        async with self.lock:
            now = time.time()
            if self.state == CircuitState.OPEN:
                elapsed = now - self.last_state_change
                if elapsed >= self.recovery_timeout_seconds:
                    logger.warning(
                        f"[{self.name}] Recovery cooldown of {self.recovery_timeout_seconds}s expired. "
                        f"Transitioning from OPEN to HALF_OPEN."
                    )
                    self._transition_to(CircuitState.HALF_OPEN)
                    return True
                return False
            return True

    async def record_success(self) -> None:
        """
        Records a successful request. 
        If in HALF_OPEN, transitions to CLOSED after 3 consecutive successes.
        """
        async with self.lock:
            self.total_requests += 1
            self.consecutive_failures = 0
            
            if self.state == CircuitState.HALF_OPEN:
                self.success_count += 1
                logger.info(f"[{self.name}] Success in HALF_OPEN. Success trial count: {self.success_count}/3")
                if self.success_count >= 3:
                    logger.info(f"[{self.name}] 3 consecutive successful requests. Closing circuit.")
                    self._transition_to(CircuitState.CLOSED)
            elif self.state == CircuitState.CLOSED:
                # Reset counters periodically to avoid stale history accumulation
                if self.total_requests > 100:
                    self._reset_counters()

    async def record_failure(self, reason: str = "") -> None:
        """
        Records a failed request.
        If in CLOSED, checks thresholds (consecutive failures or rate) to trip to OPEN.
        If in HALF_OPEN, immediately trips back to OPEN.
        """
        async with self.lock:
            self.total_requests += 1
            self.failed_requests += 1
            self.consecutive_failures += 1
            logger.warning(
                f"[{self.name}] Request failure recorded ({reason}). "
                f"Consecutive failures: {self.consecutive_failures}, Total: {self.total_requests}, Failed: {self.failed_requests}"
            )

            if self.state == CircuitState.HALF_OPEN:
                logger.warning(f"[{self.name}] Failure during HALF_OPEN. Tripping back to OPEN.")
                self._transition_to(CircuitState.OPEN)
            elif self.state == CircuitState.CLOSED:
                if self.consecutive_failures >= self.consecutive_failures_limit:
                    logger.warning(f"[{self.name}] Tripping circuit to OPEN (consecutive failures limit reached).")
                    self._transition_to(CircuitState.OPEN)
                elif self.total_requests >= self.min_requests_to_trip:
                    fail_rate = self.failed_requests / self.total_requests
                    if fail_rate >= self.failure_rate_threshold:
                        logger.warning(
                            f"[{self.name}] Tripping circuit to OPEN (failure rate {fail_rate:.2%} "
                            f">= threshold {self.failure_rate_threshold:.2%})."
                        )
                        self._transition_to(CircuitState.OPEN)

    def _transition_to(self, new_state: CircuitState) -> None:
        logger.info(f"[{self.name}] State transition: {self.state} -> {new_state}")
        self.state = new_state
        self.last_state_change = time.time()
        self._reset_counters()

    def _reset_counters(self) -> None:
        self.consecutive_failures = 0
        self.total_requests = 0
        self.failed_requests = 0
        self.success_count = 0
        
    async def get_status(self) -> dict:
        """Returns the current state and metrics of the circuit breaker."""
        async with self.lock:
            return {
                "name": self.name,
                "state": self.state.value,
                "consecutive_failures": self.consecutive_failures,
                "total_requests": self.total_requests,
                "failed_requests": self.failed_requests,
                "success_count": self.success_count,
                "last_state_change": self.last_state_change
            }
