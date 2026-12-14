"""One retry loop for every API, and a poll loop for things coming back.

call() runs a function through a gate, classifies what came back into an
Outcome, reports it to the gate, and tries again while the policy allows:

    result = retry.call(
        lambda: session.get(url),
        classify=lambda resp, exc: ...,   # -> Outcome, or None to re-raise exc
        gate=limiter, key="GET /items",
        policy=RetryPolicy(retries=3, backoff=Backoff(base=1, factor=2, cap=30)),
        fail=lambda resp, outcome: raise_my_error(resp),
    )

The wait before a retry is, in order: what the gate asked for (HeaderPacer on
a 429), what the server asked for (Outcome.wait, from Retry-After), and else
the policy's exponential backoff. With policy.gate_waits the gate is trusted
to hold the next call itself, so call() doesn't sleep as well.

poll() keeps asking until something answers or time runs out, backing off
between tries, for a database or service coming back after a restart.
"""
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeVar

from .outcome import ERROR, OK, THROTTLED, Outcome

log = logging.getLogger(__name__)
T = TypeVar("T")


@dataclass(frozen=True)
class Backoff:
    """delay(n) = base * factor ** (n - 1), at most cap: retry 1 waits base."""
    base: float = 1.0
    factor: float = 2.0
    cap: float = math.inf

    def delay(self, attempt: int) -> float:
        return min(self.cap, self.base * self.factor ** max(0, attempt - 1))


@dataclass(frozen=True)
class RetryPolicy:
    """retries: tries after the first. retry_on: outcome kinds worth another
    try. max_wait: a wait longer than this isn't waited out; the call gives up
    instead (None: no limit). gate_waits: the gate already holds the next call
    for the wait it returned, so don't sleep for it here too."""
    retries: int = 3
    backoff: Backoff = field(default_factory=Backoff)
    retry_on: frozenset = frozenset({THROTTLED, ERROR})
    max_wait: float | None = None
    gate_waits: bool = False


class RetryError(RuntimeError):
    """Raised when a call gives up and no fail() was given."""

    def __init__(self, outcome: Outcome, result: Any = None):
        super().__init__(f"gave up after {outcome.kind} (status {outcome.status})")
        self.outcome, self.result = outcome, result


Classify = Callable[[Any, BaseException | None], Outcome | None]


def call(fn: Callable[[], T], classify: Classify, *, gate=None, key: str = "",
         policy: RetryPolicy = RetryPolicy(), fail: Callable[[Any, Outcome], Any] | None = None,
         on_retry: Callable[[int, Outcome, float], None] | None = None,
         sleep: Callable[[float], None] | None = None, clock=time.monotonic) -> T:
    """fn() until classify() calls it OK, or the policy gives up.

    classify(result, exc) gets fn's return value, or None and the exception
    it raised; it returns an Outcome, or None to let the exception propagate
    (an error that isn't the API's, such as a bug). When the call gives up
    on an exception, the exception is raised; otherwise fail(result, outcome)
    is called, which should raise, and whatever it returns is returned.
    on_retry(attempt, outcome, wait) is called before each wait, for logging
    and counting.
    """
    attempt = 0
    while True:
        token = gate.before(key, sleep) if gate is not None else None
        started = clock()
        result, error = None, None
        try:
            result = fn()
        except Exception as exc:
            error = exc
        except BaseException:  # KeyboardInterrupt, SystemExit: hand the gate's slot back, then stop
            if gate is not None:
                gate.after(token, Outcome("other", latency=clock() - started))
            raise
        try:
            outcome = classify(result, error)
        except BaseException:
            if gate is not None:
                gate.after(token, Outcome("other", latency=clock() - started))
            raise
        if outcome is None:
            if gate is not None:
                gate.after(token, Outcome("other", latency=clock() - started))
            assert error is not None, "classify returned None for a call that didn't raise"
            raise error
        outcome.latency = clock() - started
        gate_wait = gate.after(token, outcome) if gate is not None else None
        if outcome.kind == OK:
            return result
        attempt += 1
        wait = _retry_wait(policy, attempt, outcome, gate_wait)
        if wait is None:
            return _give_up(result, error, outcome, fail)
        if on_retry is not None:
            on_retry(attempt, outcome, wait)
        if wait > 0 and not (policy.gate_waits and gate_wait is not None):
            (sleep or time.sleep)(wait)


def _retry_wait(policy: RetryPolicy, attempt: int, outcome: Outcome, gate_wait: float | None) -> float | None:
    """Seconds to wait before retry number `attempt`, or None to give up."""
    wait = gate_wait if gate_wait is not None else outcome.wait
    if wait is None:
        wait = policy.backoff.delay(attempt)
    if (outcome.kind not in policy.retry_on or attempt > policy.retries
            or (policy.max_wait is not None and wait > policy.max_wait)):
        return None
    return wait


def _give_up(result, error: BaseException | None, outcome: Outcome, fail):
    if error is not None:
        raise error
    if fail is not None:
        return fail(result, outcome)
    raise RetryError(outcome, result)


class TimedOut(RuntimeError):
    """poll() ran out of time; reason is the last try's."""

    def __init__(self, waited: float, reason: str):
        super().__init__(f"not back within {waited:.0f}s: {reason}")
        self.waited, self.reason = waited, reason


def poll(probe: Callable[[], tuple[T | None, str]], max_wait: float, *,
         backoff: Backoff = Backoff(base=1.0, factor=2.0, cap=30.0),
         on_wait: Callable[[str, float], None] | None = None,
         sleep: Callable[[float], None] | None = None, clock=time.monotonic) -> T:
    """probe() until it returns (value, _) with a value, waiting longer each
    time. probe returns (None, reason) when it's not back yet. Raises
    TimedOut, before sleeping, once the next wait would end past max_wait."""
    start, attempt = clock(), 0
    while True:
        value, reason = probe()
        if value is not None:
            return value
        attempt += 1
        delay = backoff.delay(attempt)
        waited = clock() - start
        if waited + delay > max_wait:
            raise TimedOut(max_wait, reason)
        if on_wait is not None:
            on_wait(reason, delay)
        (sleep or time.sleep)(delay)
