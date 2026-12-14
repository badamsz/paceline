"""Run the steps of a job again when something they depend on drops out.

A long ingest has steps (stage, save, rebuild) that each need a connection
to something that can restart under them: a database failing over, a pod
OOM-killed. Steps.run(what, fn) runs fn, and when it fails because that
dependency was lost (is_lost), calls recover() (reconnect, restore session
state) and runs fn again. Each step must be safe to run twice. A step that
loses the dependency max_losses times fails, in case the step itself is what
knocks it over. Steps.arun(what, fn) does the same for a coroutine.
"""
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import TypeVar

log = logging.getLogger(__name__)
T = TypeVar("T")


class GaveUp(RuntimeError):
    def __init__(self, what: str, losses: int, cause: str):
        super().__init__(f"lost the connection {losses} times while {what}; giving up (last: {cause})")
        self.what, self.losses, self.cause = what, losses, cause


def _first_line(exc: BaseException) -> str:
    return (str(exc).strip().splitlines() or [type(exc).__name__])[0]


class Steps:
    """is_lost(exc) says whether an exception means the dependency dropped
    out. broken(), when given, is checked after a step that returned: a step
    that logs its own errors and carries on is caught by the connection being
    left broken. recover() is called before each rerun; on_lost(what, cause)
    before recover, for logging. give_up(what, losses, cause) makes the
    exception raised at the limit (GaveUp by default)."""

    def __init__(self, is_lost: Callable[[BaseException], bool], recover: Callable[[], None], *,
                 broken: Callable[[], bool] | None = None, max_losses: int = 3,
                 on_lost: Callable[[str, str], None] | None = None,
                 give_up: Callable[[str, int, str], BaseException] = GaveUp):
        self.is_lost, self.recover, self.broken = is_lost, recover, broken
        self.max_losses, self.on_lost, self.give_up = max_losses, on_lost, give_up

    def run(self, what: str, fn: Callable[[], T]) -> T:
        losses = 0
        while True:
            try:
                result = fn()
                if not (self.broken is not None and self.broken()):
                    return result
                cause = "the connection broke"
            except Exception as exc:
                if not self.is_lost(exc):
                    raise
                cause = _first_line(exc)
            losses += 1
            if losses >= self.max_losses:
                raise self.give_up(what, losses, cause)
            if self.on_lost is not None:
                self.on_lost(what, cause)
            else:
                log.warning("lost the connection while %s (%s); recovering", what, cause)
            self.recover()

    async def arun(self, what: str, fn: Callable[[], Awaitable[T]]) -> T:
        """run() for coroutines: awaits fn(). recover may be a plain function
        or a coroutine function; is_lost, broken and on_lost stay plain."""
        losses = 0
        while True:
            try:
                result = await fn()
                if not (self.broken is not None and self.broken()):
                    return result
                cause = "the connection broke"
            except Exception as exc:
                if not self.is_lost(exc):
                    raise
                cause = _first_line(exc)
            losses += 1
            if losses >= self.max_losses:
                raise self.give_up(what, losses, cause)
            if self.on_lost is not None:
                self.on_lost(what, cause)
            else:
                log.warning("lost the connection while %s (%s); recovering", what, cause)
            if inspect.isawaitable(done := self.recover()):
                await done
