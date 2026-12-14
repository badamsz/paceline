"""What one call came to, as the gates and the retry loop see it."""
from collections.abc import Mapping
from dataclasses import dataclass

OK = "ok"                # the call did what was asked
THROTTLED = "throttled"  # the server said slow down (HTTP 429)
ERROR = "error"          # the server or the network failed (5xx, a reset): may be load
OTHER = "other"          # a refusal that says nothing about load (400, 403, 404)
KINDS = (OK, THROTTLED, ERROR, OTHER)


@dataclass
class Outcome:
    """kind is one of KINDS. wait is how long the server asked us to hold off,
    when it said; latency is filled in by retry.call. items, when known, is how
    many records an OK call returned, so AdaptiveLimiter compares latency only
    between calls of a similar size."""
    kind: str
    status: int | None = None
    headers: Mapping[str, str] | None = None
    wait: float | None = None
    items: int | None = None
    latency: float = 0.0

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ValueError(f"unknown outcome {self.kind!r}; expected one of {KINDS}")

    @property
    def ok(self) -> bool:
        return self.kind == OK
