"""paceline: rate pacing, retries and paced parallel fetching for API ingests.

Standard library only; threads, not asyncio. See README.md for usage and
docs/ARCHITECTURE.md for how the parts fit.
"""
from .gates import AdaptiveLimiter, Chain, HeaderPacer, Interval, WindowLimit, suggest_start
from .headers import header, number, retry_after
from .outcome import ERROR, OK, OTHER, THROTTLED, Outcome
from .paging import by_cursor, by_offset, by_page_number
from .parallel import fan_out
from .retry import Backoff, RetryError, RetryPolicy, TimedOut, call, poll
from .spool import Spool
from .steps import GaveUp, Steps

__version__ = "0.1.0"

__all__ = [
    "AdaptiveLimiter", "Backoff", "Chain", "ERROR", "GaveUp", "HeaderPacer", "Interval", "OK", "OTHER",
    "Outcome", "RetryError", "RetryPolicy", "Spool", "Steps", "THROTTLED", "TimedOut", "WindowLimit",
    "by_cursor", "by_offset", "by_page_number", "call", "fan_out", "header", "number", "poll",
    "retry_after", "suggest_start",
]
