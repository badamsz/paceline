"""paceline: rate pacing, retries and paced parallel fetching for API ingests.

Standard library only; threads, not asyncio. See README.md for usage and
docs/ARCHITECTURE.md for how the parts fit. paceline.aio has the asyncio
versions of call, poll, fan_out, drain and the pagers.
"""
from . import aio
from .gates import AdaptiveLimiter, Chain, HeaderPacer, Interval, WindowLimit, suggest_start
from .headers import header, links, next_link, number, retry_after
from .outcome import ERROR, OK, OTHER, THROTTLED, Outcome
from .paging import by_cursor, by_link, by_offset, by_page_number
from .parallel import drain, fan_out
from .retry import Backoff, RetryError, RetryPolicy, TimedOut, call, poll
from .spool import Spool
from .steps import GaveUp, Steps

__version__ = "0.2.0"

__all__ = [
    "AdaptiveLimiter", "Backoff", "aio", "Chain", "ERROR", "GaveUp", "HeaderPacer", "Interval", "OK", "OTHER",
    "Outcome", "RetryError", "RetryPolicy", "Spool", "Steps", "THROTTLED", "TimedOut", "WindowLimit",
    "by_cursor", "by_link", "by_offset", "by_page_number", "call", "drain", "fan_out", "header", "links",
    "next_link", "number", "poll",
    "retry_after", "suggest_start",
]
