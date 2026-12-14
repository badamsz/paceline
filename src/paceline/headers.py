"""Reading rate-limit headers.

APIs spell these differently (X-RateLimit-Remaining, X-Ratelimit-Remaining,
RateLimit-Remaining) and HTTP clients hand headers over as plain dicts, case
and all, or as case-insensitive mappings. Everything here looks names up
without regard to case and treats an unreadable value as missing.
"""
import time
from collections.abc import Mapping
from email.utils import parsedate_to_datetime

Headers = Mapping[str, str] | None


def header(headers: Headers, name: str) -> str | None:
    """The value of a header, whatever the case of its name; None when absent."""
    if not headers:
        return None
    try:
        value = headers.get(name)
    except AttributeError:
        value = None
    if value is not None:
        return value
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def number(headers: Headers, name: str) -> int | None:
    """A header as a whole number; None when absent, blank or not a number."""
    value = header(headers, name)
    if value in (None, ""):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def retry_after(headers: Headers, now: float | None = None,
                epoch_header: str = "X-RateLimit-RetryAfter") -> float | None:
    """Seconds the server asked us to wait, or None when it didn't say.

    epoch_header names a header holding the Unix time to wait until, as
    CrowdStrike sends; it wins over Retry-After, which may be a number of
    seconds or an HTTP date (RFC 9110). Pass epoch_header=None to skip it.
    """
    now = time.time() if now is None else now
    if epoch_header:
        epoch = header(headers, epoch_header)
        if epoch:
            try:
                return max(0.0, float(epoch) - now)
            except ValueError:
                pass
    value = header(headers, "Retry-After")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - now)
    except (TypeError, ValueError, IndexError):
        return None
