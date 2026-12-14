"""Reading rate-limit headers.

APIs spell these differently (X-RateLimit-Remaining, X-Ratelimit-Remaining,
RateLimit-Remaining) and HTTP clients hand headers over as plain dicts, case
and all, or as case-insensitive mappings. Everything here looks names up
without regard to case and treats an unreadable value as missing.
"""
import re
import time
from collections.abc import Mapping
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin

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


# One link-value of a Link header (RFC 8288): <target> followed by ;-parameters,
# whose values may be quoted (and then hold commas or semicolons).
_LINK = re.compile(r'<([^>]*)>((?:\s*;\s*[^;,=\s]+\s*(?:=\s*(?:"(?:[^"\\]|\\.)*"|[^;,\s]*))?)*)')
_PARAM = re.compile(r';\s*([^;,=\s]+)\s*(?:=\s*("(?:[^"\\]|\\.)*"|[^;,\s]*))?')


def links(headers: Headers, base: str | None = None) -> dict[str, str]:
    """The Link header (RFC 8288) as {rel: url}, such as {"next": ..., "last": ...}.

    A link with several relation types ("next last") is listed under each.
    Relative URLs are resolved against base, the URL the response came from.
    The first link for a rel wins. Absent or unreadable: an empty dict.
    """
    value = header(headers, "Link")
    out: dict[str, str] = {}
    if not value:
        return out
    for match in _LINK.finditer(value):
        url = match.group(1).strip()
        for name, raw in _PARAM.findall(match.group(2)):
            if name.lower() != "rel":
                continue
            rel = raw[1:-1].replace('\\"', '"') if raw.startswith('"') else raw
            for r in rel.lower().split():
                out.setdefault(r, urljoin(base, url) if base else url)
    return out


def next_link(headers: Headers, base: str | None = None) -> str | None:
    """The URL of the rel="next" link, or None on the last page."""
    return links(headers, base).get("next")
