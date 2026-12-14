"""Pagers: turn a fetch-one-page function into a stream of pages.

Pair them with retry.call inside fetch, and with parallel.fan_out to read
several streams at once (one stream per work item).
"""
from collections.abc import Callable, Iterator, Mapping
from typing import Any

from .headers import next_link


def by_cursor(fetch: Callable[[Any], tuple[list, Any]], first: Any = None) -> Iterator[list]:
    """fetch(cursor) -> (items, next_cursor), starting from `first` (None for
    the first page). Stops at an empty page or when there's no next cursor.
    Empty pages aren't yielded."""
    cursor = first
    while True:
        items, cursor = fetch(cursor)
        if items:
            yield items
        if not cursor or not items:
            return


def by_page_number(fetch: Callable[[int], list], per_page: int, *, start: int = 1,
                   max_pages: int | None = None) -> Iterator[list]:
    """fetch(page) -> items, for APIs that number their pages. A short page
    is the last one; max_pages caps the run (a safety net against an API that
    keeps returning full pages)."""
    page = start
    while True:
        items = fetch(page) or []
        if items:
            yield items
        if len(items) < per_page or (max_pages is not None and page - start + 1 >= max_pages):
            return
        page += 1


def by_offset(fetch: Callable[[int], tuple[list, int | None]], *, start: int = 0) -> Iterator[list]:
    """fetch(offset) -> (items, total or None), for offset/limit APIs. Stops at
    an empty page or once offset reaches total."""
    offset = start
    while True:
        items, total = fetch(offset)
        if items:
            yield items
        offset += len(items)
        if not items or (total is not None and offset >= total):
            return


def by_link(fetch: Callable[[str], tuple[list, Mapping[str, str] | None]], first: str, *,
            max_pages: int | None = None) -> Iterator[list]:
    """fetch(url) -> (items, response headers), for APIs that put the next
    page's URL in a Link header (rel="next"), as GitHub, GitLab and many REST
    APIs do. Starts at `first`; relative next URLs are resolved against the
    page they came from. Stops when there's no next link, at an empty page,
    if a next link points back at a page already read, or after max_pages.

    For a next URL in the response body instead (an OData @odata.nextLink, a
    HAL _links.next), use by_cursor with the URL as the cursor.
    """
    url, seen = first, set()
    while url and url not in seen:
        seen.add(url)
        items, headers = fetch(url)
        if items:
            yield items
        if not items or (max_pages is not None and len(seen) >= max_pages):
            return
        url = next_link(headers, url)
