"""Pagers: turn a fetch-one-page function into a stream of pages.

Pair them with retry.call inside fetch, and with parallel.fan_out to read
several streams at once (one stream per work item).
"""
from collections.abc import Callable, Iterator
from typing import Any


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
