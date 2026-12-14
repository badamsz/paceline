"""asyncio versions of the retry loop, the parallel runners and the pagers.

For clients that are async (httpx.AsyncClient, aiohttp, asyncpg). The gates,
Outcome, classify, Spool and the header helpers are shared with the threaded
API; only the parts that wait differ:

    limiter = paceline.AdaptiveLimiter("items", start=4, maximum=16)
    resp = await aio.call(lambda: client.get(url), classify, gate=limiter)

    async for page in aio.fan_out(windows, read_window, workers=16, allowed=lambda: limiter.current):
        await save(page)

Gates are awaited through gate_before(): a gate with abefore() (all of
paceline's) waits on the event loop; any other gate's before() runs in a
worker thread, so a home-made blocking gate still works. A gate's state is
guarded by a threading lock held only for a moment, so one gate can serve
threaded and async callers at once.

Everything runs on one event loop. fan_out() and drain() start tasks, not
threads: run() must await its I/O, or it holds up every other worker.
Leaving an `async for` over fan_out() early doesn't close it until it is
garbage collected; wrap it in contextlib.aclosing() to stop the workers at
once.
"""
import asyncio
import inspect
import time
from collections import deque
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import Any, TypeVar

from .headers import next_link
from .outcome import OK, Outcome
from .retry import Backoff, Classify, RetryPolicy, TimedOut, _give_up, _retry_wait

T = TypeVar("T")
ASleep = Callable[[float], Awaitable] | None
_END = object()


def _asleep(sleep: ASleep) -> Callable[[float], Awaitable]:
    # Looked up at call time, so a test that patches asyncio.sleep reaches it.
    return sleep or asyncio.sleep


async def _maybe_await(value):
    return await value if inspect.isawaitable(value) else value


async def gate_before(gate, key: str = "", sleep: ASleep = None):
    """gate.abefore(key, sleep) when the gate has it, else gate.before(key) in
    a worker thread. Returns the gate's token for after()."""
    abefore = getattr(gate, "abefore", None)
    if abefore is not None:
        return await abefore(key, sleep)
    return await asyncio.to_thread(gate.before, key, None)


# -- retry ------------------------------------------------------------------------------

async def call(fn: Callable[[], Awaitable[T]], classify: Classify, *, gate=None, key: str = "",
               policy: RetryPolicy = RetryPolicy(), fail: Callable[[Any, Outcome], Any] | None = None,
               on_retry: Callable[[int, Outcome, float], None] | None = None,
               sleep: ASleep = None, clock=time.monotonic) -> T:
    """retry.call() for coroutines: await fn() until classify() calls it OK,
    or the policy gives up. Same rules and waits as retry.call; fail() may be
    a plain function or a coroutine function."""
    attempt = 0
    while True:
        token = await gate_before(gate, key, sleep) if gate is not None else None
        started = clock()
        result, error = None, None
        try:
            result = await fn()
        except Exception as exc:
            error = exc
        except BaseException:  # cancelled, KeyboardInterrupt: hand the gate's slot back, then stop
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
            return await _maybe_await(_give_up(result, error, outcome, fail))
        if on_retry is not None:
            on_retry(attempt, outcome, wait)
        if wait > 0 and not (policy.gate_waits and gate_wait is not None):
            await _asleep(sleep)(wait)


async def poll(probe: Callable[[], Awaitable[tuple[T | None, str]]], max_wait: float, *,
               backoff: Backoff = Backoff(base=1.0, factor=2.0, cap=30.0),
               on_wait: Callable[[str, float], None] | None = None,
               sleep: ASleep = None, clock=time.monotonic) -> T:
    """retry.poll() for coroutines: await probe() until it returns a value."""
    start, attempt = clock(), 0
    while True:
        value, reason = await probe()
        if value is not None:
            return value
        attempt += 1
        delay = backoff.delay(attempt)
        if clock() - start + delay > max_wait:
            raise TimedOut(max_wait, reason)
        if on_wait is not None:
            on_wait(reason, delay)
        await _asleep(sleep)(delay)


# -- parallel ---------------------------------------------------------------------------

AEmit = Callable[[Any], Awaitable[bool]]


async def fan_out(items: Iterable, run: Callable[[Any, AEmit], Awaitable[Iterable | None]], *, workers: int,
                  allowed: Callable[[], int] | None = None, on_idle: Callable[[], None] | None = None,
                  idle_every: float = 5.0, buffer: int = 1, poll: float = 0.05) -> AsyncIterator:
    """parallel.fan_out() on tasks: yield everything run() emits for the items.

    `await run(item, emit)` does one item; `await emit(value)` hands a result
    over and returns False once the fan-out is stopping. run returns None when
    the item is done, or items to do instead. workers tasks are started;
    allowed() caps how many run at once. The first exception in run() cancels
    the rest and is raised from the `async for`.
    """
    work = deque(items)
    if not work:
        return
    out: asyncio.Queue = asyncio.Queue(maxsize=max(1, buffer))
    stop = asyncio.Event()
    state = {"open": len(work), "active": 0}

    async def emit(value) -> bool:
        if stop.is_set():
            return False
        await out.put(("item", value))
        return not stop.is_set()

    async def take():
        while not stop.is_set():
            if state["open"] == 0:
                return _END
            room = allowed() if allowed is not None else workers
            if state["active"] < room and work:
                state["active"] += 1
                return work.popleft()
            await asyncio.sleep(poll)
        return _END

    async def worker():
        while (item := await take()) is not _END:
            try:
                more = await run(item, emit)
                more = list(more) if more is not None else []
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                stop.set()
                await out.put(("error", exc))
                return
            if stop.is_set():
                return
            state["active"] -= 1
            work.extend(more)
            state["open"] += len(more) - 1
            if state["open"] == 0:
                await out.put(("done", None))

    tasks = [asyncio.create_task(worker()) for _ in range(max(1, workers))]
    try:
        while True:
            try:
                kind, value = await asyncio.wait_for(out.get(), idle_every)
            except TimeoutError:
                if on_idle is not None:
                    on_idle()
                continue
            if kind == "item":
                yield value
            elif kind == "error":
                raise value
            else:
                return
    finally:
        stop.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def drain(items: Iterable | AsyncIterable, run: Callable[[Any, int], Awaitable[Any]], *, workers: int,
                backlog: int | None = None, after_each: Callable[[], Any] | None = None) -> int:
    """parallel.drain() on tasks: await run(item, slot) for every item; return
    how many ran. items may be a plain or an async iterable and is read
    lazily; slot is the worker's number, 0 to workers - 1, kept for its
    life. backlog bounds the items read and not yet finished (default
    workers * 2). after_each() may be a plain function or a coroutine
    function. The first exception stops the reading and is raised once the
    items already running finish."""
    workers = max(1, workers)
    backlog = max(workers, backlog if backlog is not None else workers * 2)
    work: asyncio.Queue = asyncio.Queue(maxsize=max(1, backlog - workers))
    stop = asyncio.Event()
    failed: list[BaseException] = []
    done = 0

    async def worker(slot: int):
        nonlocal done
        while True:
            item = await work.get()
            if item is _END:
                return
            if stop.is_set():
                continue  # drop what was queued before the failure
            try:
                await run(item, slot)
                done += 1
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                failed.append(exc)
                stop.set()

    async def feed():
        if isinstance(items, AsyncIterable):
            async for item in items:
                yield item
        else:
            for item in items:
                yield item

    tasks = [asyncio.create_task(worker(i)) for i in range(workers)]
    try:
        async for item in feed():
            if stop.is_set():
                break
            await work.put(item)
            if after_each is not None:
                await _maybe_await(after_each())
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    except BaseException as exc:
        failed.insert(0, exc)
        stop.set()
    for _ in tasks:
        await work.put(_END)
    await asyncio.gather(*tasks)
    if failed:
        raise failed[0]
    return done


# -- paging -----------------------------------------------------------------------------

async def by_cursor(fetch: Callable[[Any], Awaitable[tuple[list, Any]]], first: Any = None) -> AsyncIterator[list]:
    """paging.by_cursor() with `await fetch(cursor)`."""
    cursor = first
    while True:
        items, cursor = await fetch(cursor)
        if items:
            yield items
        if not cursor or not items:
            return


async def by_page_number(fetch: Callable[[int], Awaitable[list]], per_page: int, *, start: int = 1,
                         max_pages: int | None = None) -> AsyncIterator[list]:
    """paging.by_page_number() with `await fetch(page)`."""
    page = start
    while True:
        items = await fetch(page) or []
        if items:
            yield items
        if len(items) < per_page or (max_pages is not None and page - start + 1 >= max_pages):
            return
        page += 1


async def by_offset(fetch: Callable[[int], Awaitable[tuple[list, int | None]]], *,
                    start: int = 0) -> AsyncIterator[list]:
    """paging.by_offset() with `await fetch(offset)`."""
    offset = start
    while True:
        items, total = await fetch(offset)
        if items:
            yield items
        offset += len(items)
        if not items or (total is not None and offset >= total):
            return


async def by_link(fetch: Callable[[str], Awaitable[tuple[list, Mapping[str, str] | None]]], first: str, *,
                  max_pages: int | None = None) -> AsyncIterator[list]:
    """paging.by_link() with `await fetch(url)`."""
    url, seen = first, set()
    while url and url not in seen:
        seen.add(url)
        items, headers = await fetch(url)
        if items:
            yield items
        if not items or (max_pages is not None and len(seen) >= max_pages):
            return
        url = next_link(headers, url)
