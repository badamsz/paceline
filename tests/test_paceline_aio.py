"""paceline.aio: the asyncio versions. No pytest-asyncio needed: each test
runs its own event loop with asyncio.run()."""
import asyncio
import contextlib

import pytest
from paceline_fakeclock import Clock

from paceline import (AdaptiveLimiter, Backoff, Chain, GaveUp, HeaderPacer, Interval, Outcome, RetryError,
                      RetryPolicy, Steps, TimedOut, WindowLimit, aio)


def run(coro):
    return asyncio.run(coro)


def by_status(resp, exc):
    if exc is not None:
        return Outcome("error") if isinstance(exc, ConnectionError) else None
    code, headers = resp
    kind = "ok" if code == 200 else "throttled" if code == 429 else "error" if code >= 500 else "other"
    return Outcome(kind, code, headers, wait=float(headers["Retry-After"]) if "Retry-After" in headers else None)


def responses(*items):
    items = list(items)

    async def fn():
        await asyncio.sleep(0)
        item = items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item
    return fn


# -- call / poll -------------------------------------------------------------------------

def test_call_retries_with_backoff_then_succeeds():
    clock = Clock()
    fn = responses((503, {}), ConnectionError("reset"), (200, {}))
    tries = []
    got = run(aio.call(fn, by_status, policy=RetryPolicy(retries=3, backoff=Backoff(base=2)),
                       sleep=clock.asleep, on_retry=lambda n, o, w: tries.append((n, o.kind, w))))
    assert got == (200, {}) and clock.slept == [2, 4]
    assert tries == [(1, "error", 2), (2, "error", 4)]


def test_call_gives_up_like_the_sync_one():
    clock = Clock()
    with pytest.raises(RetryError):
        run(aio.call(responses((503, {}), (503, {})), by_status, policy=RetryPolicy(retries=1),
                     sleep=clock.asleep))
    with pytest.raises(ValueError):
        run(aio.call(responses(ValueError("bug")), by_status))

    async def fail(resp, outcome):
        return ("failed", outcome.status)
    assert run(aio.call(responses((404, {})), by_status, fail=fail)) == ("failed", 404)


def test_call_reports_every_attempt_to_the_gate_and_takes_its_wait():
    clock = Clock()
    pacer = HeaderPacer(clock=clock)
    fn = responses((429, {"Retry-After": "9"}), (200, {}))
    run(aio.call(fn, by_status, gate=pacer, key="GET /x", sleep=clock.asleep))
    assert pacer.calls == 2 and pacer.throttled == 1
    assert clock.slept == [9.0]  # the retry wait; the pacer's pause is already over by then


def test_call_hands_the_slot_back_when_cancelled():
    lim = AdaptiveLimiter("x", 1, 1)

    async def main():
        async def hang():
            await asyncio.sleep(10)
        task = asyncio.create_task(aio.call(hang, by_status, gate=lim))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    run(main())
    assert lim._in_flight == 0


def test_poll_backs_off_then_times_out():
    clock = Clock()
    answers = [(None, "down"), (None, "down"), ("up", "")]

    async def probe():
        return answers.pop(0)
    assert run(aio.poll(probe, 60, sleep=clock.asleep, clock=clock)) == "up"
    assert clock.slept == [1, 2]

    async def never():
        return None, "still down"
    with pytest.raises(TimedOut, match="still down"):
        run(aio.poll(never, 5, sleep=clock.asleep, clock=clock))


# -- gates -------------------------------------------------------------------------------

def test_limiter_abefore_caps_concurrency_without_blocking_the_loop():
    lim = AdaptiveLimiter("x", 2, 2)
    peak, now = [0], [0]

    async def one():
        await lim.abefore()
        now[0] += 1
        peak[0] = max(peak[0], now[0])
        await asyncio.sleep(0.01)
        now[0] -= 1
        lim.after(None, Outcome("ok", latency=0.01))

    async def main():
        await asyncio.gather(*(one() for _ in range(8)))
    run(main())
    assert peak[0] == 2 and lim._in_flight == 0 and lim.calls == 8


def test_limiter_abefore_waits_out_a_pause_in_one_sleep():
    clock = Clock()
    lim = AdaptiveLimiter("x", 4, 4, clock=clock)
    lim.before()
    lim.after(None, Outcome("throttled", 429, wait=5.0))
    run(lim.abefore("x", clock.asleep))
    assert clock.slept == [pytest.approx(5.0)]


def test_interval_and_pacer_abefore_reserve_then_sleep():
    clock = Clock()
    gap = Interval(2.0, clock=clock)

    async def main():
        await gap.abefore("", clock.asleep)
        await gap.abefore("", clock.asleep)
    run(main())
    assert clock.slept == [2.0]

    clock = Clock()
    pacer = HeaderPacer(clock=clock)
    pacer.load({"GET /x": 60})  # one a second
    run(pacer.abefore("GET /x", clock.asleep))
    run(pacer.abefore("GET /x", clock.asleep))
    assert clock.slept == [pytest.approx(1.0)]


def test_window_limit_abefore():
    clock = Clock()
    w = WindowLimit(per_second=2, per_minute=3, clock=clock)

    async def main():
        for _ in range(4):
            await w.abefore("", clock.asleep)
    run(main())
    assert clock.slept[0] == pytest.approx(1.0)
    assert sum(clock.slept) == pytest.approx(60.25)


def test_gate_before_runs_a_plain_gate_in_a_thread_and_chain_mixes_them():
    import threading
    seen = []

    class Plain:
        def before(self, key, sleep=None):
            seen.append(threading.current_thread() is threading.main_thread())
            return "tok"

        def after(self, token, outcome):
            seen.append(token)
            return 3.0

    clock = Clock()
    chain = Chain(Interval(1.0, clock=clock), Plain())

    async def main():
        tokens = await aio.gate_before(chain, "k", clock.asleep)
        return chain.after(tokens, Outcome("ok"))
    assert run(main()) == 3.0
    assert seen == [False, "tok"]


# -- fan_out -----------------------------------------------------------------------------

def test_fan_out_emits_splits_and_caps():
    active, peak = [0], [0]

    async def read(item, emit):
        active[0] += 1
        peak[0] = max(peak[0], active[0])
        try:
            if item == "split":
                return ["a", "b"]
            await asyncio.sleep(0.005)
            await emit(item.upper())
            await emit(item.upper() + "2")
        finally:
            active[0] -= 1

    async def main():
        return [v async for v in aio.fan_out(["x", "split", "y", "z"], read, workers=4, allowed=lambda: 2)]
    got = run(main())
    assert sorted(got) == ["A", "A2", "B", "B2", "X", "X2", "Y", "Y2", "Z", "Z2"]
    assert peak[0] == 2


def test_fan_out_raises_the_first_error_and_stops():
    async def read(item, emit):
        if item == 3:
            raise ValueError("bad window")
        await asyncio.sleep(0.01)
        await emit(item)

    async def main():
        return [v async for v in aio.fan_out(range(10), read, workers=3)]
    with pytest.raises(ValueError, match="bad window"):
        run(main())


def test_fan_out_closed_early_cancels_the_workers():
    started = []

    async def read(item, emit):
        started.append(item)
        for i in range(1000):
            if not await emit((item, i)):
                return

    async def main():
        async with contextlib.aclosing(aio.fan_out(range(3), read, workers=3)) as pages:
            async for _ in pages:
                break
        await asyncio.sleep(0.01)
        return [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    assert run(main()) == []


def test_fan_out_with_nothing_to_do():
    async def main():
        return [v async for v in aio.fan_out([], None, workers=2)]
    assert run(main()) == []


# -- drain -------------------------------------------------------------------------------

def test_drain_counts_uses_stable_slots_and_reads_async_items():
    busy, clash, seen = set(), [], []

    async def items():
        for i in range(40):
            yield i

    async def write(item, slot):
        if slot in busy:
            clash.append(slot)
        busy.add(slot)
        await asyncio.sleep(0.001)
        busy.discard(slot)
        seen.append(item)

    ticks = []

    async def tick():
        ticks.append(1)
    assert run(aio.drain(items(), write, workers=3, after_each=tick)) == 40
    assert sorted(seen) == list(range(40)) and clash == [] and len(ticks) == 40


def test_drain_bounds_the_backlog():
    taken, finished, peak = [0], [0], [0]

    def items():
        for i in range(30):
            taken[0] += 1
            peak[0] = max(peak[0], taken[0] - finished[0])
            yield i

    async def write(item, slot):
        await asyncio.sleep(0.002)
        finished[0] += 1
    assert run(aio.drain(items(), write, workers=2, backlog=4)) == 30
    assert peak[0] <= 5


def test_drain_stops_on_the_first_error():
    read = [0]

    def items():
        for i in range(1000):
            read[0] += 1
            yield i

    async def write(item, slot):
        await asyncio.sleep(0.001)
        if item == 4:
            raise ValueError("insert failed")
    with pytest.raises(ValueError, match="insert failed"):
        run(aio.drain(items(), write, workers=2))
    assert read[0] < 50


# -- paging ------------------------------------------------------------------------------

def test_async_pagers():
    async def cursor(c):
        return ({None: (["a"], "c1"), "c1": (["b"], "c2"), "c2": ([], None)})[c]

    async def numbered(page):
        return [[1, 2], [3, 4], [5]][page - 1]

    async def offset(o):
        return ([[1, 2], [3]][o // 2], 3)

    pages = {"https://a/1": (["x"], {"Link": '</2>; rel="next"'}), "https://a/2": (["y"], {})}

    async def link(url):
        return pages[url]

    async def collect(it):
        return [p async for p in it]
    assert run(collect(aio.by_cursor(cursor))) == [["a"], ["b"]]
    assert run(collect(aio.by_page_number(numbered, 2))) == [[1, 2], [3, 4], [5]]
    assert run(collect(aio.by_offset(offset))) == [[1, 2], [3]]
    assert run(collect(aio.by_link(link, "https://a/1"))) == [["x"], ["y"]]


# -- Steps.arun --------------------------------------------------------------------------

def test_steps_arun_recovers_with_an_async_recover():
    recovered, tries = [], []

    async def recover():
        recovered.append(1)

    async def step():
        tries.append(1)
        if len(tries) < 3:
            raise ConnectionError("server closed the connection")
        return "saved"

    steps = Steps(lambda e: isinstance(e, ConnectionError), recover, max_losses=3)
    assert run(steps.arun("saving", step)) == "saved" and recovered == [1, 1]

    async def always():
        raise ConnectionError("gone")
    with pytest.raises(GaveUp):
        run(steps.arun("saving", always))
