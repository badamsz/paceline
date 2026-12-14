"""Gates hold calls back so an API isn't pushed past what it allows.

Every gate has the same two methods, so the retry loop (retry.call) and your
own code can use any of them, or several at once (Chain):

    token = gate.before(key, sleep)   # blocks until a call to key may start
    ...make the call...
    wait = gate.after(token, outcome) # reports how it went; may ask for a wait

key names the endpoint (such as "GET /api/v2/assets") for gates that keep
per-endpoint state; the others ignore it. sleep is the caller's sleep
function, so tests can run gates on a fake clock. after() returns seconds to
wait before retrying when the gate wants a say (HeaderPacer on a 429), else
None.

The gates:
- AdaptiveLimiter: how many calls run at once, grown and shrunk from how the
  API responds (additive increase, multiplicative decrease).
- HeaderPacer: spaces calls by the allowance the API says is left, and learns
  per-endpoint limits from 429s.
- WindowLimit: at most n calls a second and m a minute.
- Interval: at least a fixed gap between calls.
- Chain: several gates as one.

Async code awaits abefore(key, sleep) instead of before(), with an async
sleep such as asyncio.sleep; after() is the same for both, since it never
waits. A gate without abefore() still works from paceline.aio, which runs
its before() in a worker thread (aio.gate_before).
"""
import asyncio
import collections
import logging
import statistics
import threading
import time
from collections.abc import Awaitable, Callable

from .headers import header, number
from .outcome import ERROR, OK, THROTTLED, Outcome

log = logging.getLogger(__name__)

Sleep = Callable[[float], None] | None
ASleep = Callable[[float], Awaitable] | None
POLL_S = 0.05  # how often an async caller looks for a free AdaptiveLimiter slot


def _sleep(sleep: Sleep) -> Callable[[float], None]:
    # Looked up at call time, so a test that patches time.sleep reaches it.
    return sleep or time.sleep


def _asleep(sleep: ASleep) -> Callable[[float], Awaitable]:
    return sleep or asyncio.sleep


class AdaptiveLimiter:
    """Concurrency for one endpoint that adapts to how the API responds.

    It grows by one slot per round of fully used, healthy calls and shrinks
    when the API pushes back: halving on a 429 (and pausing every caller until
    the API's retry time), by a quarter on a 5xx or network error, and by one
    when the rate-limit headers run low or responses get much slower than the
    best seen. stats() gives the run's figures; save them, and suggest_start()
    picks the next run's starting limit from the last few.

    acquire()/release() are the original interface; before()/after() are the
    Gate interface over them.
    """

    SLOW_FACTOR = 2.5     # a response this many times slower than the best recent average is overload
    LOW_REMAINING = 0.10  # below this share of the allowance left, stop growing and back off
    COOLDOWN_S = 15.0     # after a decrease, wait this long before growing again

    def __init__(self, name: str, start: int, maximum: int, minimum: int = 1,
                 clock=time.monotonic, *, remaining_header: str = "X-RateLimit-Remaining",
                 limit_header: str = "X-RateLimit-Limit"):
        self.name = name
        self.minimum = max(1, minimum)
        self.maximum = max(self.minimum, maximum)
        self.start = min(max(start, self.minimum), self.maximum)
        self.limit = float(self.start)
        self.clock = clock
        self.remaining_header, self.limit_header = remaining_header, limit_header
        self._cond = threading.Condition()
        self._in_flight = 0
        self._pause_until = 0.0
        self._last_decrease = -self.COOLDOWN_S
        self._fast: float | None = None  # short-term latency average
        self._best: float | None = None  # best short-term average seen, drifting up slowly
        self._since_change = 0
        self._largest = 0
        # Stats for this run.
        self.calls = self.throttled = self.errors = self.retries = self.items = 0
        self.peak = self.start
        self.min_remaining: int | None = None
        self.latencies: list[float] = []
        self._area = 0.0
        self._first: float | None = None
        self._last_t: float | None = None

    @property
    def current(self) -> int:
        """Calls allowed at once right now."""
        return max(self.minimum, int(self.limit))

    # -- Gate interface -------------------------------------------------------------------

    def before(self, key: str = "", sleep: Sleep = None) -> None:
        self.acquire()

    async def abefore(self, key: str = "", sleep: ASleep = None) -> None:
        """before() for asyncio: waits without blocking the event loop. A
        paused limiter is waited out in one sleep; a full one is checked
        every POLL_S seconds."""
        while (wait := self.try_acquire()) is not None:
            await _asleep(sleep)(wait)

    def after(self, token, outcome: Outcome) -> None:
        self.release(outcome.kind, outcome.latency, outcome.headers, outcome.wait, outcome.items)

    # -- original interface ---------------------------------------------------------------

    def _tick(self, now: float):
        if self._last_t is not None:
            self._area += self._in_flight * (now - self._last_t)
        self._last_t = now

    def acquire(self):
        with self._cond:
            while True:
                now = self.clock()
                if now < self._pause_until:
                    self._cond.wait(self._pause_until - now)
                elif self._in_flight >= self.current:
                    self._cond.wait(1.0)
                else:
                    break
            self._take(now)

    def try_acquire(self) -> float | None:
        """Takes a slot without waiting: None when it got one, else the
        seconds to wait before trying again."""
        with self._cond:
            now = self.clock()
            if now < self._pause_until:
                return self._pause_until - now
            if self._in_flight >= self.current:
                return POLL_S
            self._take(now)
            return None

    def _take(self, now: float):
        if self._first is None:
            self._first = now
        self._tick(now)
        self._in_flight += 1

    def release(self, outcome: str, latency: float, headers=None, wait: float | None = None,
                items: int | None = None):
        """outcome is ok, throttled (429), error (5xx, network) or other (a
        refusal such as 403, which says nothing about load)."""
        with self._cond:
            now = self.clock()
            saturated = self._in_flight >= self.current
            self._tick(now)
            self._in_flight -= 1
            self.calls += 1
            if outcome == THROTTLED:
                self.throttled += 1
                self._pause_until = max(self._pause_until, now + (wait if wait is not None else 2.0))
                self._decrease(now, self.limit / 2)
            elif outcome == ERROR:
                self.errors += 1
                self._decrease(now, self.limit * 0.75)
            elif outcome == OK:
                self.latencies.append(latency)
                self._observe(now, latency, headers, saturated, items)
            self.peak = max(self.peak, self.current)
            self._cond.notify_all()

    def note_retry(self):
        with self._cond:
            self.retries += 1

    def add_items(self, n: int):
        with self._cond:
            self.items += n

    def _decrease(self, now: float, to: float):
        # Calls already in flight when the API pushed back report one after
        # another; count that as one signal, not one per call.
        if now - self._last_decrease < 1.0:
            return
        self.limit = max(float(self.minimum), to)
        self._last_decrease = now
        self._since_change = 0

    def _observe(self, now: float, latency: float, headers, saturated: bool, items: int | None):
        # Only calls about as big as the largest seen feed the slowness check: a
        # short last page or a count call is quick and would make full pages look slow.
        if items is not None and items > 2 * self._largest:
            # Bigger calls than any so far: start the comparison over at this size.
            self._largest, self._fast, self._best = items, None, None
        elif items is not None:
            self._largest = max(self._largest, items)
        if items is not None and items >= self._largest / 2:
            self._fast = latency if self._fast is None else 0.7 * self._fast + 0.3 * latency
            self._best = self._fast if self._best is None else min(self._best * 1.01, self._fast)
        self._since_change += 1

        remaining, allowance = header(headers, self.remaining_header), header(headers, self.limit_header)
        low = False
        if remaining is not None:
            try:
                left = int(remaining)
                self.min_remaining = left if self.min_remaining is None else min(self.min_remaining, left)
                if left <= 0:
                    self._pause_until = max(self._pause_until, now + 5.0)
                low = allowance is not None and left < int(allowance) * self.LOW_REMAINING
            except ValueError:
                pass
        settled = self._since_change >= 2 * self.current
        slow = self._fast is not None and self._fast > self.SLOW_FACTOR * self._best
        if low or (settled and slow):
            self._decrease(now, self.limit - 1)
        elif saturated and now - self._last_decrease >= self.COOLDOWN_S:
            # One more slot per round of `limit` successes, only while the limit is in use.
            self.limit = min(float(self.maximum), self.limit + 1 / self.current)

    def stats(self) -> dict:
        with self._cond:
            busy = (self._last_t - self._first) if self._first is not None else 0.0
            lat = sorted(self.latencies)
            return {
                "endpoint": self.name, "calls": self.calls, "items": self.items,
                "throttled": self.throttled, "errors": self.errors, "retries": self.retries,
                "start_limit": self.start, "peak_limit": self.peak, "end_limit": self.current,
                "max_limit": self.maximum,
                "mean_in_flight": round(self._area / busy, 2) if busy > 0 else None,
                "p50_ms": int(lat[len(lat) // 2] * 1000) if lat else None,
                "p95_ms": int(lat[min(len(lat) - 1, int(len(lat) * 0.95))] * 1000) if lat else None,
                "busy_seconds": round(busy, 1),
                "min_rate_remaining": self.min_remaining,
            }


def suggest_start(history: list[dict], default: int, maximum: int) -> int:
    """Starting limit for the next run from recent runs' stats() rows, newest first.

    A clean run's ending limit is where it had settled; a run that was
    throttled starts the next one lower, since its ending limit was only just
    backed off. The median of the last five keeps one odd run from swinging it.
    A run held at a lower cap than this one's says nothing and is skipped.
    """
    picks = []
    for row in history[:5]:
        if not row.get("calls"):
            continue
        if row.get("max_limit", maximum) < maximum and row["end_limit"] >= row["max_limit"]:
            continue
        end = row["end_limit"]
        picks.append(end if not row.get("throttled") else max(1, min(end, row["peak_limit"] // 2)))
    if not picks:
        return min(default, maximum)
    return max(1, min(maximum, round(statistics.median(picks))))


class HeaderPacer:
    """Spaces calls so they stay under a per-minute allowance instead of
    running into a 429.

    For APIs whose allowance is shared by everything using the key, so the
    pace comes from what the API says is left (total_header and
    remaining_header on every response), not from counting our own calls.
    While more than EASY of the allowance is left calls go out at full speed;
    below that the gap between calls grows until, at RESERVE, it matches the
    rate the allowance refills, so the remaining count levels off instead of
    reaching zero. Below the reserve calls go out slower than the refill.

    Some endpoints have their own lower limit that the headers don't show. A
    429 while the account still has allowance teaches the pacer that
    endpoint's rate: the calls made to it in the last minute, less MARGIN.
    dump() and load() carry learned limits between runs.

    wait()/observe() are the original interface; before()/after() are the
    Gate interface over them. after() returns the seconds to wait on a 429;
    the pacer itself holds every caller's next call until then.
    """
    WINDOW = 60.0    # seconds the allowance covers
    RESERVE = 0.10   # share of the allowance left for other callers
    EASY = 0.50      # above this share left, no pacing
    MARGIN = 0.85    # learned endpoint limit = calls seen in the window * this

    def __init__(self, clock=time.monotonic, *, name: str = "API", total_header: str = "X-RateLimit-Limit",
                 remaining_header: str = "X-RateLimit-Remaining", retry_header: str = "Retry-After"):
        self.clock = clock
        self.name = name
        self.total_header, self.remaining_header, self.retry_header = total_header, remaining_header, retry_header
        self._lock = threading.Lock()
        self.total: int | None = None
        self.remaining: int | None = None
        self._next = 0.0          # earliest time for the next call on the account
        self._pause_until = 0.0   # from a 429's retry header
        self._ep_next: dict[str, float] = {}
        self._recent: dict[str, collections.deque] = {}
        self.limits: dict[str, int] = {}  # endpoint -> learned calls per WINDOW
        self.calls = self.throttled = 0
        self.waited = 0.0

    # -- Gate interface -------------------------------------------------------------------

    def before(self, key: str = "", sleep: Sleep = None) -> str:
        self.wait(key, sleep)
        return key

    async def abefore(self, key: str = "", sleep: ASleep = None) -> str:
        if (delay := self.reserve(key)) > 0:
            await _asleep(sleep)(delay)
        return key

    def after(self, token: str, outcome: Outcome) -> float | None:
        return self.observe(token, outcome.status or (429 if outcome.kind == THROTTLED else 200),
                            outcome.headers)

    # -- original interface ---------------------------------------------------------------

    def interval(self) -> float:
        """Seconds between account-wide calls for the last known allowance."""
        if not self.total or self.remaining is None:
            return 0.0
        refill = self.WINDOW / self.total
        share = self.remaining / self.total
        if share >= self.EASY:
            return 0.0
        if share < self.RESERVE:
            return refill * (2.0 if self.remaining > 0 else 4.0)
        return refill * (self.EASY - share) / (self.EASY - self.RESERVE)

    def wait(self, ep: str, sleep: Sleep = None) -> float:
        """Blocks until ep may be called; returns the seconds waited."""
        delay = self.reserve(ep)
        if delay > 0:
            _sleep(sleep)(delay)
        return delay

    def reserve(self, ep: str) -> float:
        """Books ep's next call and returns the seconds until it may start,
        without waiting. The caller must wait that long before calling."""
        with self._lock:
            now = self.clock()
            at = max(now, self._next, self._pause_until, self._ep_next.get(ep, 0.0))
            self._next = at + self.interval()
            if ep in self.limits:
                self._ep_next[ep] = at + self.WINDOW / self.limits[ep]
            recent = self._recent.setdefault(ep, collections.deque())
            recent.append(at)
            while recent and recent[0] < at - self.WINDOW:
                recent.popleft()
            self.calls += 1
            delay = at - now
            self.waited += delay
        return delay

    def observe(self, ep: str, status: int, headers) -> float | None:
        """Reads the rate-limit headers. On a 429, pauses every caller and
        returns how long to wait before retrying."""
        with self._lock:
            total, remaining = number(headers, self.total_header), number(headers, self.remaining_header)
            if total:
                self.total = total
            if remaining is not None:
                self.remaining = remaining
            if status != 429:
                return None
            self.throttled += 1
            now = self.clock()
            wait = number(headers, self.retry_header)
            if wait is None:
                wait = int(self.WINDOW / self.total * 4) + 1 if self.total else 10
            self._pause_until = max(self._pause_until, now + wait)
            # Still allowance left on the account: this endpoint has a lower limit of its own.
            account_ok = self.remaining is None or self.total is None or self.remaining > self.total * self.RESERVE
            seen = len([t for t in self._recent.get(ep, ()) if t >= now - self.WINDOW])
            if account_ok and seen >= 2:
                learned = max(1, int(seen * self.MARGIN))
                self.limits[ep] = min(self.limits.get(ep, learned), learned)
                log.info("%s %s allows about %s calls a minute; pacing it", self.name, ep, self.limits[ep])
            return float(wait)

    def load(self, limits: dict) -> None:
        """Learned limits from dump(), such as from the last run. Bad entries are skipped."""
        with self._lock:
            for ep, n in (limits or {}).items():
                try:
                    if int(n) > 0:
                        self.limits[str(ep)] = int(n)
                except (TypeError, ValueError):
                    pass

    def dump(self) -> dict[str, int]:
        with self._lock:
            return dict(self.limits)

    def stats(self) -> dict:
        with self._lock:
            return {"calls": self.calls, "throttled": self.throttled, "waited": round(self.waited, 1),
                    "limit": self.total, "remaining": self.remaining, "endpoints": dict(self.limits)}


class WindowLimit:
    """At most per_second calls in any second and per_minute in any minute,
    counted from our own calls (for APIs that publish fixed limits and send no
    headers). Callers queue on one lock, so the order is kept."""

    def __init__(self, per_second: int = 5, per_minute: int = 60, clock=time.monotonic, sleep: Sleep = None):
        self.per_second, self.per_minute = per_second, per_minute
        self.clock, self.sleep = clock, sleep
        self.calls: list[float] = []
        self.lock = threading.Lock()

    def before(self, key: str = "", sleep: Sleep = None) -> None:
        self.wait(sleep)

    def after(self, token, outcome: Outcome) -> None:
        return None

    def wait(self, sleep: Sleep = None) -> None:
        pause = _sleep(sleep or self.sleep)
        with self.lock:
            now = self.clock()
            self.calls = [t for t in self.calls if now - t < 60]
            if len(self.calls) >= self.per_minute:
                pause(60.25 - (now - self.calls[0]))
                now = self.clock()
                self.calls = [t for t in self.calls if now - t < 60]
            if sum(1 for t in self.calls if now - t < 1) >= self.per_second:
                pause(1)
                now = self.clock()
            self.calls.append(now)

    async def abefore(self, key: str = "", sleep: ASleep = None) -> None:
        """before() for asyncio. Waiting callers aren't queued in order, as
        they are on the lock in before(); each takes the first free moment."""
        while True:
            with self.lock:
                now = self.clock()
                self.calls = [t for t in self.calls if now - t < 60]
                if len(self.calls) >= self.per_minute:
                    wait = 60.25 - (now - self.calls[0])
                elif len(second := [t for t in self.calls if now - t < 1]) >= self.per_second:
                    wait = 1 - (now - second[0])
                else:
                    self.calls.append(now)
                    return
            await _asleep(sleep)(max(wait, 0.001))


class Interval:
    """At least `seconds` between the starts of calls, across threads."""

    def __init__(self, seconds: float, clock=time.monotonic):
        self.seconds, self.clock = seconds, clock
        self._lock = threading.Lock()
        self._next = 0.0

    def before(self, key: str = "", sleep: Sleep = None) -> None:
        if (delay := self.reserve()) > 0:
            _sleep(sleep)(delay)

    async def abefore(self, key: str = "", sleep: ASleep = None) -> None:
        if (delay := self.reserve()) > 0:
            await _asleep(sleep)(delay)

    def reserve(self) -> float:
        """Books the next start and returns the seconds until it, without waiting."""
        with self._lock:
            now = self.clock()
            at = max(now, self._next)
            self._next = at + self.seconds
        return at - now

    def after(self, token, outcome: Outcome) -> None:
        return None


class Chain:
    """Several gates as one: before() goes through each in order, after()
    reports to each in reverse and returns the longest wait any asked for."""

    def __init__(self, *gates):
        self.gates = gates

    def before(self, key: str = "", sleep: Sleep = None) -> list:
        tokens = []
        try:
            for g in self.gates:
                tokens.append(g.before(key, sleep))
        except BaseException:
            # Hand back what the earlier gates granted.
            for g, t in reversed(list(zip(self.gates, tokens))):
                g.after(t, Outcome("other"))
            raise
        return tokens

    async def abefore(self, key: str = "", sleep: ASleep = None) -> list:
        from .aio import gate_before  # aio imports gates; only needed here at call time
        tokens = []
        try:
            for g in self.gates:
                tokens.append(await gate_before(g, key, sleep))
        except BaseException:
            for g, t in reversed(list(zip(self.gates, tokens))):
                g.after(t, Outcome("other"))
            raise
        return tokens

    def after(self, tokens: list, outcome: Outcome) -> float | None:
        waits = [g.after(t, outcome) for g, t in reversed(list(zip(self.gates, tokens)))]
        waits = [w for w in waits if w is not None]
        return max(waits) if waits else None
