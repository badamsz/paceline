# paceline

Rate pacing, retries and paced parallel fetching for API ingests. Python 3.11+, standard library only, threads (not asyncio).

It was built for ingests that page hundreds of thousands of records through a couple of dozen parallel cursors, and for syncs that share one per-minute allowance with every other integration on the same API key. Nothing in it is specific to one API: you describe what a response means, and paceline handles the pacing, retries and parallelism. Use it in any project that pulls a lot of data from rate-limited APIs.

| You want to | Use |
| --- | --- |
| Run as many calls at once as the API tolerates, and back off when it pushes back | `AdaptiveLimiter` |
| Stay under a shared per-minute allowance the API reports in headers | `HeaderPacer` |
| Stay under fixed published limits (n a second, m a minute) | `WindowLimit`, `Interval` |
| Retry 429s and 5xx the same way for every API | `call()` with a `RetryPolicy` |
| Wait for a database or service to come back | `poll()` |
| Page many cursors in parallel and consume the pages on one thread | `fan_out()` |
| Produce batches on one thread (from a database cursor) and write them in parallel | `drain()` |
| Walk cursor, page-number, offset or Link-header pagination | `by_cursor()`, `by_page_number()`, `by_offset()`, `by_link()` |
| Do any of the above from asyncio | `paceline.aio` |
| Keep a local copy of fetched pages to replay after a failure | `Spool` |
| Rerun a job's steps when a connection drops | `Steps` |

New to paceline? [docs/USAGE.md](docs/USAGE.md) walks from one paced call to a parallel ingest, with recipes, settings and troubleshooting. How the parts fit together, and why they work the way they do, is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). A complete, runnable ingest is in [examples/paced_ingest.py](examples/paced_ingest.py), and an asyncio one that pages by Link header and writes with `drain` is in [examples/async_ingest.py](examples/async_ingest.py).

## Install

paceline isn't on PyPI (that name there isn't ours, so never `pip install paceline` from an index). Install it from this repo, pinned to a release tag:

```sh
# A release tag straight from GitHub
pip install "paceline @ git+https://github.com/badamsz/paceline@v0.2.0"

# Or the wheel attached to the GitHub release
pip install ./paceline-0.2.0-py3-none-any.whl
```

In a pyproject.toml: `dependencies = ["paceline @ git+https://github.com/badamsz/paceline@v0.2.0"]`.

A project can also take it as a git submodule pinned to a release tag and ship it inside its own distribution (add the submodule's `src` to its package search path), so its image builds need no index or git access.

## The idea in one call

Every call goes through `paceline.call()`. You give it the call, a `classify` function that says what the response means, and optionally a gate and a retry policy:

```python
import httpx
import paceline

limiter = paceline.AdaptiveLimiter("items", start=4, maximum=16)
client = httpx.Client(base_url="https://api.example.com", timeout=30)


def classify(resp: httpx.Response | None, exc: BaseException | None) -> paceline.Outcome | None:
    if exc is not None:
        # A network error is worth a retry; anything else is a bug: re-raise it.
        return paceline.Outcome(paceline.ERROR) if isinstance(exc, httpx.TransportError) else None
    code = resp.status_code
    kind = (paceline.OK if resp.is_success else paceline.THROTTLED if code == 429
            else paceline.ERROR if code >= 500 else paceline.OTHER)
    return paceline.Outcome(kind, code, resp.headers, wait=paceline.retry_after(resp.headers))


resp = paceline.call(
    lambda: client.get("/items", params={"limit": 500}),
    classify,
    gate=limiter,
    policy=paceline.RetryPolicy(retries=3, backoff=paceline.Backoff(base=1, factor=2, cap=30)),
    fail=lambda resp, outcome: resp.raise_for_status(),
)
```

What happens:

1. `limiter.before()` blocks until a slot is free (and while the API has told everyone to pause).
2. The call runs. Its result or exception goes to `classify`, which returns an `Outcome`: `ok`, `throttled` (429), `error` (5xx or network: may be load) or `other` (a refusal such as 400 or 404, which says nothing about load).
3. `limiter.after()` hears the outcome and its latency, and grows or shrinks the limit.
4. `ok` returns the result. A kind in `policy.retry_on` (by default `throttled` and `error`) waits and tries again. The wait is the gate's, else the server's `Retry-After`, else the backoff. Anything else, or the last retry, gives up: the exception is re-raised, or `fail(result, outcome)` is called to raise your own error.

`classify` is the only API-specific piece. Return `None` to let an exception through untouched.

## Gates

Every gate has `before(key, sleep) -> token` and `after(token, outcome) -> wait or None`, so `call()` takes any of them and you can stack them with `Chain`.

### AdaptiveLimiter: concurrency that follows the API

```python
limiter = paceline.AdaptiveLimiter("search", start=4, maximum=24)
```

- Grows by one slot per round of healthy calls while every slot is in use, after a 15 s cooldown from the last decrease.
- Halves on a 429 and pauses every caller until the server's retry time.
- Drops by a quarter on a 5xx or network error.
- Drops by one when the remaining-allowance header falls under 10% of the limit header, or when calls of the usual size get 2.5 times slower than the best seen.

Header names default to `X-RateLimit-Remaining` and `X-RateLimit-Limit`; pass `remaining_header=` and `limit_header=` for other APIs. Pass `items=` on the `Outcome` (records returned) so a short last page doesn't count as fast.

`limiter.current` is the limit right now. `limiter.stats()` gives calls, 429s, errors, retries, start, peak and end limits, p50/p95 latency and mean calls in flight. Save the stats rows and the next run can start where this one settled:

```python
start = paceline.suggest_start(last_runs_stats_newest_first, default=4, maximum=24)
```

### HeaderPacer: a shared per-minute allowance

```python
pacer = paceline.HeaderPacer(name="helpdesk", total_header="X-Ratelimit-Total",
                             remaining_header="X-Ratelimit-Remaining")
pacer.load(saved_limits)            # endpoint limits learned on earlier runs
resp = paceline.call(lambda: client.get("/api/v2/assets"), classify, gate=pacer, key="GET /api/v2/assets",
                     policy=paceline.RetryPolicy(retries=2, retry_on=frozenset({paceline.THROTTLED}),
                                                 max_wait=60, gate_waits=True))
save(pacer.dump())
```

Calls go out at full speed while more than half the minute's allowance is left. Below that the gap between calls grows until, at 10% left, calls go out at the rate the allowance refills, so the count levels off instead of hitting zero. The last 10% is kept for other callers on the same key.

A 429 while the account still has allowance means the endpoint has a lower limit of its own. The pacer learns it (the calls made to that endpoint in the last minute, less 15%) and paces that endpoint from then on. `dump()` and `load()` carry learned limits between runs. Use one pacer per account, shared by every thread. With `gate_waits=True` the pacer itself holds every caller's next call after a 429, so `call()` doesn't sleep twice.

### WindowLimit and Interval: fixed limits

```python
cisco = paceline.WindowLimit(per_second=5, per_minute=60)   # counted from our own calls
nvd = paceline.Interval(6.2)                                  # 5 requests per 30 s without a key
gate = paceline.Chain(paceline.AdaptiveLimiter("x", 2, 8), paceline.Interval(0.5))
```

## Parallel fetching: fan_out

`fan_out(items, run, workers=, allowed=)` pages work items on worker threads and yields what they emit on your thread:

```python
def run(item, emit):
    lo, hi = item
    try:
        for rows in paceline.by_cursor(lambda cursor: fetch_page(lo, hi, cursor)):
            if not emit(rows):          # False: the fan-out is stopping
                return None
    except CursorExpired:
        mid = (lo + hi) // 2
        return [(lo, mid), (mid, hi)]   # replace the item with two smaller ones
    return None                         # done

for rows in paceline.fan_out(windows, run, workers=24, allowed=lambda: limiter.current,
                             on_idle=report_progress, idle_every=5):
    save(rows)   # your thread: safe for a database connection
```

- `workers` is the number of threads, the most that ever run at once. `allowed()` caps it from moment to moment, so an `AdaptiveLimiter` can shrink and grow the pool without threads starting or stopping.
- A worker reads its item to the end before taking another, so no cursor sits idle long enough to expire.
- Results pass through a queue of `buffer` (default 1), so memory stays near one page per worker however slow `save` is.
- `run` returns replacement items to split work or retry it. Pages emitted before a split come again, so keep one copy downstream (by ID).
- The first exception in a worker stops the others and is raised from your `for` loop. Leaving the loop early (`break`) stops the workers too.

## Parallel writing: drain

`drain(items, run, workers=)` is `fan_out` turned around, for writes. Your thread produces the items, lazily, and workers send them:

```python
def batches():                           # your thread: reads the database cursor
    batch = []
    for row in cursor:
        batch.append(row)
        if len(batch) == 5000:
            yield batch
            batch = []
    if batch:
        yield batch

stages = ["stage_0", "stage_1", "stage_2", "stage_3"]

def write(batch, slot):                  # a worker thread
    insert(stages[slot], batch)          # slot: this worker's number, kept for its life

n = paceline.drain(batches(), write, workers=4, backlog=8, after_each=report_progress)
```

- `items` is read one at a time on your thread, so a stream of millions never sits in memory. At most `backlog` items (default `workers * 2`) are read and not yet finished.
- `slot` is the worker's number, 0 to `workers - 1`. A worker keeps it, so a per-worker resource (a connection, a staging table) needs no locking.
- `after_each()` runs on your thread after each hand-over, for progress reports.
- The first exception, from a worker or from `items`, stops the reading. Items already running finish, queued ones are dropped, and the exception is raised from `drain`. It returns how many items ran.

A typical use is copying a day's rows to a warehouse: batches of `INSERT ... VALUES` built from a Postgres cursor, with one staging table per worker so their commits never conflict.

## Pagers

```python
paceline.by_cursor(lambda cursor: (items, next_cursor))        # first call gets None
paceline.by_page_number(lambda page: items, per_page=100, max_pages=1000)
paceline.by_offset(lambda offset: (items, total))
paceline.by_link(lambda url: (items, response.headers), first="https://api.example.com/items?per_page=100")
```

Each yields non-empty pages and stops at an empty or short page, at the end of the cursor, at `total`, at the last Link, or at `max_pages`.

`by_link` follows the `rel="next"` URL in the `Link` header (RFC 8288), as GitHub, GitLab and many REST APIs send. Relative URLs are resolved against the page they came from, and a next link that points back at a page already read stops it. To read the header yourself, `paceline.links(headers, base_url)` returns `{rel: url}` and `paceline.next_link(headers, base_url)` the next URL. When the next URL is in the response body instead (an OData `@odata.nextLink`, a HAL `_links.next`), use `by_cursor` with the URL as the cursor:

```python
def fetch(url):
    body = client.get(url or first_url).json()
    return body["value"], body.get("@odata.nextLink")

pages = paceline.by_cursor(fetch)
```

## Recovering from failures

```python
with paceline.Spool("/tmp") as spool:          # OSError if the folder isn't writable
    for page in pages:
        spool.add(page)                        # JSON, zlib-compressed, length-framed
        stage(conn, page)
    steps = paceline.Steps(is_lost=connection_lost, recover=reconnect_and_restage_from(spool),
                           broken=lambda: conn.broken, max_losses=3)
    steps.run("saving", lambda: save(conn))    # rerun after a lost connection
```

`Spool` keeps every page in an anonymous temp file that vanishes with the process, readable while it grows and replayable any number of times. `Steps.run` reruns a step when `is_lost(exc)` says the dependency dropped out, calling `recover()` in between; each step must be safe to run twice. A step that loses the connection `max_losses` times raises `GaveUp`, in case the step itself is what knocks the server over.

```python
conn = paceline.poll(try_connect, max_wait=900)   # try_connect() -> (conn or None, reason)
```

`poll` backs off 1 s, 2 s, 4 s and so on, capped at 30 s, and raises `TimedOut` with the last reason once the next wait would pass `max_wait`.

## asyncio

`paceline.aio` has the same parts for async clients (httpx.AsyncClient, aiohttp, asyncpg). The gates, `Outcome`, `classify`, `Spool` and the header helpers are shared; what waits is async:

| Threads | asyncio |
| --- | --- |
| `paceline.call(fn, ...)` | `await aio.call(fn, ...)`, `fn` returns an awaitable |
| `paceline.poll(probe, ...)` | `await aio.poll(probe, ...)` |
| `for x in paceline.fan_out(items, run, ...)` | `async for x in aio.fan_out(items, run, ...)`, with `await run(item, emit)` and `await emit(x)` |
| `paceline.drain(items, run, ...)` | `await aio.drain(items, run, ...)`, `items` plain or async |
| `paceline.by_cursor(fetch)` and the other pagers | `aio.by_cursor(fetch)` and so on, `async for` with an async `fetch` |
| `steps.run(what, fn)` | `await steps.arun(what, fn)`, `recover` plain or async |
| `gate.before(key, sleep)` | `await gate.abefore(key, sleep)`, or `await aio.gate_before(gate, key)` for any gate |

```python
import contextlib

import httpx
import paceline
from paceline import aio

limiter = paceline.AdaptiveLimiter("items", start=4, maximum=16)


async def main(windows):
    async with httpx.AsyncClient(base_url="https://api.example.com", timeout=30) as client:

        async def read(window, emit):
            async def page(cursor):
                resp = await aio.call(lambda: client.get("/items", params={"window": window, "after": cursor}),
                                      classify, gate=limiter)
                body = resp.json()
                return body["items"], body.get("next")

            async for rows in aio.by_cursor(page):
                if not await emit(rows):
                    return None

        async with contextlib.aclosing(aio.fan_out(windows, read, workers=16,
                                                   allowed=lambda: limiter.current)) as pages:
            async for rows in pages:
                await save(rows)
```

- Workers are tasks on one event loop, not threads. `run` must await its I/O or it holds every other worker up.
- `AdaptiveLimiter.abefore` waits out a pause in one sleep and looks for a free slot every 50 ms (`paceline.gates.POLL_S`). `HeaderPacer`, `Interval` and `WindowLimit` book their slot and sleep for exactly the wait. A gate of your own with only `before()` still works: `aio.gate_before` runs it in a worker thread.
- A gate guards its state with a lock held for a moment, never while waiting, so one gate can serve threads and tasks at once (an async web app and a threaded job sharing one `HeaderPacer`).
- Leaving `async for` early doesn't stop `fan_out`'s workers until the generator is garbage collected. Wrap it in `contextlib.aclosing()`, as above, to stop them at once.
- The fake-clock testing pattern below works the same with an async `sleep`: `async def asleep(s): clock.t += s`.

## Testing code that uses paceline

Every gate takes a `clock`, and `call()`, `poll()` and the gates take a `sleep`, so tests can run on a fake clock without real waits:

```python
class Clock:
    def __init__(self): self.t = 0.0
    def __call__(self): return self.t
    def sleep(self, s): self.t += s

clock = Clock()
pacer = paceline.HeaderPacer(clock)
paceline.call(fn, classify, gate=pacer, sleep=clock.sleep, clock=clock)
```

Where no `sleep` is passed, paceline looks up `time.sleep` at call time, so `monkeypatch.setattr(time, "sleep", ...)` reaches it.

## Versions

- **0.2.0:** `drain` for parallel writes; `by_link`, `links` and `next_link` for Link-header paging; `paceline.aio` (async `call`, `poll`, `fan_out`, `drain` and pagers, `abefore` on every gate, `Steps.arun`). Nothing in 0.1.0 changed.
- **0.1.0:** first version.

## Running the tests

```sh
pip install -e ".[test]"
pytest
```

CI (`.github/workflows/ci.yml`) runs ruff and the tests on Python 3.11 to 3.15 and builds the wheel and sdist.

## Releasing

1. Bump `version` in `pyproject.toml` and add a line under Versions.
2. Merge to `main`, then tag it: `git tag v0.3.0 && git push origin v0.3.0`.
3. CI checks the tag matches the version and makes a GitHub release with the wheel and sdist.
4. Projects that take paceline as a submodule move to the tag: Renovate's git-submodules manager does it when `.gitmodules` sets `branch` to the current tag. By hand: `git -C packages/paceline fetch --tags && git -C packages/paceline checkout v0.3.0`, set `branch = v0.3.0` in `.gitmodules`, and `git add .gitmodules packages/paceline`.

Renovate (`renovate.json`) keeps the GitHub Actions current, automerging minor and patch updates once CI passes.

## License

MIT. See [LICENSE](LICENSE).
