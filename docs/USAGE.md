# Using paceline

This guide is for people who want to pull data from a rate-limited API without getting throttled, banned or woken up at night. It walks from a single paced call to a full parallel ingest, then covers how to pick settings and what to do when things go wrong.

The [README](../README.md) is the reference for every part. [ARCHITECTURE.md](ARCHITECTURE.md) explains why it works the way it does. You don't need either to follow this guide.

- [Install](#install)
- [Step 1: one call that retries properly](#step-1-one-call-that-retries-properly)
- [Step 2: pick a gate](#step-2-pick-a-gate)
- [Step 3: page through results](#step-3-page-through-results)
- [Step 4: go parallel](#step-4-go-parallel)
- [Step 5: write in parallel](#step-5-write-in-parallel)
- [Step 6: survive restarts](#step-6-survive-restarts)
- [Recipes](#recipes)
- [Choosing settings](#choosing-settings)
- [Watching it run](#watching-it-run)
- [Troubleshooting](#troubleshooting)
- [Common mistakes](#common-mistakes)

## Install

paceline needs Python 3.11 or later and nothing else. It isn't on PyPI, so install it from GitHub, pinned to a release:

```sh
pip install "paceline @ git+https://github.com/badamsz/paceline@v0.2.0"
```

Never `pip install paceline` from an index: a package with that name there isn't this one.

paceline doesn't make HTTP requests itself. Use whatever client you already have (httpx, requests, urllib, a vendor SDK). The examples below use [httpx](https://www.python-httpx.org/).

## Step 1: one call that retries properly

Every call goes through `paceline.call()`. You hand it two things:

1. **The call**, as a function with no arguments (a `lambda`).
2. **A `classify` function** that looks at what came back and says what it means.

`classify` is the only part you write for your API. It gets the response (or the exception) and returns one of four outcomes:

| Outcome | Means | What paceline does |
| --- | --- | --- |
| `paceline.OK` | It worked | Returns the response |
| `paceline.THROTTLED` | The API said slow down (usually HTTP 429) | Waits, then retries, and slows everything down |
| `paceline.ERROR` | The server or network failed (5xx, a reset, a timeout) | Waits, then retries, and eases off a little |
| `paceline.OTHER` | A refusal that has nothing to do with load (400, 401, 403, 404) | Gives up straight away, no retry |

Here is a `classify` that suits most JSON APIs. Copy it and adjust:

```python
import httpx
import paceline


def classify(resp, exc):
    if exc is not None:
        # Network trouble is worth retrying. Anything else is a bug in our code:
        # return None and paceline re-raises it untouched.
        return paceline.Outcome(paceline.ERROR) if isinstance(exc, httpx.TransportError) else None
    code = resp.status_code
    if resp.is_success:
        kind = paceline.OK
    elif code == 429:
        kind = paceline.THROTTLED
    elif code >= 500:
        kind = paceline.ERROR
    else:
        kind = paceline.OTHER
    return paceline.Outcome(kind, code, resp.headers, wait=paceline.retry_after(resp.headers))
```

`paceline.retry_after(headers)` reads the server's `Retry-After` header (seconds or a date) so paceline waits exactly as long as the server asked.

Now make a call:

```python
client = httpx.Client(base_url="https://api.example.com", timeout=30)

resp = paceline.call(
    lambda: client.get("/items", params={"limit": 100}),
    classify,
    policy=paceline.RetryPolicy(retries=3),
    fail=lambda resp, outcome: resp.raise_for_status(),
)
print(resp.json())
```

That call retries a 429 or a 5xx up to 3 times, waiting 1 s, 2 s, then 4 s (or whatever `Retry-After` says), and raises the HTTP error if it still fails. A 404 fails at once.

`fail` is what to do when paceline gives up on a response. Without it you get a `paceline.RetryError`. Network errors that run out of retries are re-raised as they are.

## Step 2: pick a gate

Retries deal with throttling after it happens. A **gate** stops it happening. Pass one as `gate=` and every call waits at the gate before it goes out.

Pick by what the API tells you about its limits:

| The API... | Use | Example |
| --- | --- | --- |
| Publishes a fixed rate ("5 requests a second, 60 a minute") | `WindowLimit` | `paceline.WindowLimit(per_second=5, per_minute=60)` |
| Wants a fixed gap between calls ("one call every 6 seconds") | `Interval` | `paceline.Interval(6.0)` |
| Sends a per-minute allowance in headers that other tools share | `HeaderPacer` | see below |
| Says nothing, or the limit depends on load, and you're running calls in parallel | `AdaptiveLimiter` | `paceline.AdaptiveLimiter("items", start=4, maximum=16)` |
| More than one of these | `Chain` | `paceline.Chain(limiter, paceline.Interval(0.5))` |

Make **one gate per limit**, and share it between every thread that calls that API. A gate inside a loop or a function call starts from scratch each time and protects nothing.

### Fixed limits: WindowLimit and Interval

```python
gate = paceline.WindowLimit(per_second=5, per_minute=60)

for item_id in ids:
    resp = paceline.call(lambda: client.get(f"/items/{item_id}"), classify, gate=gate)
```

`WindowLimit` counts your own calls in the last second and minute and holds the next one until it fits. `Interval(seconds)` simply spaces calls out.

### A shared allowance in headers: HeaderPacer

Many helpdesk, CRM and SaaS APIs give each account a per-minute allowance and report it in every response, something like `X-Ratelimit-Total: 500` and `X-Ratelimit-Remaining: 312`. Every integration on that account draws from the same pool, so you can't just count your own calls.

```python
pacer = paceline.HeaderPacer(name="helpdesk",
                             total_header="X-Ratelimit-Total",
                             remaining_header="X-Ratelimit-Remaining")

resp = paceline.call(
    lambda: client.get("/api/v2/tickets"),
    classify,
    gate=pacer,
    key="GET /api/v2/tickets",     # one key per endpoint
    policy=paceline.RetryPolicy(retries=2, retry_on=frozenset({paceline.THROTTLED}),
                                max_wait=60, gate_waits=True),
)
```

The pacer runs at full speed while more than half the allowance is left, then slows down smoothly so the count levels off instead of hitting zero, leaving the last 10% for the other integrations. If one endpoint has a lower hidden limit, the pacer learns it from the first 429 and paces that endpoint on its own from then on.

Use `gate_waits=True` with a `HeaderPacer`: after a 429 the pacer holds every thread's next call itself, so `call()` shouldn't sleep as well.

Learned endpoint limits are worth keeping between runs:

```python
pacer.load(json.load(open("limits.json")))      # at start-up, if the file exists
...
json.dump(pacer.dump(), open("limits.json", "w"))  # at the end
```

### Unknown limits in parallel: AdaptiveLimiter

When you run calls in parallel and the API doesn't publish a limit you can plan around, let `AdaptiveLimiter` find it. It controls **how many calls are in flight at once**, not how many per second.

```python
limiter = paceline.AdaptiveLimiter("search", start=4, maximum=24)
```

It starts at `start` calls at once, adds one while everything is healthy and every slot is busy, halves on a 429, drops by a quarter on a 5xx, and eases off when the rate-limit headers run low or responses slow down sharply. `maximum` is a hard ceiling: set it to what you are allowed or willing to use.

## Step 3: page through results

Most list endpoints return a page at a time. paceline has a pager for each common style. Each one is a generator of pages (lists), and stops by itself at the end:

| The API pages by... | Use | Your `fetch` returns |
| --- | --- | --- |
| A cursor or token from the last page | `paceline.by_cursor(fetch)` | `(items, next_cursor)`; `fetch` gets `None` first |
| Page number (`?page=3`) | `paceline.by_page_number(fetch, per_page=100)` | `items` |
| Offset (`?offset=200`) | `paceline.by_offset(fetch)` | `(items, total)` |
| A `Link: <...>; rel="next"` header (GitHub, GitLab) | `paceline.by_link(fetch, first=url)` | `(items, response_headers)` |
| A next URL in the body (`@odata.nextLink`, `_links.next`) | `paceline.by_cursor(fetch)` with the URL as the cursor | `(items, next_url)` |

Put `paceline.call` inside `fetch` so every page is paced and retried:

```python
def fetch(cursor):
    resp = paceline.call(
        lambda: client.get("/items", params={"limit": 500, "after": cursor}),
        classify, gate=gate, fail=lambda r, o: r.raise_for_status(),
    )
    body = resp.json()
    return body["items"], body.get("next_cursor")

for page in paceline.by_cursor(fetch):
    save(page)
```

## Step 4: go parallel

One cursor at a time is slow when there are millions of records. If the API lets you filter (by date range, ID range, region, customer), you can cut the work into pieces and page several of them at once with `fan_out`.

```python
limiter = paceline.AdaptiveLimiter("items", start=4, maximum=24)

def page(window, cursor):
    start, end = window
    resp = paceline.call(
        lambda: client.get("/items", params={"from": start, "to": end, "after": cursor}),
        classify, gate=limiter, fail=lambda r, o: r.raise_for_status(),
        on_retry=lambda *_: limiter.note_retry(),
    )
    body = resp.json()
    return body["items"], body.get("next_cursor")

def run(window, emit):
    for items in paceline.by_cursor(lambda cursor: page(window, cursor)):
        if not emit(items):      # False means fan_out is stopping: leave quietly
            return None
    return None

windows = [(day, day + 1) for day in range(0, 90)]   # 90 one-day windows

for items in paceline.fan_out(windows, run, workers=24, allowed=lambda: limiter.current):
    save(items)    # runs on your thread, one page at a time
```

What to know:

- **Your loop body runs on your own thread.** Only the fetching happens on worker threads. That makes it safe to write to a database connection, which usually can't be shared between threads.
- **`workers` is the most that ever run; `allowed` is how many may run right now.** Give `allowed=lambda: limiter.current` and the pool follows the limiter up and down.
- **Memory stays small.** A worker waits until you've taken its page before fetching the next one, so a slow `save` slows the fetching instead of filling memory.
- **A failure stops everything.** The first exception in any worker stops the rest and is raised from your `for` loop. A `break` stops the workers too.

### Splitting work that's too big

`run` can return a list of new items to put back on the queue. Use it when a piece turns out to be too big, or its cursor expired halfway:

```python
def run(window, emit):
    try:
        for items in paceline.by_cursor(lambda c: page(window, c)):
            if not emit(items):
                return None
    except CursorExpired:              # your own exception, raised from page()
        start, end = window
        mid = (start + end) / 2
        return [(start, mid), (mid, end)]
    return None
```

Pages emitted before the split come again from the smaller pieces, so make sure `save` keeps one copy of each record (an upsert by ID, or a `seen` set).

A complete runnable version of this, with a fake API that throttles and expires cursors, is [examples/paced_ingest.py](../examples/paced_ingest.py).

## Step 5: write in parallel

`drain` is the other direction: you produce batches on your thread (for example from a database cursor) and worker threads send them somewhere slow (an API, a warehouse).

```python
def batches():
    batch = []
    for row in db_cursor:          # read on your thread only
        batch.append(row)
        if len(batch) == 1000:
            yield batch
            batch = []
    if batch:
        yield batch

def send(batch, slot):
    paceline.call(lambda: client.post("/bulk", json=batch), classify, gate=pacer,
                  key="POST /bulk", fail=lambda r, o: r.raise_for_status())

sent = paceline.drain(batches(), send, workers=4)
```

- Items are read one at a time, so a stream of millions never sits in memory. At most `backlog` (default `workers * 2`) are read and not yet sent.
- `slot` is the worker's number (0 to `workers - 1`) and never changes, so each worker can own its own connection or staging table without locks.
- The first failure stops reading. Batches already in flight finish, then the exception is raised from `drain`.

## Step 6: survive restarts

Long jobs meet restarts: the database fails over, a pod gets rescheduled. Three small tools help.

**Wait for something to come back** with `poll`. Your probe returns `(thing, "")` once it works, or `(None, "reason")` while it doesn't. `poll` waits 1 s, 2 s, 4 s and so on (capped at 30 s) between tries:

```python
def try_connect():
    try:
        return psycopg.connect(dsn), ""
    except psycopg.OperationalError as e:
        return None, str(e)

conn = paceline.poll(try_connect, max_wait=900)   # raises paceline.TimedOut after 15 minutes
```

**Keep what you've fetched** with `Spool`, so a lost database connection doesn't mean fetching everything again:

```python
with paceline.Spool() as spool:
    for items in pages:
        spool.add(items)       # compressed in a temp file that vanishes with the process
        stage(conn, items)
    ...
    for items in spool:        # replay any number of times
        stage(new_conn, items)
```

**Rerun a step after a lost connection** with `Steps`:

```python
steps = paceline.Steps(
    is_lost=lambda e: isinstance(e, psycopg.OperationalError),
    recover=reconnect_and_restage,     # your function: reconnect, then replay the spool
    max_losses=3,
)
steps.run("merging", lambda: merge(conn))
```

Each step must be safe to run twice. After `max_losses` lost connections in one step, `Steps` raises `paceline.GaveUp` rather than keep hammering a server that may be falling over because of that step.

## Recipes

### GitHub or GitLab: every item from a list endpoint

```python
gh = httpx.Client(base_url="https://api.github.com",
                  headers={"Authorization": f"Bearer {token}"}, timeout=30)
gate = paceline.AdaptiveLimiter("github", start=2, maximum=4)

def fetch(url):
    resp = paceline.call(lambda: gh.get(url), classify, gate=gate,
                         fail=lambda r, o: r.raise_for_status())
    return resp.json(), resp.headers

for repos in paceline.by_link(fetch, first="/orgs/my-org/repos?per_page=100"):
    for repo in repos:
        print(repo["full_name"])
```

GitHub reports `X-RateLimit-Remaining` and `X-RateLimit-Limit`, which `AdaptiveLimiter` reads by default.

### An API with a published "N per second" limit and an API key

```python
gate = paceline.WindowLimit(per_second=5, per_minute=250)

def lookup(item_id):
    return paceline.call(lambda: client.get(f"/lookup/{item_id}"), classify, gate=gate,
                         policy=paceline.RetryPolicy(retries=5),
                         fail=lambda r, o: r.raise_for_status()).json()
```

If you look items up from several threads, share this one `gate` between them.

### A slow public feed that refuses with 403 when it's busy

Some public APIs answer 403 instead of 429 when you go too fast. Treat that 403 as throttling in your `classify`, and space calls out:

```python
def classify_feed(resp, exc):
    if exc is not None:
        return paceline.Outcome(paceline.ERROR) if isinstance(exc, httpx.TransportError) else None
    if resp.status_code in (403, 429):
        return paceline.Outcome(paceline.THROTTLED, resp.status_code, resp.headers,
                                wait=paceline.retry_after(resp.headers))
    return paceline.Outcome(paceline.OK if resp.is_success else
                            paceline.ERROR if resp.status_code >= 500 else paceline.OTHER,
                            resp.status_code, resp.headers)

feed_gate = paceline.Interval(6.2)   # e.g. 5 requests per 30 s without an API key
```

### Two limits at once

An API that allows 10 calls at once *and* at most 2 a second:

```python
gate = paceline.Chain(paceline.AdaptiveLimiter("api", start=4, maximum=10),
                      paceline.WindowLimit(per_second=2, per_minute=120))
```

### Different endpoints, different limits

Make one gate per endpoint, and keep them in a dict so every thread shares them:

```python
limiters = {
    "search": paceline.AdaptiveLimiter("search", start=4, maximum=24),
    "details": paceline.AdaptiveLimiter("details", start=2, maximum=8),
}
paceline.call(lambda: client.get("/search"), classify, gate=limiters["search"])
```

For a `HeaderPacer` it's the other way round: one pacer per **account** (the allowance is shared), with `key=` naming the endpoint on each call.

### asyncio

Everything above exists in `paceline.aio` for async clients. The gates, `classify` and `Outcome` are the same objects; only the waiting is `await`ed:

```python
from paceline import aio

async def fetch(cursor):
    resp = await aio.call(lambda: client.get("/items", params={"after": cursor}),
                          classify, gate=limiter)
    body = resp.json()
    return body["items"], body.get("next_cursor")

async for items in aio.by_cursor(fetch):
    await save(items)
```

See the asyncio section of the [README](../README.md#asyncio) and [examples/async_ingest.py](../examples/async_ingest.py).

## Choosing settings

**`AdaptiveLimiter(start, maximum)`**

- `maximum`: the most calls at once you are allowed or willing to make. When in doubt, ask the API owner or check their docs for a concurrency limit. Start lower than you think; the limiter will climb if the API is happy.
- `start`: where each run begins. 2 to 4 is safe for most APIs. Once you have a few runs behind you, let `suggest_start` pick it (below).
- `minimum` (default 1): the limiter never goes below this.

**Learning the start from earlier runs.** Save `limiter.stats()` at the end of every run (a database row or a JSON file), then:

```python
start = paceline.suggest_start(saved_stats_newest_first, default=4, maximum=24)
limiter = paceline.AdaptiveLimiter("items", start=start, maximum=24)
```

It takes the median of where the last five runs settled, and starts lower after a run that was throttled.

**`fan_out(workers=)`.** Set it to the limiter's `maximum`. Extra threads sit idle until the limiter allows them, so there's no harm in it.

**`RetryPolicy`.**

| Setting | Default | When to change it |
| --- | --- | --- |
| `retries` | 3 | More for flaky networks or long jobs where giving up is expensive |
| `backoff` | 1 s doubling, no cap | `Backoff(base=1, factor=2, cap=30)` to never wait more than 30 s between tries |
| `retry_on` | throttled and error | `frozenset({paceline.THROTTLED})` if a 5xx means a real failure you shouldn't repeat (for example a POST that isn't safe to send twice) |
| `max_wait` | none | Give up rather than wait longer than this (for example when a server asks for an hour's pause) |
| `gate_waits` | False | True with a `HeaderPacer` |

**Retrying writes.** paceline retries whatever you give it. A `POST` that creates something may have worked even when the response was lost, so only retry it on `ERROR` if the API has idempotency keys, or limit `retry_on` to `THROTTLED` (a 429 means nothing was done).

## Watching it run

**Stats.** `limiter.stats()` returns a dict you can log or store:

```python
{"endpoint": "items", "calls": 1840, "items": 912000, "throttled": 3, "errors": 1, "retries": 4,
 "start_limit": 4, "peak_limit": 18, "end_limit": 14, "max_limit": 24,
 "mean_in_flight": 13.2, "p50_ms": 640, "p95_ms": 2100, "busy_seconds": 95.0, "min_rate_remaining": 41}
```

`items` counts records only if your `classify` passes `items=len(records)` in the `Outcome`, which also stops a short last page from looking fast. A few throttles per run is normal: that's the limiter finding the ceiling. Hundreds means `maximum` is too high or another tool shares the same limit.

`HeaderPacer.stats()` reports calls, throttles, seconds spent waiting, the last allowance and remaining counts it saw, and the endpoint limits it learned.

**Counting retries.** Pass `on_retry=` to `call()`. It's called with `(attempt, outcome, wait)` before each wait:

```python
def note(attempt, outcome, wait):
    log.info("retry %s after %s (%s); waiting %.1fs", attempt, outcome.kind, outcome.status, wait)
    limiter.note_retry()      # so limiter.stats() counts it

paceline.call(..., on_retry=note)
```

**Progress.** `fan_out(on_idle=..., idle_every=5)` calls your function each time 5 seconds pass with no new page; `drain(after_each=...)` calls it after every batch. Use them for progress logs or to keep a heartbeat.

**Logs.** paceline logs a few events through Python's `logging` under `paceline.*`: when a `HeaderPacer` learns an endpoint limit (INFO) and when `Steps` recovers from a lost connection (WARNING). Configure logging as usual to see them.

## Troubleshooting

**It's slower than I expected.**
Check `limiter.stats()`. If `end_limit` is near `max_limit` and there are no throttles, raise `maximum`. If `end_limit` is low and `throttled` or `errors` is high, the API is pushing back: that's the speed it allows. If `mean_in_flight` is well below `end_limit`, your own code is the bottleneck: probably `save` in the `fan_out` loop. Make it faster (bigger batches, `COPY` instead of `INSERT`) or hand writing off with `drain`.

**I'm still getting 429s.**
A few are normal with `AdaptiveLimiter`. A steady stream usually means one of:
- the gate is created per call or per thread instead of once and shared;
- another process or tool uses the same API key (use `HeaderPacer` if the API reports a shared allowance, or lower `maximum`);
- `classify` returns `OTHER` for 429, so the limiter never hears about it.

**It gives up on a 404 / 400 / 401 straight away.**
That's on purpose: `OTHER` outcomes aren't retried, because sending the same bad request again won't help. If your API uses a 4xx for something temporary, map that code to `THROTTLED` or `ERROR` in `classify`.

**A bug in my code got swallowed and retried.**
`classify` should return `None` for exceptions that aren't network errors. paceline then re-raises them untouched. Only map the exceptions your client raises for network trouble (for example `httpx.TransportError`, `requests.ConnectionError`) to `ERROR`.

**The job hangs.**
A `fan_out` waits for you to take each page; if your loop stops reading without `break`ing (for example it's blocked on a lock the workers need), everything waits. Also check the client has a `timeout`: without one, a dead connection can hang a worker forever.

**Records come through twice.**
Expected after a split (`run` returned new items) or a retry of a page. Keep one copy downstream by ID.

**`paceline.RetryError: ...`**
A call ran out of retries and you didn't pass `fail=`. Pass `fail=lambda resp, outcome: resp.raise_for_status()` to get your client's own error instead, with the response attached.

**`paceline.TimedOut` from `poll`.**
The thing you were waiting for didn't come back within `max_wait`. The exception carries the last reason your probe gave.

**`paceline.GaveUp` from `Steps`.**
A step lost its connection `max_losses` times. The step itself may be what's knocking the server over (too big a transaction, too much memory): look at it before raising `max_losses`.

## Common mistakes

- **Creating the gate inside the function that makes the call.** Make it once, at start-up, and share it.
- **Writing to the database from `run`.** `run` is on a worker thread. Emit the page and write it in your `for` loop instead.
- **Forgetting `timeout=` on the HTTP client.** A call that never returns holds a slot forever.
- **Mapping every exception to `ERROR`.** Bugs then retry three times and fail slowly with a confusing message. Return `None` for anything that isn't a network problem.
- **Using `HeaderPacer` per endpoint.** The allowance belongs to the account. One pacer, many `key=`s.
- **Retrying non-idempotent writes on `ERROR`.** See [Retrying writes](#choosing-settings).
