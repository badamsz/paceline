# paceline architecture

paceline splits a paced ingest into small parts that each do one job and meet at two narrow interfaces: the **gate** (`before`/`after`) and the **outcome** (`Outcome`). The API-specific knowledge lives in one function the caller writes, `classify`. Everything else is reusable.

## Parts and how they connect

```mermaid
flowchart LR
    subgraph caller[Your code]
        workitems[work items<br/>windows, ID ranges]
        classifyfn[classify<br/>response → Outcome]
        sinknode[sink<br/>database, files]
        rowsnode[rows to write<br/>database cursor]
    end
    subgraph paceline
        fanout[fan_out<br/>worker threads]
        drainnode[drain<br/>worker threads]
        pagers[by_cursor / by_page_number /<br/>by_offset / by_link]
        retrycall[retry.call<br/>RetryPolicy, Backoff]
        gates{{gate<br/>AdaptiveLimiter · HeaderPacer ·<br/>WindowLimit · Interval · Chain}}
        spoolnode[Spool]
        stepsnode[Steps]
        pollnode[poll]
    end
    apinode[(Rate-limited API)]
    storenode[(Write target<br/>database, warehouse)]

    workitems --> fanout --> pagers --> retrycall
    retrycall -- before --> gates
    retrycall --> apinode
    apinode --> classifyfn --> retrycall
    retrycall -- "after(Outcome)" --> gates
    gates -. current limit .-> fanout
    fanout -- pages, on your thread --> sinknode
    fanout -- pages --> spoolnode
    stepsnode -- rerun step, recover --> sinknode
    spoolnode -. replay after a loss .-> sinknode
    pollnode -. reconnect .-> sinknode
    rowsnode -- batches, read lazily --> drainnode
    drainnode -- "run(batch, slot)" --> storenode
```

`paceline.aio` has asyncio versions of the parts that wait (`call`, `poll`, `fan_out`, `drain`, the pagers, `Steps.arun`) and shares everything else: the gates, `Outcome`, `classify`, `Spool` and the header helpers.

| Module | Holds | Depends on |
| --- | --- | --- |
| `outcome.py` | `Outcome` and its four kinds: `ok`, `throttled`, `error`, `other`. | nothing |
| `headers.py` | Case-insensitive header reads, `retry_after` (epoch header, `Retry-After` seconds or HTTP date), `links` and `next_link` (RFC 8288 `Link`). | nothing |
| `gates.py` | `AdaptiveLimiter`, `suggest_start`, `HeaderPacer`, `WindowLimit`, `Interval`, `Chain`; each with `before` and `abefore`. | outcome, headers (and aio, at call time, for `Chain.abefore`) |
| `retry.py` | `call`, `RetryPolicy`, `Backoff`, `RetryError`, `poll`, `TimedOut`. | outcome |
| `parallel.py` | `fan_out`, `drain`. | nothing |
| `paging.py` | `by_cursor`, `by_page_number`, `by_offset`, `by_link`. | headers |
| `aio.py` | `gate_before`, and async `call`, `poll`, `fan_out`, `drain`, `by_cursor`, `by_page_number`, `by_offset`, `by_link`. | outcome, retry, headers |
| `spool.py` | `Spool`. | nothing |
| `steps.py` | `Steps`, `GaveUp`. | nothing |

The modules never import each other in a loop at import time (`Chain.abefore` imports `aio` inside the method), and none imports anything outside the standard library. `tests/test_paceline_stdlib_only.py` checks the second rule, so the package drops into any project.

## One call, step by step

```mermaid
sequenceDiagram
    participant W as worker thread
    participant C as retry.call
    participant G as gate
    participant A as API
    W->>C: call(fn, classify, gate, policy)
    loop until ok or give up
        C->>G: before(key, sleep)
        Note over G: blocks while full or paused
        C->>A: fn()
        A-->>C: response or exception
        C->>C: classify → Outcome (+ latency)
        C->>G: after(token, outcome)
        G-->>C: wait or None
        alt ok
            C-->>W: result
        else retryable and retries left
            C->>C: sleep(gate wait, else server wait, else backoff)
        else give up
            C-->>W: re-raise, or fail(result, outcome)
        end
    end
```

Every attempt reports to the gate, retries included. That is what lets a limiter see a burst of 429s, and a pacer learn an endpoint's limit, even when the retries then succeed.

## Design decisions

**Threads, not asyncio.** The clients this was built around (vendor SDKs, httpx's sync client, psycopg) are synchronous, and the consumer usually holds one database connection. Threads let workers block in a gate without colouring every function `async`. `fan_out` brings results back to the caller's thread, so the connection is only ever used from one place.

**Gates are separate from retry.** A gate decides when a call may start; the retry loop decides whether to try again. Keeping them apart means one retry loop serves an adaptive limiter, a header pacer and a fixed window alike, and `Chain` can combine them. The gate gets a say in the wait (`after()` returns one), because only the pacer knows that a 429 paused every caller on the account.

**`classify` is the only API-specific code.** APIs disagree about what a status means: NVD sends 403 when rate limiting, one search API answers an expired cursor with 404, a helpdesk API sends a 429 when one endpoint's hidden limit is hit. Rather than options for each, the caller maps a response to one of four kinds. `other` exists so a refusal (403, 404) neither counts as load nor gets retried.

**Concurrency adapts by AIMD.** `AdaptiveLimiter` adds one slot per round of healthy, saturated calls and cuts sharply on pushback, the same shape as TCP congestion control. Growth only happens while every slot is busy, so an idle limiter doesn't drift up to its maximum. Several calls failing at once count as one signal (decreases within a second are merged). Latency is compared only between calls of similar size, because a short last page or a count call would make full pages look slow.

**Learning across runs.** An adaptive limit that restarts at a guess every run wastes the first minutes. `stats()` rows are meant to be saved, and `suggest_start` takes the median of where the last five runs settled, starting lower after a throttled run and ignoring runs held at a lower cap. `HeaderPacer` does the same for per-endpoint limits with `dump()`/`load()`.

**The pool size is fixed; the allowed count moves.** `fan_out` starts `workers` threads once and asks `allowed()` before each item. Shrinking means workers wait instead of exiting, so the limit can rise again without new threads. Each worker reads an item to its end before taking another, because paging cursors expire (some after about 15 minutes) and a half-read cursor that sits idle is the usual way to lose one.

**Writes go the other way: drain.** `fan_out` takes its items up front, which suits a few hundred time windows but not millions of rows. `drain` reads its items lazily on the caller's thread (so they can come straight off a database cursor, which isn't thread-safe) and hands them to workers through a queue sized so that at most `backlog` are read and unfinished. Each worker keeps a fixed slot number, so a per-worker resource needs no pool or lock: giving each slot its own staging table is what stops parallel INSERTs into a table format with optimistic commits (such as Iceberg) from losing commits to each other. A failure stops the reading at once but lets running items finish, so nothing is left half-sent when `drain` raises.

**Bounded hand-off.** The queue between workers and the caller holds one result by default. A slow consumer then slows the workers instead of piling pages up in memory: memory stays near one page per worker.

**Work can change shape.** `run` may return replacement items. A windowed export splits a time window in half when its cursor expires; the same mechanism retries an item whole or splits an ID batch around a bad ID. Already-emitted pages come again after a split, so consumers keep one copy by ID.

**Failure recovery is a hook, not a framework.** `Steps` knows nothing about databases: it reruns a step when `is_lost(exc)` says so and calls `recover()`. The caller decides what reconnecting means (for example: wait for the database primary, retake an advisory lock and restage from the `Spool`). Steps must be idempotent; a step that loses the connection `max_losses` times gives up, because it may be what is knocking the server over.

**asyncio beside threads, not instead.** Async clients are common enough to support, but rewriting the threaded core as async would push `async` into every sync caller. So `aio` is a second front end over the same state. The rule that makes it possible: a gate holds its lock only to read and book state, never while waiting. Each gate splits its wait into a booking step that returns the seconds to wait (`HeaderPacer.reserve`, `Interval.reserve`, `AdaptiveLimiter.try_acquire`) and a sleep, which is `time.sleep` in `before` and `await asyncio.sleep` in `abefore`. One gate can then serve threads and tasks at once. `AdaptiveLimiter` has nothing to book while it's full, so an async caller polls for a slot every `POLL_S` (50 ms) instead of waiting on the condition the threads use; a pause is still one sleep. The retry rules (`_retry_wait`, `_give_up`) are shared, so a sync and an async call give up in the same cases. A gate without `abefore` runs its `before` in a worker thread (`aio.gate_before`), so home-made gates keep working.

**Testable without waiting.** Every component takes `clock` and `sleep` (an async `sleep` in `aio` and `abefore`). When none is given, `time.sleep` or `asyncio.sleep` is looked up at call time, not bound at import, so patching it in a test works. The async tests run each case with `asyncio.run`, so they need no pytest plugin.

## Typical uses

| Job | paceline |
| --- | --- |
| A search API with per-endpoint rate headers | `call` with an `AdaptiveLimiter` per endpoint; 429 and 5xx retried after the server's retry time, else 1 s, 2 s, 4 s |
| A big export split into time windows | `fan_out` over the windows, `allowed` from the limiter, a window whose cursor expires split in two |
| Each window's cursor pagination | `by_cursor` |
| A helpdesk or asset API sharing a per-minute allowance with other integrations | `HeaderPacer` with that API's header names; `call` with `gate_waits` |
| Page-numbered listings | `by_page_number` |
| Public feeds that refuse with 403 or 429 when busy | `call` with `Backoff(base=delay)` on 403, 429, 5xx and network errors |
| A vendor API with per-second and per-minute caps | `WindowLimit` |
| Keeping fetched pages to restage after a lost database connection | `Spool`, and `Steps` with reconnect and restage as `recover` |
| Waiting for a database to come back after a restart | `poll` |
| Writing millions of rows to a warehouse in parallel | `drain`, one staging table per slot, batches built from a database cursor on the caller's thread |
| Enrichment lookups against several sources | `Interval` per source (for example 6.2 s between NVD calls without a key, 0.7 s with one); lookups answered from a local cache aren't held up |

## Extending it

- **A new API:** write `classify`. If it reports its allowance in headers, use `HeaderPacer` with its header names; if it publishes fixed limits, `WindowLimit`; if you can't tell, `AdaptiveLimiter`.
- **A new gate:** any object with `before(key, sleep) -> token` and `after(token, outcome) -> float | None`. `after` must be called for every `before`, which `call()` and `aio.call()` guarantee, even when `classify` raises or the task is cancelled. For async callers, add `async abefore(key, sleep)` that books under the lock and awaits outside it; without one, `aio` runs `before` in a thread.
- **A new pager:** a generator over a fetch function that yields non-empty pages and stops on its own end condition, and the same as an async generator in `aio.py` (the two are kept side by side so their stop rules can't drift apart).
