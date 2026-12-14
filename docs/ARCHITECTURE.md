# paceline architecture

paceline splits a paced ingest into small parts that each do one job and meet at two narrow interfaces: the **gate** (`before`/`after`) and the **outcome** (`Outcome`). The API-specific knowledge lives in one function the caller writes, `classify`. Everything else is reusable.

## Parts and how they connect

```mermaid
flowchart LR
    subgraph caller[Your code]
        workitems[work items<br/>windows, ID ranges]
        classifyfn[classify<br/>response → Outcome]
        sinknode[sink<br/>database, files]
    end
    subgraph paceline
        fanout[fan_out<br/>worker threads]
        pagers[by_cursor / by_page_number / by_offset]
        retrycall[retry.call<br/>RetryPolicy, Backoff]
        gates{{gate<br/>AdaptiveLimiter · HeaderPacer ·<br/>WindowLimit · Interval · Chain}}
        spoolnode[Spool]
        stepsnode[Steps]
        pollnode[poll]
    end
    apinode[(Rate-limited API)]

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
```

| Module | Holds | Depends on |
| --- | --- | --- |
| `outcome.py` | `Outcome` and its four kinds: `ok`, `throttled`, `error`, `other`. | nothing |
| `headers.py` | Case-insensitive header reads, `retry_after` (epoch header, `Retry-After` seconds or HTTP date). | nothing |
| `gates.py` | `AdaptiveLimiter`, `suggest_start`, `HeaderPacer`, `WindowLimit`, `Interval`, `Chain`. | outcome, headers |
| `retry.py` | `call`, `RetryPolicy`, `Backoff`, `RetryError`, `poll`, `TimedOut`. | outcome |
| `parallel.py` | `fan_out`. | nothing |
| `paging.py` | `by_cursor`, `by_page_number`, `by_offset`. | nothing |
| `spool.py` | `Spool`. | nothing |
| `steps.py` | `Steps`, `GaveUp`. | nothing |

The modules never import each other in a loop, and none imports anything outside the standard library. vulndash's test suite checks the second rule (`tests/test_imports.py::test_paceline_stands_alone`) so the package stays liftable.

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

**Threads, not asyncio.** The clients this was built around (FalconPy, httpx's sync client, psycopg) are synchronous, and the consumer usually holds one database connection. Threads let workers block in a gate without colouring every function `async`. `fan_out` brings results back to the caller's thread, so the connection is only ever used from one place.

**Gates are separate from retry.** A gate decides when a call may start; the retry loop decides whether to try again. Keeping them apart means one retry loop serves an adaptive limiter, a header pacer and a fixed window alike, and `Chain` can combine them. The gate gets a say in the wait (`after()` returns one), because only the pacer knows that a 429 paused every caller on the account.

**`classify` is the only API-specific code.** APIs disagree about what a status means: NVD sends 403 when rate limiting, Spotlight answers an expired cursor with 404, FreshService sends a 429 when one endpoint's hidden limit is hit. Rather than options for each, the caller maps a response to one of four kinds. `other` exists so a refusal (403, 404) neither counts as load nor gets retried.

**Concurrency adapts by AIMD.** `AdaptiveLimiter` adds one slot per round of healthy, saturated calls and cuts sharply on pushback, the same shape as TCP congestion control. Growth only happens while every slot is busy, so an idle limiter doesn't drift up to its maximum. Several calls failing at once count as one signal (decreases within a second are merged). Latency is compared only between calls of similar size, because a short last page or a count call would make full pages look slow.

**Learning across runs.** An adaptive limit that restarts at a guess every run wastes the first minutes. `stats()` rows are meant to be saved, and `suggest_start` takes the median of where the last five runs settled, starting lower after a throttled run and ignoring runs held at a lower cap. `HeaderPacer` does the same for per-endpoint limits with `dump()`/`load()`.

**The pool size is fixed; the allowed count moves.** `fan_out` starts `workers` threads once and asks `allowed()` before each item. Shrinking means workers wait instead of exiting, so the limit can rise again without new threads. Each worker reads an item to its end before taking another, because paging cursors expire (Spotlight's after about 15 minutes) and a half-read cursor that sits idle is the usual way to lose one.

**Bounded hand-off.** The queue between workers and the caller holds one result by default. A slow consumer then slows the workers instead of piling pages up in memory: memory stays near one page per worker.

**Work can change shape.** `run` may return replacement items. Spotlight splits a time window in half when its cursor expires; the same mechanism retries an item whole or splits an ID batch around a bad ID. Already-emitted pages come again after a split, so consumers keep one copy by ID.

**Failure recovery is a hook, not a framework.** `Steps` knows nothing about databases: it reruns a step when `is_lost(exc)` says so and calls `recover()`. The caller decides what reconnecting means (vulndash waits for the CNPG primary, retakes its advisory lock and restages from the `Spool`). Steps must be idempotent; a step that loses the connection `max_losses` times gives up, because it may be what is knocking the server over.

**Testable without waiting.** Every component takes `clock` and `sleep`. When none is given, `time.sleep` is looked up at call time, not bound at import, so patching it in a test works.

## How vulndash uses it

| vulndash | paceline |
| --- | --- |
| `falcon._call_with_retry` | `call` with an `AdaptiveLimiter` per endpoint; 429 and 5xx retried after `X-RateLimit-RetryAfter`, else 1 s, 2 s, 4 s |
| `SpotlightSource._parallel` | `fan_out` over time windows, `allowed` from the Spotlight limiter, expired windows split in two |
| `SpotlightSource._stream` | `by_cursor` |
| `throttle.AdaptiveLimiter`, `suggest_start` | re-exported from `gates` |
| `freshservice.Pacer`, `freshservice.request` | `HeaderPacer` with FreshService's header names; `call` with `gate_waits` |
| `assets._pages` | `by_page_number` |
| `sources.Http` | `call` with `Backoff(base=delay)` on 403, 429, 5xx and network errors |
| `sources.RateLimit` (Cisco openVuln) | `WindowLimit` |
| `ingest._Spool` | `Spool` |
| `ingest._Link.call` | `Steps`, with reconnect, lock and restage as `recover` |
| `db.wait_for_database` | `poll` |

Not moved yet: the Trino archive's parallel staging writers (`archive._insert`) and the enrichment loop's per-source delays. They would fit (`fan_out` and `Interval`), but the archive writer was just reworked around Iceberg commit conflicts and is better left to settle first.

## Extending it

- **A new API:** write `classify`. If it reports its allowance in headers, use `HeaderPacer` with its header names; if it publishes fixed limits, `WindowLimit`; if you can't tell, `AdaptiveLimiter`.
- **A new gate:** any object with `before(key, sleep) -> token` and `after(token, outcome) -> float | None`. `after` must be called for every `before`, which `call()` guarantees, even when `classify` raises.
- **A new pager:** a generator over a fetch function that yields non-empty pages and stops on its own end condition.
