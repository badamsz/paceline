"""A complete paced, parallel ingest with paceline, against a fake API.

Run it with `python examples/paced_ingest.py`. Swap FakeApi for your client:
the parts that would change are marked YOUR API.

What it shows:
- the work is cut into items (here, ID ranges) that worker threads page
  through with a cursor, each item read to its end;
- an AdaptiveLimiter sets how many items are in flight and backs off on 429s;
- retry.call retries 429s and 5xx, honouring Retry-After;
- an item whose cursor expires is split in two and requeued;
- pages arrive on the main thread, which writes them to a sink (a list here,
  a database in real life) and spools them so a lost sink can be refilled;
- Steps reruns the final save if the sink drops out.
"""
import random
import threading

import paceline


class CursorExpired(Exception):
    pass


class FakeApi:
    """YOUR API: pages of records by ID range, with a cursor, a rate limit
    and the occasional expired cursor."""

    def __init__(self, records: int = 2000, page: int = 50, seed: int = 7):
        self.records, self.page = records, page
        self.rand = random.Random(seed)
        self.lock = threading.Lock()

    def get(self, lo: int, hi: int, cursor: int | None) -> dict:
        with self.lock:
            roll = self.rand.random()
        if roll < 0.03:
            return {"status": 429, "headers": {"Retry-After": "0"}}
        if roll < 0.05:
            return {"status": 503, "headers": {}}
        if roll < 0.06 and cursor is not None:
            return {"status": 404, "headers": {}, "error": "cursor expired"}
        start = lo if cursor is None else cursor
        end = min(hi, start + self.page)
        rows = [{"id": i} for i in range(start, end)]
        return {"status": 200, "headers": {"X-RateLimit-Remaining": "900", "X-RateLimit-Limit": "1000"},
                "rows": rows, "next": end if end < hi else None}


def classify(resp: dict, exc) -> paceline.Outcome | None:
    """YOUR API: what each response means to the gates and the retry loop."""
    if exc is not None:
        return paceline.Outcome(paceline.ERROR) if isinstance(exc, ConnectionError) else None
    code = resp["status"]
    kind = (paceline.OK if code == 200 else paceline.THROTTLED if code == 429
            else paceline.ERROR if code >= 500 else paceline.OTHER)
    return paceline.Outcome(kind, code, resp["headers"], wait=paceline.retry_after(resp["headers"]),
                            items=len(resp.get("rows", [])))


def fail(resp: dict, outcome: paceline.Outcome):
    if resp.get("error") == "cursor expired":
        raise CursorExpired()
    raise RuntimeError(f"API call failed with {outcome.status}")


def ingest(api: FakeApi, max_concurrency: int = 8, sink: list | None = None) -> list:
    limiter = paceline.AdaptiveLimiter("items", start=2, maximum=max_concurrency)
    policy = paceline.RetryPolicy(retries=4, backoff=paceline.Backoff(base=0.01, cap=0.1))

    def page(item, cursor):
        lo, hi = item
        resp = paceline.call(lambda: api.get(lo, hi, cursor), classify, gate=limiter, policy=policy,
                             fail=fail, on_retry=lambda *_: limiter.note_retry())
        return resp["rows"], resp["next"]

    def run(item, emit):
        try:
            for rows in paceline.by_cursor(lambda cursor: page(item, cursor)):
                if not emit(rows):
                    return None
        except CursorExpired:
            lo, hi = item
            if hi - lo < 2:
                raise
            mid = (lo + hi) // 2
            return [(lo, mid), (mid, hi)]  # pages already emitted come again: keep one copy downstream
        return None

    items = [(lo, min(api.records, lo + 250)) for lo in range(0, api.records, 250)]
    sink = [] if sink is None else sink
    seen: set[int] = set()
    with paceline.Spool() as spool:
        for rows in paceline.fan_out(items, run, workers=max_concurrency, allowed=lambda: limiter.current):
            spool.add(rows)
            sink.extend(r for r in rows if r["id"] not in seen)
            seen.update(r["id"] for r in rows)

        # The final save, rerun if the sink drops out; on a rerun it is refilled from the spool.
        def save():
            if not sink:
                for rows in spool:
                    sink.extend(rows)
            return len({r["id"] for r in sink})

        saved = paceline.Steps(lambda e: isinstance(e, ConnectionError), recover=sink.clear).run("saving", save)
    print(f"saved {saved} records; API stats: {limiter.stats()}")
    return sink


if __name__ == "__main__":
    ingest(FakeApi())
