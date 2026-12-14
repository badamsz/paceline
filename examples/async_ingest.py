"""An asyncio ingest with paceline.aio, against a fake API that pages by Link header.

Run it with `python examples/async_ingest.py`. Swap FakeApi for your async
client (httpx.AsyncClient, aiohttp): the parts that would change are marked
YOUR API.

What it shows:
- aio.fan_out runs one task per category, each paging with aio.by_link
  (the next page's URL is in the Link header, rel="next");
- an AdaptiveLimiter, shared with any threads you have, caps the calls in
  flight; aio.call retries 429s and 5xx, honouring Retry-After;
- the pages are written in parallel by aio.drain, each writer task keeping
  its own slot (a staging list here, a staging table or connection in real
  life), and moved to the target in one step at the end.
"""
import asyncio
import contextlib
import random
from urllib.parse import parse_qs, urlparse

import paceline
from paceline import aio


class FakeApi:
    """YOUR API: GET /items?category=c&page=n, 25 items a page, a Link header
    to the next page, and the occasional 429 or 503."""

    def __init__(self, per_category: int = 120, page: int = 25, seed: int = 11):
        self.per_category, self.page = per_category, page
        self.rand = random.Random(seed)

    async def get(self, url: str) -> dict:
        await asyncio.sleep(0)  # a real client awaits the network here
        roll = self.rand.random()
        if roll < 0.04:
            return {"status": 429, "headers": {"Retry-After": "0"}}
        if roll < 0.07:
            return {"status": 503, "headers": {}}
        q = parse_qs(urlparse(url).query)
        category, page = q["category"][0], int(q.get("page", ["1"])[0])
        start = (page - 1) * self.page
        end = min(self.per_category, start + self.page)
        rows = [{"id": f"{category}-{i}"} for i in range(start, end)]
        headers = {}
        if end < self.per_category:
            headers["Link"] = f'</items?category={category}&page={page + 1}>; rel="next"'
        return {"status": 200, "headers": headers, "rows": rows}


def classify(resp: dict, exc) -> paceline.Outcome | None:
    """YOUR API: what each response means to the gates and the retry loop."""
    if exc is not None:
        return None
    code = resp["status"]
    kind = (paceline.OK if code == 200 else paceline.THROTTLED if code == 429
            else paceline.ERROR if code >= 500 else paceline.OTHER)
    return paceline.Outcome(kind, code, resp["headers"], wait=paceline.retry_after(resp["headers"]),
                            items=len(resp.get("rows", [])))


async def ingest(api: FakeApi, categories: list[str], max_concurrency: int = 4, writers: int = 3) -> list[dict]:
    limiter = paceline.AdaptiveLimiter("items", start=2, maximum=max_concurrency)
    policy = paceline.RetryPolicy(retries=5, backoff=paceline.Backoff(base=0, factor=1))

    async def read(category, emit):
        async def fetch(url):
            resp = await aio.call(lambda: api.get(url), classify, gate=limiter, policy=policy)
            return resp["rows"], resp["headers"]

        async for rows in aio.by_link(fetch, f"https://api.example.com/items?category={category}"):
            if not await emit(rows):
                return None
        return None

    stages: list[list[dict]] = [[] for _ in range(writers)]

    async def write(rows, slot):
        await asyncio.sleep(0)  # a real writer awaits an INSERT here
        stages[slot].extend(rows)

    pages = aio.fan_out(categories, read, workers=max_concurrency, allowed=lambda: limiter.current)
    async with contextlib.aclosing(pages):
        await aio.drain(pages, write, workers=writers)
    return [row for stage in stages for row in stage]  # one move into the target


if __name__ == "__main__":
    rows = asyncio.run(ingest(FakeApi(), ["disks", "nics", "gpus", "fans"]))
    print(f"{len(rows)} rows, {len({r['id'] for r in rows})} distinct")
