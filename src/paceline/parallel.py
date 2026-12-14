"""Fetch work items on worker threads, hand results to the caller's thread.

fan_out() is the engine behind a paced, parallel ingest:

- A fixed pool of worker threads takes items (time windows, ID batches,
  partitions) from a queue. allowed() says how many may run at once right
  now, typically an AdaptiveLimiter's current limit, so the pool shrinks and
  grows with the API without starting or stopping threads.
- Each item is read to the end before a worker takes another, so a paging
  cursor is never left idle (cursors that expire are common).
- run(item, emit) emits results as it goes. They come out of fan_out() on
  the caller's thread, which can own a database connection or other state
  that isn't thread-safe. The hand-off queue holds `buffer` results, so
  memory stays near one result per worker however slow the consumer is.
- run() can return replacement items instead of finishing, such as an item
  split in two after its cursor expired; they go back on the queue.
- The first exception in a worker stops the rest and is raised from the
  caller's loop. Closing the generator early (break) stops the workers too.

drain() is the other direction, for writes: the caller's thread produces
items (rows read from a database cursor, built into batches) and worker
threads send them. Items are read lazily, so a stream of millions never sits
in memory, and at most `backlog` are built and not yet finished.
"""
import queue
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from typing import Any

Emit = Callable[[Any], bool]
_END = object()


def fan_out(items: Iterable, run: Callable[[Any, Emit], Iterable | None], *, workers: int,
            allowed: Callable[[], int] | None = None, on_idle: Callable[[], None] | None = None,
            idle_every: float = 5.0, buffer: int = 1, name: str = "paceline", poll: float = 0.2) -> Iterator:
    """Yield everything run() emits for the items, on the caller's thread.

    run(item, emit) does one item. emit(value) hands a result over and
    returns False once the fan-out is stopping, when run should return.
    run returns None when the item is done, or an iterable of items to do
    instead (possibly empty). workers is the thread count, the most that can
    ever run at once; allowed() caps it from moment to moment. on_idle() is
    called every idle_every seconds that pass without a result, for progress
    reports. poll is how often a waiting worker looks for room again.
    """
    work: queue.Queue = queue.Queue()
    pending = 0
    for item in items:
        work.put(item)
        pending += 1
    if pending == 0:
        return
    out: queue.Queue = queue.Queue(maxsize=max(1, buffer))
    stop = threading.Event()
    lock = threading.Lock()
    state = {"open": pending, "active": 0}

    def put(message) -> bool:
        while not stop.is_set():
            try:
                out.put(message, timeout=0.5)
                return True
            except queue.Full:
                continue
        return False

    def emit(value) -> bool:
        return put(("item", value))

    def take():
        while not stop.is_set():
            with lock:
                if state["open"] == 0:
                    return _END
                room = allowed() if allowed is not None else workers
                if state["active"] < room:
                    try:
                        item = work.get_nowait()
                    except queue.Empty:
                        item = _END
                    if item is not _END:
                        state["active"] += 1
                        return item
            time.sleep(poll)
        return _END

    def worker():
        while (item := take()) is not _END:
            try:
                more = run(item, emit)
                more = list(more) if more is not None else []
            except BaseException as exc:
                put(("error", exc))
                stop.set()
                return
            if stop.is_set():
                return
            with lock:
                state["active"] -= 1
                for m in more:
                    work.put(m)
                state["open"] += len(more) - 1
                last = state["open"] == 0
            if last:
                put(("done", None))

    threads = [threading.Thread(target=worker, name=f"{name}-{i}", daemon=True) for i in range(max(1, workers))]
    for t in threads:
        t.start()
    try:
        while True:
            try:
                kind, value = out.get(timeout=idle_every)
            except queue.Empty:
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
        for t in threads:
            t.join(timeout=1)


def drain(items: Iterable, run: Callable[[Any, int], Any], *, workers: int, backlog: int | None = None,
          after_each: Callable[[], None] | None = None, name: str = "paceline", poll: float = 0.5) -> int:
    """Run run(item, slot) for every item on `workers` threads; return how many ran.

    items is read on the caller's thread, one at a time, so it can be a
    generator over a database cursor. slot is the worker's number, 0 to
    workers - 1, and a worker keeps its number, so per-worker resources (a
    connection, a staging table) can be indexed by it without locking.
    backlog caps the items taken from `items` and not yet finished, queued or
    running (default workers * 2), which bounds memory. after_each() runs on
    the caller's thread after each item is handed over, for progress reports.

    The first exception in run() stops the hand-over: no further item is read
    or started, the items already running finish, and the exception is raised
    here. An exception from `items` or after_each() does the same.
    """
    workers = max(1, workers)
    backlog = max(workers, backlog if backlog is not None else workers * 2)
    work: queue.Queue = queue.Queue(maxsize=max(1, backlog - workers))  # 0 would mean unbounded
    stop = threading.Event()
    failed: list[BaseException] = []
    lock = threading.Lock()
    done = [0]

    def worker(slot: int):
        while True:
            item = work.get()
            if item is _END:
                return
            if stop.is_set():
                continue  # drop what was queued before the failure
            try:
                run(item, slot)
            except BaseException as exc:
                with lock:
                    failed.append(exc)
                stop.set()
                continue
            with lock:
                done[0] += 1

    def put(message) -> bool:
        while True:
            if stop.is_set() and message is not _END:
                return False
            try:
                work.put(message, timeout=poll)
                return True
            except queue.Full:
                continue

    threads = [threading.Thread(target=worker, args=(i,), name=f"{name}-{i}", daemon=True) for i in range(workers)]
    for t in threads:
        t.start()
    try:
        for item in items:
            if not put(item):
                break
            if after_each is not None:
                after_each()
    except BaseException as exc:
        with lock:
            failed.insert(0, exc)
        stop.set()
    finally:
        for _ in threads:
            put(_END)
        for t in threads:
            t.join()
    if failed:
        raise failed[0]
    return done[0]
