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
