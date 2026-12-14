import threading
import time

import pytest

from paceline import drain, fan_out


def test_results_come_back_on_the_callers_thread():
    caller = threading.get_ident()
    seen_threads = set()

    def run(item, emit):
        seen_threads.add(threading.get_ident())
        for i in range(3):
            emit((item, i))

    got = []
    for value in fan_out(range(5), run, workers=3):
        assert threading.get_ident() == caller
        got.append(value)
    assert sorted(got) == [(a, b) for a in range(5) for b in range(3)]
    assert caller not in seen_threads


def test_items_can_be_split_and_requeued():
    def run(item, emit):
        lo, hi = item
        if hi - lo > 2:
            mid = (lo + hi) // 2
            return [(lo, mid), (mid, hi)]
        for n in range(lo, hi):
            emit(n)

    assert sorted(fan_out([(0, 20)], run, workers=4)) == list(range(20))


def test_allowed_caps_how_many_run_at_once():
    lock, now, peak = threading.Lock(), [0], [0]

    def run(item, emit):
        with lock:
            now[0] += 1
            peak[0] = max(peak[0], now[0])
        time.sleep(0.02)
        with lock:
            now[0] -= 1
        emit(item)

    assert sorted(fan_out(range(12), run, workers=6, allowed=lambda: 2, poll=0.005)) == list(range(12))
    assert peak[0] <= 2


def test_a_worker_error_is_raised_and_stops_the_rest():
    def run(item, emit):
        if item == 3:
            raise ValueError("bad item")
        emit(item)

    with pytest.raises(ValueError, match="bad item"):
        list(fan_out(range(10), run, workers=2))


def test_closing_early_stops_the_workers():
    def run(item, emit):
        for i in range(1000):
            if not emit(i):
                return None

    gen = fan_out([1, 2], run, workers=2, name="early")
    assert next(gen) is not None
    gen.close()
    time.sleep(0.6)
    assert not [t for t in threading.enumerate() if t.name.startswith("early-")]


def test_no_items_yields_nothing():
    assert list(fan_out([], lambda i, e: None, workers=2)) == []


def test_on_idle_is_called_while_waiting():
    idle = []

    def run(item, emit):
        time.sleep(0.15)
        emit(item)

    assert list(fan_out([1], run, workers=1, on_idle=lambda: idle.append(1), idle_every=0.05)) == [1]
    assert idle


# -- drain -------------------------------------------------------------------------


def test_drain_runs_every_item_and_counts_them():
    seen, lock = [], threading.Lock()

    def run(item, slot):
        with lock:
            seen.append(item)

    assert drain(range(100), run, workers=4) == 100
    assert sorted(seen) == list(range(100))


def test_drain_slots_are_per_worker_and_never_shared():
    busy, lock, clash = set(), threading.Lock(), []

    def run(item, slot):
        assert 0 <= slot < 3
        with lock:
            if slot in busy:
                clash.append(slot)
            busy.add(slot)
        time.sleep(0.002)
        with lock:
            busy.discard(slot)

    drain(range(60), run, workers=3)
    assert clash == []


def test_drain_reads_items_lazily_and_bounds_the_backlog():
    taken, finished, lock, peak = [0], [0], threading.Lock(), [0]

    def items():
        for i in range(50):
            with lock:
                taken[0] += 1
                peak[0] = max(peak[0], taken[0] - finished[0])
            yield i

    def run(item, slot):
        time.sleep(0.003)
        with lock:
            finished[0] += 1

    assert drain(items(), run, workers=2, backlog=4) == 50
    # backlog 4: 2 running and 2 queued, plus the one being handed over.
    assert peak[0] <= 5


def test_drain_items_run_off_the_callers_thread_and_after_each_on_it():
    me, run_threads, tick_threads = threading.get_ident(), set(), set()
    drain(range(10), lambda i, s: run_threads.add(threading.get_ident()), workers=2,
          after_each=lambda: tick_threads.add(threading.get_ident()))
    assert me not in run_threads
    assert tick_threads == {me}


def test_drain_stops_reading_after_a_failure_and_raises_it():
    read = [0]

    def items():
        for i in range(10_000):
            read[0] += 1
            yield i

    def run(item, slot):
        if item == 5:
            raise ValueError("bad batch")
        time.sleep(0.001)

    with pytest.raises(ValueError, match="bad batch"):
        drain(items(), run, workers=2, backlog=4)
    assert read[0] < 100


def test_drain_raises_an_error_from_the_items_and_waits_for_running_ones():
    finished, active = [], [0]

    def items():
        yield 1
        yield 2
        time.sleep(0.005)  # both started
        raise RuntimeError("cursor lost")

    def run(item, slot):
        active[0] += 1
        time.sleep(0.02)
        finished.append(item)
        active[0] -= 1

    with pytest.raises(RuntimeError, match="cursor lost"):
        drain(items(), run, workers=2)
    # Already-started items ran to the end before drain returned.
    assert sorted(finished) == [1, 2] and active[0] == 0
    assert not [t for t in threading.enumerate() if t.name.startswith("paceline-") and t.is_alive()]


def test_drain_with_no_items_returns_zero():
    assert drain([], lambda i, s: None, workers=3) == 0
