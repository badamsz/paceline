import threading
import time

import pytest

from paceline import fan_out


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
