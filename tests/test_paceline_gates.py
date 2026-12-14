import pytest
from paceline_fakeclock import Clock

from paceline import (AdaptiveLimiter, Chain, HeaderPacer, Interval, Outcome, WindowLimit,
                      suggest_start)


@pytest.fixture
def clock():
    return Clock()


def test_limiter_grows_when_saturated_and_healthy(clock):
    lim = AdaptiveLimiter("x", 2, 8, clock=clock)
    clock.t += 20  # past the cooldown
    for _ in range(10):
        lim.acquire()
        lim.acquire()
        lim.release("ok", 0.1)
        lim.release("ok", 0.1)
    assert lim.current > 2


def test_limiter_halves_and_pauses_on_429(clock):
    lim = AdaptiveLimiter("x", 8, 8, clock=clock)
    lim.before("x")
    lim.after(None, Outcome("throttled", 429, wait=3.0))
    assert lim.current == 4 and lim.throttled == 1
    assert lim._pause_until == pytest.approx(clock.t + 3)


def test_limiter_backs_off_when_headers_run_low(clock):
    lim = AdaptiveLimiter("x", 8, 8, clock=clock, remaining_header="RateLimit-Remaining",
                          limit_header="RateLimit-Limit")
    lim.acquire()
    lim.release("ok", 0.1, {"RateLimit-Remaining": "5", "RateLimit-Limit": "100"})
    assert lim.current == 7 and lim.stats()["min_rate_remaining"] == 5


def test_suggest_start():
    clean = {"calls": 10, "end_limit": 7, "peak_limit": 8, "max_limit": 8, "throttled": 0}
    hit = {**clean, "throttled": 2}
    assert suggest_start([], 4, 8) == 4
    assert suggest_start([clean] * 3, 4, 8) == 7
    assert suggest_start([hit, hit, clean], 4, 8) == 4


def limited(total, remaining):
    return {"X-RateLimit-Limit": str(total), "X-RateLimit-Remaining": str(remaining)}


def test_header_pacer_spaces_calls_as_the_allowance_runs_low(clock):
    p = HeaderPacer(clock)
    p.observe("e", 200, limited(120, 100))
    assert p.wait("e", clock.sleep) == 0
    p.observe("e", 200, limited(120, 12))  # at the reserve: the refill rate
    p.wait("e", clock.sleep)
    assert p.wait("e", clock.sleep) == pytest.approx(0.5)


def test_header_pacer_learns_endpoint_limits(clock):
    p = HeaderPacer(clock, name="Test")
    for _ in range(20):
        p.before("GET /a", clock.sleep)
        p.after("GET /a", Outcome("ok", 200, limited(500, 450)))
        clock.t += 1
    assert p.after("GET /a", Outcome("throttled", 429, {"Retry-After": "4", **limited(500, 440)})) == 4.0
    assert p.dump() == {"GET /a": 17}
    q = HeaderPacer(clock)
    q.load({"GET /a": 17, "bad": "x", "zero": 0})
    assert q.limits == {"GET /a": 17}


def test_window_limit(clock):
    w = WindowLimit(per_second=2, per_minute=3, clock=clock, sleep=clock.sleep)
    for _ in range(3):
        w.before()
    assert clock.slept == [1]
    w.before()
    assert clock.slept[-1] == pytest.approx(59.25)


def test_interval(clock):
    gap = Interval(2.0, clock=clock)
    gap.before("", clock.sleep)
    gap.before("", clock.sleep)
    clock.t += 5
    gap.before("", clock.sleep)
    assert clock.slept == [2.0]


def test_chain_reports_to_every_gate_and_takes_the_longest_wait(clock):
    seen = []

    class Rec:
        def __init__(self, name, wait):
            self.name, self.wait = name, wait

        def before(self, key, sleep=None):
            seen.append(("before", self.name))
            return self.name

        def after(self, token, outcome):
            seen.append(("after", token))
            return self.wait

    chain = Chain(Rec("a", 1.0), Rec("b", None), Rec("c", 3.0))
    tokens = chain.before("k")
    assert chain.after(tokens, Outcome("ok")) == 3.0
    assert seen == [("before", "a"), ("before", "b"), ("before", "c"),
                    ("after", "c"), ("after", "b"), ("after", "a")]


def test_outcome_rejects_unknown_kinds():
    with pytest.raises(ValueError):
        Outcome("fine")
