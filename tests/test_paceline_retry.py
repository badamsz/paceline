import pytest
from paceline_fakeclock import Clock

from paceline import AdaptiveLimiter, Backoff, HeaderPacer, Outcome, RetryError, RetryPolicy, TimedOut, call, poll

@pytest.fixture
def clock():
    return Clock()


def by_status(resp, exc):
    if exc is not None:
        return Outcome("error") if isinstance(exc, ConnectionError) else None
    code, headers = resp
    kind = "ok" if code == 200 else "throttled" if code == 429 else "error" if code >= 500 else "other"
    return Outcome(kind, code, headers, wait=float(headers["Retry-After"]) if "Retry-After" in headers else None)


def responses(*items):
    items = list(items)

    def fn():
        item = items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item
    return fn


def test_retries_with_backoff_then_succeeds(clock):
    fn = responses((503, {}), ConnectionError("reset"), (200, {}))
    tries = []
    assert call(fn, by_status, policy=RetryPolicy(retries=3, backoff=Backoff(base=2)), sleep=clock.sleep,
                on_retry=lambda n, o, w: tries.append((n, o.kind, w))) == (200, {})
    assert tries == [(1, "error", 2), (2, "error", 4)] and clock.slept == [2, 4]


def test_server_wait_wins_over_backoff(clock):
    fn = responses((429, {"Retry-After": "7"}), (200, {}))
    call(fn, by_status, sleep=clock.sleep)
    assert clock.slept == [7.0]


def test_gives_up_with_fail_or_retry_error(clock):
    with pytest.raises(KeyError):
        call(responses((400, {})), by_status, sleep=clock.sleep, fail=lambda r, o: (_ for _ in ()).throw(KeyError(o.status)))
    with pytest.raises(RetryError) as err:
        call(responses((503, {}), (503, {})), by_status, policy=RetryPolicy(retries=1), sleep=clock.sleep)
    assert err.value.outcome.status == 503
    # A wait longer than max_wait isn't waited out.
    with pytest.raises(RetryError):
        call(responses((429, {"Retry-After": "600"})), by_status, policy=RetryPolicy(max_wait=60), sleep=clock.sleep)
    assert clock.slept == [1]


def test_exceptions_classify_cannot_place_propagate(clock):
    with pytest.raises(ZeroDivisionError):
        call(responses(ZeroDivisionError()), by_status, sleep=clock.sleep)
    # A network error that runs out of retries is raised as itself.
    with pytest.raises(ConnectionError):
        call(responses(ConnectionError(), ConnectionError()), by_status, policy=RetryPolicy(retries=1),
             sleep=clock.sleep)


def test_gate_hears_every_outcome(clock):
    lim = AdaptiveLimiter("x", 4, 4, clock=clock)
    call(responses((500, {}), (200, {})), by_status, gate=lim, sleep=clock.sleep)
    s = lim.stats()
    assert s["calls"] == 2 and s["errors"] == 1 and lim._in_flight == 0


def test_gate_waits_lets_the_pacer_hold_the_retry(clock):
    pacer = HeaderPacer(clock)
    fn = responses((429, {"Retry-After": "3"}), (200, {}))
    call(fn, by_status, gate=pacer, key="GET /x", sleep=clock.sleep, policy=RetryPolicy(gate_waits=True))
    assert clock.slept == [3]  # slept once, inside the pacer, not again in call()


def test_poll_backs_off_until_ready(clock):
    answers = [None, None, "conn"]
    assert poll(lambda: (answers.pop(0), "down"), 300, sleep=clock.sleep, clock=clock) == "conn"
    assert clock.slept == [1, 2]
    with pytest.raises(TimedOut, match="down"):
        poll(lambda: (None, "down"), 10, sleep=clock.sleep, clock=clock)
