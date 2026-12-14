import pytest

from paceline import GaveUp, Spool, Steps, by_cursor, by_link, by_offset, by_page_number


def test_by_cursor():
    pages = {None: ([1, 2], "a"), "a": ([3], "b"), "b": ([], None)}
    assert list(by_cursor(lambda c: pages[c])) == [[1, 2], [3]]


def test_by_page_number():
    data = list(range(7))
    assert list(by_page_number(lambda p: data[(p - 1) * 3:p * 3], 3)) == [[0, 1, 2], [3, 4, 5], [6]]
    assert list(by_page_number(lambda p: [p] * 3, 3, max_pages=2)) == [[1, 1, 1], [2, 2, 2]]


def test_by_offset():
    data = list(range(5))
    assert list(by_offset(lambda o: (data[o:o + 2], len(data)))) == [[0, 1], [2, 3], [4]]


def test_by_link_follows_next_until_the_last_page():
    pages = {
        "https://api.x/items": (["a", "b"], {"Link": '</items?page=2>; rel="next"'}),
        "https://api.x/items?page=2": (["c", "d"], {"Link": '<https://api.x/items?page=3>; rel="next"'}),
        "https://api.x/items?page=3": (["e"], {"Link": '<https://api.x/items>; rel="first"'}),
    }
    fetched = []

    def fetch(url):
        fetched.append(url)
        return pages[url]

    assert list(by_link(fetch, "https://api.x/items")) == [["a", "b"], ["c", "d"], ["e"]]
    assert len(fetched) == 3


def test_by_link_stops_on_a_loop_an_empty_page_or_max_pages():
    loop = lambda url: (["x"], {"Link": f'<{url}>; rel="next"'})  # noqa: E731
    assert list(by_link(loop, "https://a/1")) == [["x"]]
    assert list(by_link(lambda url: ([], {"Link": '<https://a/2>; rel="next"'}), "https://a/1")) == []
    n = [0]

    def endless(url):
        n[0] += 1
        return [n[0]], {"Link": f'<https://a/{n[0] + 1}>; rel="next"'}

    assert list(by_link(endless, "https://a/1", max_pages=3)) == [[1], [2], [3]]


def test_spool_replays_while_it_grows(tmp_path):
    with Spool(str(tmp_path)) as spool:
        spool.add([{"id": 1}])
        assert list(spool) == [[{"id": 1}]]
        spool.add([{"id": 2}, {"id": 3}])
        assert list(spool) == [[{"id": 1}], [{"id": 2}, {"id": 3}]]
        assert len(spool) == 2 and spool.size > 0


def test_spool_needs_a_writable_directory(tmp_path):
    with pytest.raises(OSError):
        Spool(str(tmp_path / "missing"))


class Lost(Exception):
    pass


def test_steps_rerun_after_recovering():
    calls, recovered = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise Lost("connection reset")
        return "done"

    steps = Steps(lambda e: isinstance(e, Lost), lambda: recovered.append(1))
    assert steps.run("saving", flaky) == "done"
    assert len(recovered) == 2


def test_steps_give_up_and_pass_other_errors_through():
    steps = Steps(lambda e: isinstance(e, Lost), lambda: None, max_losses=2)
    with pytest.raises(GaveUp, match="2 times while saving"):
        steps.run("saving", lambda: (_ for _ in ()).throw(Lost("gone")))
    with pytest.raises(KeyError):
        steps.run("saving", lambda: {}["x"])


def test_steps_treat_a_broken_connection_as_lost():
    state = {"broken": True}

    def recover():
        state["broken"] = False

    steps = Steps(lambda e: False, recover, broken=lambda: state["broken"])
    assert steps.run("rebuilding", lambda: 5) == 5
    assert state["broken"] is False
