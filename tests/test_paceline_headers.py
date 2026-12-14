from paceline import header, links, next_link, number, retry_after


def test_header_any_case():
    assert header({"X-RateLimit-Remaining": "5"}, "x-ratelimit-remaining") == "5"
    assert header(None, "x") is None and header({}, "x") is None


def test_number():
    assert number({"Retry-After": "7"}, "retry-after") == 7
    assert number({"Retry-After": "2.5"}, "Retry-After") == 2
    assert number({"Retry-After": ""}, "Retry-After") is None
    assert number({"Retry-After": "soon"}, "Retry-After") is None


def test_retry_after_forms():
    assert retry_after({"X-RateLimit-RetryAfter": "1010"}, now=1000) == 10
    assert retry_after({"X-RateLimit-RetryAfter": "990"}, now=1000) == 0
    assert retry_after({"retry-after": "3"}) == 3
    # An HTTP date, 30 seconds after now.
    assert retry_after({"Retry-After": "Thu, 01 Jan 1970 00:00:30 GMT"}, now=0) == 30
    assert retry_after({"Retry-After": "whenever"}) is None
    assert retry_after({}) is None
    # The epoch header can be turned off.
    assert retry_after({"X-RateLimit-RetryAfter": "1010", "Retry-After": "2"}, now=1000, epoch_header=None) == 2


def test_links_parse_rfc8288():
    h = {"link": '<https://api.x/items?page=2>; rel="next", <https://api.x/items?page=9>; rel="last",'
                 ' </items?page=1>; rel="first prev"; title="a, b; c"'}
    got = links(h, "https://api.x/items?page=1")
    assert got == {"next": "https://api.x/items?page=2", "last": "https://api.x/items?page=9",
                   "first": "https://api.x/items?page=1", "prev": "https://api.x/items?page=1"}
    assert next_link(h) == "https://api.x/items?page=2"


def test_links_unquoted_rel_relative_url_and_missing():
    assert next_link({"Link": "<?cursor=abc>;rel=next"}, "https://api.x/v1/things") == \
        "https://api.x/v1/things?cursor=abc"
    assert next_link({"Link": '<https://api.x/a>; rel="prev"'}) is None
    assert next_link({}) is None and next_link(None) is None
    assert links({"Link": "garbage"}) == {}
