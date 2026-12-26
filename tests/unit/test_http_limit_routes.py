"""Which limits a path is under, who the application says is calling, and who it says is not counted."""

from __future__ import annotations

import logging
from dataclasses import FrozenInstanceError
from types import SimpleNamespace

import pytest

from cogno_sync.http_limits.buckets import ProcessBuckets
from cogno_sync.http_limits.limits import Allowance, Limit, Limiter, LimitResult, Outcome
from cogno_sync.http_limits.routes import RouteLimit, RouteLimiter, begins, signed_in_or
from cogno_sync.ratelimit import RateLimitDecision

FOUR = Allowance(burst=4, rate_per_sec=0.25)
ONE = Allowance(burst=1, rate_per_sec=0.25)
SITE = Limit("site", FOUR, protected=False)
LOGIN = Limit("login", ONE)


def _peer(request) -> str:
    return request.peer


def _request(path: str = "/", peer: str = "192.0.2.7", **more) -> SimpleNamespace:
    return SimpleNamespace(peer=peer, scope={"path": path, **more})


def _limiter() -> Limiter:
    return Limiter(ProcessBuckets(clock=lambda: 50.0))


def _routes(*routes, **more) -> RouteLimiter:
    return RouteLimiter(routes, _limiter(), **more)


async def _ask(limiter: RouteLimiter, path: str, **more) -> LimitResult:
    return await limiter.check(_request(path, **more), path=path)


# ── which limits ─────────────────────────────────────────────────────────────────────

async def test_a_path_with_no_limit_goes_on_and_asks_nobody_anything():
    def nobody(request):
        raise AssertionError("asked about a path that has no limit")

    limiter = _routes(RouteLimit(LOGIN, ("/login",), nobody), bypass=nobody)
    for path in ("/", "/health", "/log", "/LOGIN", "/x/login"):
        assert await _ask(limiter, path) == LimitResult(Outcome.UNLIMITED)


async def test_the_prefixes_of_one_limit_share_a_bucket_for_each_caller():
    limiter = _routes(RouteLimit(LOGIN, ["/login", "/signup"], _peer))
    assert (await _ask(limiter, "/login")).outcome is Outcome.ALLOWED
    assert (await _ask(limiter, "/signup/again")).outcome is Outcome.OVER
    assert (await _ask(limiter, "/signup", peer="192.0.2.8")).outcome is Outcome.ALLOWED


async def test_a_path_under_two_limits_is_under_both_whichever_is_written_first():
    """A loose limit over everything must not hide the strict one over the login."""
    site, login = RouteLimit(SITE, ("/",), _peer), RouteLimit(LOGIN, ("/login",), _peer)
    for order in ((site, login), (login, site)):
        limiter = _routes(*order)
        assert (await _ask(limiter, "/login")).allowed
        assert await _ask(limiter, "/login") == LimitResult(Outcome.OVER, "login", retry_after=4.0)
        assert (await _ask(limiter, "/menu")).allowed


async def test_a_refusal_spends_nothing_of_the_limits_behind_it():
    limiter = _routes(RouteLimit(LOGIN, ("/login",), _peer), RouteLimit(SITE, ("/",), _peer))
    for _ in range(20):
        await _ask(limiter, "/login")               # one went through, and spent one of the four
    assert [(await _ask(limiter, "/menu")).allowed for _ in range(4)] == [True, True, True, False]


@pytest.mark.parametrize("path, root_path, prefix", [
    ("/login", "", "/login"), ("/login/x", "", "/login"), ("/logins", "", "/login"),
    ("/shop/login", "/shop", "/login"), ("/shop/login", "/shop", "/shop/login"),
    ("/login", "/shop", "/login"), ("/login", "/shop", "/shop/login"), ("/shop/login", "/shop/", "/login"),
    ("/shop//login", "/shop/", "/login"), ("/shop//login", "/shop//", "/login"), ("//login", "/", "/login"),
    ("/shop/eu/login", "/shop/eu", "/login"), ("/shop/eu/login", "/shop/eu", "/eu/login"),
    ("/shop/eu/login", "/shop/eu", "/shop/eu/login"), ("/login", "/shop/eu", "/eu/login"),
    ("/shop", "/shop", "/shop"), ("/boX/login", "/boX", "/login"), ("/shopping", "/shop", "/shop/shopping"), ("/login", "/", "/login")])
def test_a_prefix_is_found_with_and_without_what_a_proxy_or_a_mount_put_in_front(path, root_path, prefix):
    assert begins(path, root_path, ("/none", prefix)) is True


@pytest.mark.parametrize("path, root_path, prefix", [
    ("/a/login", "", "/login"), ("/shop/x/login", "/shop", "/login"), ("/shopping", "/shop", "/ping"),
    ("/shop/login", "/sho", "/p/login"), ("login", "", "/login"), ("*", "", "/"), ("//login", "", "/login"),
    ("/shop", "/shop", "/shop/shop"), ("/login", "", "/login/X")])
def test_a_prefix_is_not_found_in_the_middle_of_the_path(path, root_path, prefix):
    assert begins(path, root_path, (prefix,)) is False


@pytest.mark.parametrize("path, plain, ended", [
    ("/login", True, True), ("/login/", True, True), ("/login/x", True, True), ("/logins", True, False),
    ("/login\n", True, True), ("/login\n\n", True, False), ("/log", False, False), ("/", False, False)])
def test_a_prefix_that_ends_with_a_slash_covers_the_path_itself_and_not_a_longer_word(path, plain, ended):
    for front in ("", "/shop", "/shop/"):
        assert begins(front + path, front, ("/login",)) is plain
        assert begins(front + path, front, ("/login/",)) is ended


@pytest.mark.parametrize("path, found", [
    ("/staff", True), ("/staff/", True), ("/staff/7", True), ("/staffing", False), ("/staff.json", False),
    ("/", False), ("/x/staff", False)])
def test_a_whole_prefix_ends_where_a_part_of_the_path_ends(path, found):
    for prefix in ("/staff", "/staff/"):
        assert begins(path, "", ("/none", prefix), whole=True) is found
        assert begins("/shop" + path, "/shop", ("/none", prefix), whole=True) is found
        assert begins(path, "", ("/",), whole=True) is True
    assert begins(path, "", ("/staff",)) is path.startswith("/staff")


# ── who is calling ───────────────────────────────────────────────────────────────────

def _raises(request):
    raise LookupError("no header from 192.0.2.7")


@pytest.mark.parametrize("key, lines", [
    (_raises, ["event=http_limit_key_failed limit=site error=LookupError",
               "event=http_limit_no_caller limit=site"]),
    (lambda request: None, ["event=http_limit_no_caller limit=site"]),
    (lambda request: "", ["event=http_limit_no_caller limit=site"]),
], ids=["it raised", "nothing", "an empty text"])
async def test_a_caller_the_application_cannot_name_is_refused_everywhere(key, lines, caplog):
    """Protected or not: an error in ``key`` must not be the way around the limit."""
    with caplog.at_level(logging.DEBUG):
        result = await _ask(_routes(RouteLimit(SITE, ("/",), key)), "/menu")
    assert result == LimitResult(Outcome.NO_CALLER, "site") and not result.allowed
    assert [r.getMessage() for r in caplog.records] == lines
    assert "192.0.2.7" not in "".join(str(vars(r)) for r in caplog.records)


# ── who is not counted ───────────────────────────────────────────────────────────────

async def test_who_the_application_lets_by_is_not_counted_and_spends_nothing():
    limiter = _routes(RouteLimit(LOGIN, ("/login",), _peer), bypass=lambda request: request.scope["inner"])
    for _ in range(5):
        result = await limiter.check(_request("/login", inner=True), path="/login")
        assert result == LimitResult(Outcome.BYPASSED, "login") and result.allowed
    outcomes = [(await limiter.check(_request("/login", inner=False), path="/login")).outcome for _ in "ab"]
    assert outcomes == [Outcome.ALLOWED, Outcome.OVER]


async def test_who_is_let_by_is_let_by_every_limit_of_the_path_and_the_first_is_named():
    limiter = _routes(RouteLimit(LOGIN, ("/login",), _raises), RouteLimit(SITE, ("/",), _raises),
                      bypass=lambda request: True)
    assert await _ask(limiter, "/login") == LimitResult(Outcome.BYPASSED, "login")


@pytest.mark.parametrize("answer", [1, "yes", object, [True], None, 0, ""],
                         ids=["one", "a word", "a class", "a list", "nothing", "zero", "empty"])
async def test_only_the_literal_true_lets_anybody_by(answer):
    limiter = _routes(RouteLimit(LOGIN, ("/login",), _peer), bypass=lambda request: answer)
    assert [(await _ask(limiter, "/login")).outcome for _ in "ab"] == [Outcome.ALLOWED, Outcome.OVER]


async def test_a_bypass_that_raises_lets_nobody_by(caplog):
    limiter = _routes(RouteLimit(LOGIN, ("/login",), _peer), bypass=_raises)
    with caplog.at_level(logging.DEBUG):
        assert [(await _ask(limiter, "/login")).outcome for _ in "ab"] == [Outcome.ALLOWED, Outcome.OVER]
    said = [r.getMessage() for r in caplog.records]
    assert said[0] == "event=http_limit_bypass_failed error=LookupError" and len(said) == 3
    assert "192.0.2.7" not in "".join(str(vars(r)) for r in caplog.records)


async def test_without_a_function_nobody_is_let_by_whatever_the_request_says():
    """No header, no field and no address of the request is a way around: the library reads none."""
    limiter = _routes(RouteLimit(LOGIN, ("/login",), lambda request: "same"))
    asked = [_request("/login", peer="127.0.0.1", bypass=True, inner=True,
                      headers=[(b"x-forwarded-for", f"192.0.2.{n}".encode()), (b"x-bypass", b"1")])
             for n in range(3)]
    assert [(await limiter.check(request, path="/login")).allowed for request in asked] == [
        True, False, False]


async def _awaited(request):
    return True


@pytest.mark.parametrize("wrong", ["x-inner-call", True, 1, _awaited],
                         ids=["a header's name", "a switch", "a number", "a coroutine"])
def test_who_calls_and_who_is_let_by_are_functions_and_nothing_else(wrong):
    with pytest.raises(TypeError, match="^bypass must"):
        _routes(RouteLimit(LOGIN, ("/login",), _peer), bypass=wrong)
    with pytest.raises(TypeError, match="^key must"):
        RouteLimit(LOGIN, ("/login",), wrong)


# ── a list that would limit nothing ──────────────────────────────────────────────────

@pytest.mark.parametrize("prefixes", [(), [], "/login", "/", b"/login", ("login",), ("/login", ""), (None,)],
                         ids=["none", "an empty list", "one text", "one slash", "bytes", "no slash", "an empty one", "not text"])
def test_prefixes_that_would_cover_nothing_or_something_else_are_refused(prefixes):
    with pytest.raises(ValueError, match="^prefixes must"):
        RouteLimit(LOGIN, prefixes, _peer)


def test_a_route_is_not_changed_after_it_was_checked():
    with pytest.raises(FrozenInstanceError):
        RouteLimit(LOGIN, ("/login",), _peer).prefixes = ()


def test_a_route_takes_a_limit_and_a_limiter_takes_routes():
    with pytest.raises(TypeError, match="limit must be"):
        RouteLimit(ONE, ("/login",), _peer)
    for routes in ([], [LOGIN], [RouteLimit(LOGIN, ("/login",), _peer), None]):
        with pytest.raises(ValueError, match="one or more RouteLimit"):
            RouteLimiter(routes, _limiter())
    with pytest.raises(TypeError, match="limiter must be"):
        RouteLimiter([RouteLimit(LOGIN, ("/login",), _peer)], ProcessBuckets())


async def test_a_list_that_is_emptied_later_takes_no_limit_away():
    prefixes, routes = ["/login"], []
    routes.append(RouteLimit(LOGIN, prefixes, _peer))
    limiter = RouteLimiter(routes, _limiter())
    routes.clear()
    prefixes.clear()
    assert [(await _ask(limiter, "/login")).allowed for _ in "ab"] == [True, False]


def test_two_limits_of_the_same_name_are_refused():
    with pytest.raises(ValueError, match="same name"):
        _routes(RouteLimit(LOGIN, ("/login",), _peer), RouteLimit(Limit("login", FOUR), ("/key",), _peer))


# ── some have signed in, and some have not ───────────────────────────────────────────

STAFF = signed_in_or(lambda request: request.scope.get("who"), _peer, only_under=("/staff",))


def test_who_has_signed_in_is_one_caller_from_any_address_where_logins_were_given_out():
    assert STAFF(_request("/staff", who="nora")) == "user:nora"
    assert STAFF(_request("/staff/orders", who="nora")) == STAFF(_request("/staff", "192.0.2.9", who="nora"))
    assert STAFF(_request("/staff", who="nora")) != STAFF(_request("/staff", who="otto"))


@pytest.mark.parametrize("path", ["/", "/menu", "/staffing", "/x/staff"])
def test_anywhere_else_signing_in_buys_no_bucket(path):
    """Where anybody can open an account, a login is a new bucket for the price of a form."""
    assert STAFF(_request(path, who="nora")) == STAFF(_request(path, who="otto")) == STAFF(_request("/staff"))


def test_where_the_logins_are_may_be_written_with_a_slash_at_the_end():
    ended = signed_in_or(lambda request: request.scope.get("who"), _peer, only_under=("/staff/",))
    for path in ("/staff", "/staff/", "/staff/orders", "/staff//orders", "/staffing", "/menu", "/"):
        assert ended(_request(path, who="nora")) == STAFF(_request(path, who="nora"))
    everywhere = signed_in_or(lambda request: request.scope.get("who"), _peer, only_under=("/",))
    assert {everywhere(_request(path, who="nora")) for path in ("/", "/menu", "/staff/orders")} == {"user:nora"}


def test_a_login_that_reads_like_an_address_is_not_that_address():
    assert STAFF(_request("/staff", who="192.0.2.7")) != STAFF(_request("/staff"))
    assert STAFF(_request("/staff", who="address:192.0.2.7")) != STAFF(_request("/staff"))


def test_where_the_logins_are_is_found_behind_a_proxy_too():
    assert STAFF(_request("/shop/staff", who="nora", root_path="/shop")) == STAFF(_request("/staff", who="nora"))
    assert STAFF(_request("/staff", who="nora", root_path=None)) == STAFF(_request("/staff", who="nora"))


@pytest.mark.parametrize("who", [None, "", "  ", 7, True, ["nora"]])
def test_a_proof_that_names_nobody_is_counted_by_address(who):
    assert STAFF(_request("/staff", who=who)) == STAFF(_request("/staff")) == "address:192.0.2.7"


def test_a_proof_that_cannot_be_checked_is_counted_by_address(caplog):
    key = signed_in_or(_raises, _peer, only_under=("/staff",))
    with caplog.at_level(logging.DEBUG):
        assert key(_request("/staff")) == "address:192.0.2.7"
    assert [r.getMessage() for r in caplog.records] == [
        "event=http_limit_identify_failed error=LookupError"]


@pytest.mark.parametrize("rest", [None, "", " ", 5])
def test_an_address_that_is_none_names_nobody(rest):
    """Not ``address:None``: that would be one bucket for everybody without one, in a protected route."""
    assert signed_in_or(lambda request: None, lambda request: rest, only_under=("/staff",))(_request()) == ""


def test_the_paths_where_a_login_counts_have_to_be_named():
    with pytest.raises(TypeError):
        signed_in_or(_peer, _peer)
    for wrong in ((), "/staff", ("staff",)):
        with pytest.raises(ValueError, match="^only_under must"):
            signed_in_or(_peer, _peer, only_under=wrong)
    with pytest.raises(TypeError, match="^identify must"):
        signed_in_or("x-user", _peer, only_under=("/staff",))
    with pytest.raises(TypeError, match="^otherwise must"):
        signed_in_or(_peer, _awaited, only_under=("/staff",))


async def test_a_limit_that_did_not_count_is_said_when_the_others_did():
    class Half:
        async def take(self, limit, caller, allowance):
            if limit == "site":
                raise OSError()
            return RateLimitDecision(True)

    limiter = RouteLimiter([RouteLimit(SITE, ("/",), _peer), RouteLimit(LOGIN, ("/login",), _peer)],
                           Limiter(Half()))
    assert await _ask(limiter, "/login") == LimitResult(Outcome.UNCOUNTED, "site", error="OSError")
