"""No log line, and no error this package raises, carries the text of somebody else's exception.

The text of a client's exception is written by the client: it can quote the address it dialled, the
credentials inside a URL, the command it was sending. So a line names the exception's CLASS, and a
number (an ``errno``) where there is one. Never ``str``, ``repr``, ``args`` or the object itself:
a structured handler may serialise a record's arguments on its own.

Two halves, because neither is enough alone:

* **the source half** parses every module of the package and refuses a log call, or the building of
  an error, that reads a caught exception for more than its class or its number. It has no
  allow-list: a line that would need one is a line to write differently;
* **the behaviour half** makes a fake dependency raise an error whose text holds a made-up secret,
  one case per line, and looks for the secret in everything a handler can print. Each case must
  PRODUCE its line: an absence over a line that never ran proves nothing.
"""

from __future__ import annotations

import ast
import logging
import textwrap
from pathlib import Path
from typing import Iterator

import pytest

import cogno_sync
from cogno_sync import (
    RedisDailyCap,
    RedisIdempotencyStore,
    RedisLockProvider,
    RedisTokenBucketLimiter,
)
from cogno_sync.cron import CronJob, CronWorker, InMemoryCronStore, UnknownCronAction
from cogno_sync.group_lock import RedisRoomLock
from cogno_sync.workers import heartbeat as hb
from cogno_sync.workers.singleton import SingletonLock

PKG = Path(cogno_sync.__file__).parent

# ── the source half ───────────────────────────────────────────────────────────────────────────

_LEVELS = {"debug", "info", "warning", "warn", "error", "exception", "critical", "fatal", "log"}
#: What may be read of a caught exception: its class, a test on it, how many there are, and the
#: system's number as `_errno` gives it (:func:`test_an_errno_is_a_number_or_nothing` holds it to one).
_SAFE_CALLS = {"type", "isinstance", "len", "_errno"}
#: Parameters that hold an exception by name, when no annotation says so.
_EXCEPTION_PARAMETERS = {"exc", "err", "error", "exception"}
_Function = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
_Binding = (ast.Assign, ast.AnnAssign, ast.AugAssign, ast.NamedExpr, ast.For, ast.AsyncFor,
            ast.comprehension)
#: What `traceback` prints by itself: the text of the exception being handled.
_PRINTERS = {"print_exc", "print_exception", "print_last"}
_METHODS = _LEVELS | _PRINTERS
#: What writes with no logger at all.
_BARE = {"print", *(f"{at}{name}.write" for at in ("", "sys.") for name in ("stderr", "stdout"))}
#: Methods that put what they are given inside the object they are called on.
_KEEPERS = {"append", "appendleft", "add", "extend", "insert", "update", "setdefault"}


def _called(node: ast.AST) -> str:
    """The last name of what a call calls: ``warning`` for ``log.warning(...)``."""
    func = getattr(node, "func", None)
    return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")


def _said(node: ast.AST) -> str:
    """A name as the source writes it, ``self.last`` whole; nothing for any other expression."""
    return node.id if isinstance(node, ast.Name) else (
        ast.unparse(node) if isinstance(node, ast.Attribute) else "")


def _reads(node: ast.AST, tainted: "set[str]") -> bool:
    """Does ``node`` read a caught exception for more than its class?"""
    if isinstance(node, ast.Call):
        if isinstance(node.func, ast.Name) and node.func.id in _SAFE_CALLS:
            return False
        name = _called(node)
        if name in ("format_exc", "exc_info") or (
                name == "exception" and not node.args and not node.keywords):
            return True                       # traceback.format_exc(), sys.exc_info(), task.exception()
        if any(k.arg == "return_exceptions" and not _is_off(k.value) for k in node.keywords):
            return True                       # asyncio.gather: some of what it returns is exceptions
    if _said(node) in tainted:
        return True
    return any(_reads(child, tainted) for child in ast.iter_child_nodes(node))


def _is_off(node: ast.AST) -> bool:
    """A literal ``False``, ``None`` or ``0``: a switch the source leaves off."""
    return isinstance(node, ast.Constant) and not node.value


def _bound(target: "ast.AST | None") -> "set[str]":
    """The names an assignment to ``target`` writes: ``self.last`` is one, ``self`` is not."""
    if isinstance(target, (ast.Name, ast.Attribute)):
        return {_said(target)}
    if isinstance(target, (ast.Tuple, ast.List)):
        return set().union(*(_bound(t) for t in target.elts))
    return _bound(getattr(target, "value", None)) if target is not None else set()


def _targets(node: ast.AST) -> "set[str]":
    targets = getattr(node, "targets", None) or [getattr(node, "target", None)]
    return set().union(*(_bound(t) for t in targets))


def _arguments(function: ast.AST) -> "list[ast.arg]":
    args = function.args                                        # type: ignore[attr-defined]
    return [*args.posonlyargs, *args.args, *args.kwonlyargs,
            *(a for a in (args.vararg, args.kwarg) if a is not None)]


def _spread(nodes: "list[ast.AST]", found: "set[str]") -> "set[str]":
    """``found`` and every name made out of it: an assignment, or a container's method, carries it."""
    found = set(found)
    while True:                               # one may feed the next, so read until it settles
        before = len(found)
        for node in nodes:
            if isinstance(node, _Binding):
                value = getattr(node, "iter", None) or getattr(node, "value", None)
                if value is not None and _reads(value, found):
                    found |= _targets(node)
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in _KEEPERS
                    and any(_reads(a, found) for a in [*node.args, *node.keywords])):
                found |= _bound(node.func.value)
        if len(found) == before:
            return found


def _tainted(nodes: "list[ast.AST]") -> "set[str]":
    """The names of ``nodes`` that hold an exception, or something made out of one."""
    found = {n.name for n in nodes if isinstance(n, ast.ExceptHandler) and n.name}
    for node in nodes:
        if isinstance(node, _Function):
            for arg in _arguments(node):
                said = ast.unparse(arg.annotation) if arg.annotation else ""
                if arg.arg in _EXCEPTION_PARAMETERS or "Exception" in said or "Error" in said:
                    found.add(arg.arg)
    return _spread(nodes, found)


def _writes(func: ast.AST, writers: "set[str]", methods: "set[str]" = _METHODS) -> bool:
    """Is ``func`` something that writes what it is called with: one of ``methods``, of any object, or
    one of the names in ``writers``?"""
    if isinstance(func, ast.IfExp):
        return any(_writes(way, writers, methods) for way in (func.body, func.orelse))
    if isinstance(func, ast.Call) and func.args:                # getattr(log, "warning")(...)
        if _called(func) == "getattr" and len(func.args) > 1:
            name = func.args[1]
            return (name.value in methods if isinstance(name, ast.Constant)
                    else "log" in methods and "log" in ast.unparse(func.args[0]).lower())
        return _called(func) == "partial" and _writes(func.args[0], writers, methods)
    return _said(func) in writers or (isinstance(func, ast.Attribute) and func.attr in methods)


def _writers(nodes: "list[ast.AST]", found: "set[str]", methods: "set[str]" = _METHODS) -> "set[str]":
    """``found``, and every other name the source gives to one of ``methods`` or of ``found``:
    ``say = log.warning``, ``from traceback import print_exc as show``, a parameter's default."""
    found = set(found)
    for node in nodes:
        if isinstance(node, ast.ImportFrom) and node.module in ("logging", "traceback", "warnings"):
            found |= {a.asname or a.name for a in node.names if a.name in methods}
    while True:
        before = len(found)
        for node in nodes:
            if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
                if node.value is not None and _writes(node.value, found, methods):
                    found |= _targets(node)
            elif isinstance(node, _Function):
                positional = [*node.args.posonlyargs, *node.args.args]
                defaults = [*zip(reversed(positional), reversed(node.args.defaults)),
                            *zip(node.args.kwonlyargs, node.args.kw_defaults)]
                found |= {a.arg for a, d in defaults if d is not None and _writes(d, found, methods)}
            elif isinstance(node, ast.ClassDef):                # a class's own name is read through it
                said = set().union(*(_targets(n) for n in node.body
                                     if isinstance(n, (ast.Assign, ast.AnnAssign))))
                found |= {f"{holder}.{name}" for name in said & found
                          for holder in ("self", "cls", node.name)}
        if len(found) == before:
            return found


class _Package:
    """What the modules of one package say together: which names write, and which functions write (or
    raise) an argument they are given, directly or by handing it to another one."""

    def __init__(self, sources: "list[str]") -> None:
        self.trees = [ast.parse(source) for source in sources]
        nodes = [node for tree in self.trees for node in ast.walk(tree)]
        self.writers = _writers(nodes, _BARE | _PRINTERS)
        self.printers = _writers(nodes, _PRINTERS, _PRINTERS)
        self.helpers: "dict[str, list[tuple[ast.AST, set[str]]]]" = {}
        for node in nodes:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                self.helpers.setdefault(node.name, []).append((node, set()))
            elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Lambda):
                for name in _targets(node):
                    self.helpers.setdefault(name.rpartition(".")[2], []).append((node.value, set()))
        bodies = [(function, written, list(ast.walk(function)))
                  for same in self.helpers.values() for function, written in same]
        spread = {(id(function), arg.arg): _spread(inside, {arg.arg})
                  for function, _, inside in bodies for arg in _arguments(function)}
        while True:                           # a helper may hand its argument to another helper
            before = sum(len(written) for _, written, _ in bodies)
            for function, written, inside in bodies:
                raised = _raised(inside)
                for arg in _arguments(function):
                    if arg.arg not in written and any(
                            self.carries(node, spread[id(function), arg.arg], raised)
                            for node in inside if isinstance(node, ast.Call)):
                        written.add(arg.arg)
            if sum(len(written) for _, written, _ in bodies) == before:
                break

    def is_sink(self, node: ast.AST) -> bool:
        """A call that writes a line (or is handed what will), or the building of an error."""
        if not isinstance(node, ast.Call) or _called(node) == "with_traceback":
            return False                      # with_traceback: the same exception, going on
        if _called(node).endswith(("Error", "Exception")):
            return True
        if _called(node) == "exception" and not node.args and not node.keywords:
            return False                      # task.exception() reads one, and writes nothing
        return any(_writes(f, self.writers) for f in [node.func, *node.args])

    def carries(self, node: ast.Call, tainted: "set[str]", raised: "set[int]") -> bool:
        """Does this call write, or put in an error, what ``tainted`` holds?"""
        if (self.is_sink(node) or (id(node) in raised and _called(node) != "with_traceback")) \
                and any(_reads(a, tainted) for a in [*node.args, *node.keywords]):
            return True
        return any(_reads(value, tainted) for function, written in self.helpers.get(_called(node), [])
                   for name, value in _handed(node, function)
                   if name in written or (name == "*" and written))

    def offences(self, tree: ast.Module) -> "list[str]":
        """``line: text`` of every call of ``tree`` that carries an exception's text."""
        functions = [n for n in ast.walk(tree) if isinstance(n, _Function)]
        outside = [n for n in tree.body if not isinstance(n, (*_Function, ast.ClassDef))]
        out: "dict[int, str]" = {}
        for scope in [*([f] for f in functions), outside]:
            nodes = [node for top in scope for node in ast.walk(top)]
            names, raised = _tainted(nodes), _raised(nodes)
            for node in nodes:
                if isinstance(node, ast.Call) and (
                        self._traced(node) or self.carries(node, names, raised)):
                    out[node.lineno] = f"{node.lineno}: {' '.join(ast.unparse(node).split())}"
        return [out[line] for line in sorted(out)]

    def _traced(self, node: ast.Call) -> bool:
        """A line that has the traceback written after it, whatever its arguments are."""
        return self.is_sink(node) and (
            _called(node) == "exception"
            or any(_writes(f, self.printers, _PRINTERS) for f in [node.func, *node.args])
            or any(k.arg in ("exc_info", "stack_info") and not _is_off(k.value)
                   for k in node.keywords))


def _raised(nodes: "list[ast.AST]") -> "set[int]":
    return {id(n.exc) for n in nodes if isinstance(n, ast.Raise)}


def _handed(call: ast.Call, function: ast.AST) -> "Iterator[tuple[str, ast.AST]]":
    """``(parameter, expression)`` of a call to ``function``; ``*`` where the source does not say."""
    args = function.args                                        # type: ignore[attr-defined]
    names = [a.arg for a in [*args.posonlyargs, *args.args]]
    if names[:1] in (["self"], ["cls"]):
        names = names[1:]
    rest = args.vararg.arg if args.vararg else "*"
    starred = False
    for at, value in enumerate(call.args):
        starred = starred or isinstance(value, ast.Starred)
        yield ("*" if starred else names[at] if at < len(names) else rest), value
    known = {a.arg for a in [*args.args, *args.kwonlyargs]}
    for keyword in call.keywords:
        other = args.kwarg.arg if args.kwarg else "*"
        yield (keyword.arg if keyword.arg in known else other) or "*", keyword.value


def _offences(source: str) -> "list[str]":
    """The offences of one module that is a package of its own."""
    package = _Package([source])
    return package.offences(package.trees[0])


def _modules() -> "list[Path]":
    return sorted(PKG.rglob("*.py"))


def _package() -> _Package:
    return _Package([path.read_text(encoding="utf-8") for path in _modules()])


def test_no_module_writes_an_exceptions_text():
    package = _package()
    found = [f"{path.relative_to(PKG)}:{line}" for path, tree in zip(_modules(), package.trees)
             for line in package.offences(tree)]
    assert found == [], "name the exception's class (type(exc).__name__), never its text"


def test_the_reader_reads_the_package():
    """Control: a reader that found no module, or no log call, would pass over anything."""
    package = _package()
    nodes = [node for tree in package.trees for node in ast.walk(tree)]
    assert sum(package.is_sink(n) for n in nodes) >= 20
    assert sum(isinstance(n, ast.ExceptHandler) and bool(n.name) for n in nodes) >= 10


@pytest.mark.parametrize("line", [
    'log.warning("event=x error=%s", exc)',
    'log.warning("event=x error=%s", str(exc))',
    'log.warning("event=x error=%r", exc.args)',
    'log.warning(f"event=x error={exc}")',
    'log.warning("event=x error=" + repr(exc))',
    'log.warning("event=x", extra={"error": exc})',
    'log.warning("event=x", exc_info=True)',
    'log.exception("event=x")',
    'self._log.error("event=x body=%s", exc.response.text)',
    'text = str(exc)[:80]; log.info("event=x error=%s", text)',
    'log.info("event=x error=%s", traceback.format_exc())',
    'self.last = exc; log.info("event=x error=%s", self.last)',
    'log.warning("event=x errno=%s", exc.errno)',
    'print(exc)',
    'raise ValueError(f"refused: {exc}")',
    'raise Refused("refused", exc) from exc',
    'failure = ValueError(str(exc)); raise failure',
    'log.warning(msg="event=x error=%s" % exc)',
    'log.log(level=30, msg=str(exc))',
    'traceback.print_exc()',
    'traceback.print_exception(exc, file=out)',
    'sys.stderr.write(str(exc))',
    'say = log.warning; say("event=x error=%s", exc)',
    'say = log.warning if loud else log.info; say("event=x error=%s", exc)',
    'note = log; note.warning("event=x error=%s", exc)',
    'getattr(log, "warning")("event=x error=%s", exc)',
    'getattr(self._log, level)("event=x error=%s", exc)',
    'partial(log.warning, "event=x error=%s")(exc)',
    'loop.call_soon(log.warning, "event=x error=%s", exc)',
    'failed.append(exc); log.warning("event=x failed=%s", failed)',
])
def test_the_reader_sees_a_planted_line(line):
    source = "try:\n    work()\nexcept Exception as exc:\n" + textwrap.indent(
        line.replace("; ", "\n"), "    ")
    assert len(_offences(source)) == 1, line
    inside = "def f(self):\n" + textwrap.indent(source, "    ")
    assert len(_offences(inside)) == 1, line


def test_the_reader_sees_an_exception_that_arrived_as_an_argument():
    assert _offences("def warn(log, failure: Exception):\n    log.info('event=x %s', failure)")
    assert _offences("def warn(log, exc):\n    log.info('event=x %s', exc)")


@pytest.mark.parametrize("source", [
    "from logging import warning as say",
    "from warnings import warn as say",
    "say = print",
    "say = sys.stderr.write",
    "class Worker:\n    say = log.warning",
])
def test_the_reader_knows_a_writer_by_its_other_names(source):
    used = "self.say" if source.startswith("class") else "say"
    body = f"def f(self):\n    try:\n        work()\n    except OSError as exc:\n        {used}(str(exc))"
    assert len(_offences(f"{source}\n{body}")) == 1
    assert _offences(f"{source}\n{body.replace('str(exc)', 'type(exc).__name__')}") == []


def test_the_reader_knows_a_printer_and_a_default_by_their_other_names():
    handler = "    try:\n        work()\n    except OSError as exc:\n        "
    assert _offences(f"from traceback import print_exc as show\ndef f():\n{handler}show(file=out)")
    assert _offences(f"def f():\n{handler}loop.call_soon(traceback.print_exc)")
    assert _offences(f"def f(say=log.warning):\n{handler}say(exc)")


#: A function that writes, or raises, what it is given. The last one hands it to another.
HELPERS = {
    "a line": "def note(text):\n    log.warning('event=x error=%s', text)",
    "a line made first": "def note(text):\n    line = f'event=x error={text}'\n    log.warning(line)",
    "a lambda": "note = lambda text: log.warning('event=x error=%s', text)",
    "any number": "def note(*text):\n    log.warning('event=x error=%s', text)",
    "by name": "def note(*, text):\n    log.warning(msg=text)",
    "an error": "def note(text):\n    raise Refused(text)",
    "two steps": "def note(text):\n    last(text)\ndef last(said):\n    print(said)",
}


@pytest.mark.parametrize("name", sorted(HELPERS))
@pytest.mark.parametrize("handed", ["exc", "str(exc)", "*exc.args", "text=exc", "**{'text': exc}"])
def test_the_reader_follows_an_exception_into_a_helper(name, handed):
    """The helper reads no exception, and the call writes no line: the two together do."""
    source = f"{HELPERS[name]}\ntry:\n    work()\nexcept Exception as exc:\n    note(HANDED)"
    assert len(_offences(source.replace("HANDED", handed))) == 1
    assert _offences(source.replace("HANDED", "type(exc).__name__")) == []


def test_the_reader_follows_an_exception_into_a_method_and_leaves_a_clean_helper_alone():
    called = ("    def run(self):\n        try:\n            work()\n        except OSError as exc:\n"
              "            self.note({}, exc)\n")
    writes = "class W:\n    def note(self, what, failure):\n        log.info('event=x %s', what)\n"
    assert len(_offences((writes + called).format("exc"))) == 1
    assert _offences((writes + called).format("'work'")) == []       # `failure` is not written


@pytest.mark.parametrize("line, seen", [
    ('for r in results: log.warning("event=x error=%s", r)', 1),
    ('log.warning("event=x results=%s", results)', 1),
    ('log.warning("event=x errors=%s", [str(r) for r in results if isinstance(r, Exception)])', 1),
    ('for r in results: log.warning("event=x error=%s", type(r).__name__)', 0),
    ('log.info("event=x done=%d", len(results))', 0),
])
def test_the_reader_sees_the_exceptions_that_gather_returns(line, seen):
    source = ("async def f(jobs):\n    results = await asyncio.gather(*jobs, return_exceptions={})\n"
              f"    {line}")
    assert len(_offences(source.format("True"))) == seen
    assert _offences(source.format("False")) == [], "without the switch, gather raises"


@pytest.mark.parametrize("line", [
    'log.warning("event=x error=%s", type(exc).__name__)',
    'log.warning("event=x error=%s errno=%s", type(exc).__name__, _errno(exc))',
    'log.warning("event=x left=%s", isinstance(exc, OSError))',
    'log.warning("event=x key=%s", key)',
    'raise Refused(type(exc).__name__) from exc',
    'raise exc.with_traceback(None)',
    'self.last = exc; raise Refused(f"after {self.tries} tries")',
    'task.exception()',
    'log.warning(msg="event=x error=" + type(exc).__name__)',
    'say = log.warning; say("event=x error=%s", type(exc).__name__)',
    'say = log.warning; say(msg="event=x")',
    'sys.stderr.write("event=x")',
    'note(exc)',
    'raise',
])
def test_the_reader_leaves_a_clean_line_alone(line):
    """The other control: a reader that refused everything would prove nothing either."""
    body = textwrap.indent(line.replace("; ", "\n"), "    ")
    assert _offences(f"try:\n    work()\nexcept Exception as exc:\n{body}") == []


# ── the behaviour half ────────────────────────────────────────────────────────────────────────

MIDDLE = "w7Qz-tarn-velk-90"
SECRET = f"pre-{MIDDLE}-post"
#: What a client's error can look like: the address it dialled, with the password in it.
FOREIGN = f"Error connecting to redis://default:{SECRET}@cache.example:6379/0"


class _Broken:
    """A client whose every command fails with a text nobody here wrote. ``only`` narrows it to one
    command, so the line on the way OUT of a lock can be reached."""

    def __init__(self, *only: str) -> None:
        self._only = only

    def __getattr__(self, command: str):
        async def run(*args, **kwargs):
            if not self._only or command in self._only:
                raise ConnectionError(FOREIGN, {"url": FOREIGN})
            return True
        return run


class _Connection:
    async def execute(self, *args):
        raise ConnectionError(FOREIGN)


async def _lock_acquire(monkeypatch):
    async with RedisLockProvider(_Broken()).lock("k"):
        pass


async def _lock_release(monkeypatch):
    async with RedisLockProvider(_Broken("eval"), renew=False).lock("k"):
        pass


async def _limiter(monkeypatch):
    assert (await RedisTokenBucketLimiter(_Broken(), rate_per_sec=1.0, burst=1).check("k")).allowed


async def _daily_cap(monkeypatch):
    assert await RedisDailyCap(_Broken()).hit("k") == 0


async def _claim(monkeypatch):
    assert await RedisIdempotencyStore(_Broken()).seen_before("k") is False


async def _claim_release(monkeypatch):
    await RedisIdempotencyStore(_Broken()).forget("k")


async def _room_lock(monkeypatch):
    async with RedisRoomLock(_Broken()).hold("k", ttl=5) as held:
        assert held is False


async def _worker_probe(monkeypatch):
    assert await SingletonLock("w", held=True, conn=_Connection()).still_held() is False


async def _heartbeat(monkeypatch):
    def refuse(*args, **kwargs):
        raise PermissionError(13, FOREIGN, f"/srv/{MIDDLE}/state")

    monkeypatch.setattr(hb, "open", refuse, raising=False)
    assert hb.Heartbeat("w").write() is None


async def _cron_orphan(monkeypatch):
    async def handler(job):
        raise UnknownCronAction(FOREIGN)

    store = InMemoryCronStore()
    await store.enqueue(CronJob(tenant_id="t", action="tidy", next_run_at=0.0))
    assert await CronWorker(store, handler).tick(now=1.0) == 1


CASES = {
    "lock_error": (_lock_acquire, "error=ConnectionError"),
    "lock_release_failed": (_lock_release, "error=ConnectionError"),
    "ratelimit_error": (_limiter, "error=ConnectionError"),
    "daily_cap_error": (_daily_cap, "error=ConnectionError"),
    "claim_store_unavailable": (_claim, "error=ConnectionError"),
    "claim_release_failed": (_claim_release, "error=ConnectionError"),
    "group_room_lock_failed": (_room_lock, "error=ConnectionError"),
    "worker_lock_probe_failed": (_worker_probe, "error=ConnectionError"),
    "worker_heartbeat_unwritable": (_heartbeat, "error=PermissionError errno=13"),
    "cron_job_orphaned": (_cron_orphan, "action=tidy"),
}


def _printable(record: logging.LogRecord) -> str:
    """Everything of a record a handler can write: rendered, raw, and with its traceback."""
    return "\n".join([logging.Formatter().format(record), record.getMessage(), repr(record.args),
                      repr(record.exc_info), repr(vars(record))])


@pytest.mark.parametrize("event", sorted(CASES))
async def test_the_line_names_the_class_and_never_the_text(event, monkeypatch, caplog):
    drive, says = CASES[event]
    with caplog.at_level(logging.DEBUG, logger="cogno_sync"):
        await drive(monkeypatch)
    lines = [r for r in caplog.records if f"event={event} " in r.getMessage()]
    assert lines, f"the line this case is for did not run: {event}"
    assert all(says in r.getMessage() for r in lines)
    assert [r.getMessage() for r in caplog.records if MIDDLE in _printable(r)] == []


def test_an_errno_is_a_number_or_nothing(monkeypatch, caplog):
    """An ``OSError`` holds whatever it was built with, and a text in ``errno`` is a text."""
    def refuse(*args, **kwargs):
        raise OSError(FOREIGN, "refused")

    monkeypatch.setattr(hb, "open", refuse, raising=False)
    with caplog.at_level(logging.DEBUG, logger="cogno_sync"):
        assert hb.Heartbeat("w").write() is None
    (line,) = caplog.records
    assert "error=OSError errno=None" in line.getMessage()
    assert MIDDLE not in _printable(line)
    assert [hb._errno(OSError(n, "x")) for n in (13, True, 13.0)] == [13, None, None]


def test_the_behaviour_check_sees_a_planted_text(caplog):
    """Control: in the message, and in an argument that renders clean."""
    class Quiet:
        def __str__(self):
            return "x"

        def __repr__(self):
            return FOREIGN

    with caplog.at_level(logging.INFO, logger="cogno_sync.planted"):
        logging.getLogger("cogno_sync.planted").info("%s", FOREIGN)
        logging.getLogger("cogno_sync.planted").info("%s", Quiet())
    assert [MIDDLE in _printable(r) for r in caplog.records] == [True, True]
