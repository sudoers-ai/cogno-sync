"""``LOGGING.md`` is what an operator builds alerts on, so it is compared with the code, both ways."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EVENT = re.compile(r"\bevent=([a-z0-9_]+)")


def _events_in_the_code() -> "dict[str, set[str]]":
    """Logger name -> the events its module logs: the format string of every ``log.<level>(…)`` call."""
    found: "dict[str, set[str]]" = {}
    for path in sorted((ROOT / "cogno_sync").rglob("*.py")):
        module = ".".join(path.relative_to(ROOT).with_suffix("").parts)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name) and node.func.value.id in ("log", "logger")):
                for part in ast.walk(node.args[0]) if node.args else ():
                    if isinstance(part, ast.Constant) and isinstance(part.value, str):
                        found.setdefault(module, set()).update(EVENT.findall(part.value))
    return found


def _events_in_the_table() -> "dict[str, set[str]]":
    found: "dict[str, set[str]]" = {}
    logger = ""
    for line in (ROOT / "LOGGING.md").read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.split("|")]
        if len(cells) < 4 or not EVENT.search(cells[2]):
            continue
        logger = cells[1].strip("`") or logger
        found.setdefault(logger, set()).update(EVENT.findall(cells[2]))
    return found


def test_every_event_has_a_row_and_every_row_an_event():
    code, table = _events_in_the_code(), _events_in_the_table()
    assert {m: e for m, e in code.items() if e} == table


def test_the_reader_of_the_code_sees_events():
    """The control: an empty reading on both sides would agree too."""
    code = _events_in_the_code()
    assert "reminder_sent" in code["cogno_sync.jobs.worker"] and len(code) > 5
