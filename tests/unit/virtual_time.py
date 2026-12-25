"""An event loop whose clock jumps to the next timer, for the tests that replay hours or days.

Nothing waits, so a month takes a moment, and the order of what happens depends on the seed of the test
and on nothing else: the same seed gives the same run on every machine.
"""

from __future__ import annotations

import asyncio
import selectors
from typing import Any, Coroutine


class _Jumps(selectors.SelectSelector):
    now = 0.0

    def select(self, timeout: "float | None" = None) -> Any:
        if timeout is None:
            raise RuntimeError("nothing is left to wait for: this run would never end")
        self.now += max(0.0, timeout)
        return super().select(0)


def run(work: "Coroutine[Any, Any, Any]") -> Any:
    """``asyncio.run(work)`` in virtual time, which starts at 0 (``asyncio.get_running_loop().time()``).
    What is still running at the end is cancelled, and must end."""
    selector = _Jumps()
    loop = asyncio.SelectorEventLoop(selector)
    loop.time = lambda: selector.now        # type: ignore[method-assign]
    try:
        return loop.run_until_complete(work)
    finally:
        left = asyncio.all_tasks(loop)
        for task in left:
            task.cancel()
        if left:
            loop.run_until_complete(asyncio.wait(left, timeout=60))
        loop.close()
