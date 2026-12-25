"""The two checks every numeric setting of a background loop goes through.

A bound that cannot be read must never become "no bound": ``nan`` compares false with everything, a
negative wait returns at once and ``inf`` never ends. The value is refused where it is SET, and the
message names the setting and never repeats the value.
"""

from __future__ import annotations

import math


def seconds(value: object, name: str, *, zero_ok: bool = False) -> float:
    """``value`` as a finite number of seconds above zero (or zero, with ``zero_ok``)."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            number = float(value)
        except OverflowError:
            number = math.inf
        if math.isfinite(number) and (number > 0 or (zero_ok and number == 0)):
            return number
    raise ValueError(f"{name} must be a finite number of seconds {'from' if zero_ok else 'above'} 0")


def count(value: object, name: str, *, least: int = 1) -> int:
    """``value`` as an ``int`` not below ``least``. A ``bool`` and a ``float`` are not counts."""
    if type(value) is int and value >= least:
        return value
    raise ValueError(f"{name} must be a whole number from {least} up")
