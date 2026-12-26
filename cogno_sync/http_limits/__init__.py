"""How often a caller may reach an HTTP route, and what happens when nobody can count.

:mod:`cogno_sync.ratelimit` is a bucket by itself: it lets the caller through when its store fails, and
its answer does not say so. The routes that a stranger may try again and again, a login or the creation
of a key, need the opposite. This package decides per ROUTE, and every answer says why.

* :mod:`cogno_sync.http_limits.limits` holds the numbers (:class:`~cogno_sync.http_limits.limits.Allowance`),
  the named :class:`~cogno_sync.http_limits.limits.Limit`, the typed
  :class:`~cogno_sync.http_limits.limits.LimitResult` and the
  :class:`~cogno_sync.http_limits.limits.Limiter` that asks a store.
* :mod:`cogno_sync.http_limits.buckets` holds the two stores: one shared through Redis, which RAISES when
  it cannot count, and one of this process alone, which is bounded and is used only by its name.

**What is yours:** the numbers, and who is calling. Import the modules by their own names.
"""
