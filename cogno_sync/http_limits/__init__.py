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
* :mod:`cogno_sync.http_limits.routes` says which limits a path is under, who the caller is, and who is
  not counted at all.
* :mod:`cogno_sync.http_limits.sends` is the limit of a message that goes to a person's mailbox: so many
  per caller, so many per recipient, and so many a day for everybody together.
* :mod:`cogno_sync.http_limits.asgi` is the middleware, the only module here that needs Starlette (the
  ``[asgi]`` extra).

**What is yours:** the paths, the numbers, and the two functions that read a request: who is calling,
and who is not counted. This package reads no header, no environment variable and no token. Import the
modules by their own names.
"""
