"""The driver failures every Redis-backed feature must catch.

``RedisClusterException`` is **not** a subclass of ``RedisError``: redis-py
raises it from the cluster client's own code paths - no node reachable, a
slot with no owner, a lost connection during resharding or a failover.
Catching only ``RedisError`` lets the commonest cluster failure escape every
policy a feature has, so each feature catches this tuple instead.  One
definition, so no feature can drift from the others.
"""

from __future__ import annotations

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisClusterException, RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

STORE_ERRORS: tuple[type[BaseException], ...] = (
    RedisError,
    RedisClusterException,
    OSError,
)


def refused(exc: BaseException) -> bool:
    """Whether Redis answered with *exc*, and did not just fail to answer.

    Streams and tasks send a newer Redis command without asking first.  A
    server that refuses it gets the older way from then on: an older Redis,
    an ACL that does not allow the command, or a fork that lacks it.  A
    timeout or a dropped connection says nothing about the server, so it is
    not a refusal.
    """
    return not isinstance(exc, (RedisConnectionError, RedisTimeoutError, OSError))
