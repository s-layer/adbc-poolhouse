"""
Pool tuning ranges shared by the configs and the pool factories.

The ranges are SQLAlchemy `QueuePool`'s own, minus the values that only make
sense by accident. `pool_size=0` (no cap on idle connections),
`max_overflow=-1` (no cap on overflow), `timeout=0` (fail at once when the pool
is exhausted) and `recycle=-1` (never recycle, SQLAlchemy's default) all mean
something to `QueuePool`, so they are accepted. Values `QueuePool` reads some
other way than the caller meant (a negative `pool_size`, which it reads as "no
limit"; a negative `timeout`, which only fails once the pool runs out) are not.
"""

from __future__ import annotations

from adbc_poolhouse._exceptions import ConfigurationError


def check_pool_size(value: int) -> int:
    """Reject a negative `pool_size`; 0 means no cap on idle connections."""
    if value < 0:
        raise ConfigurationError(
            f"pool_size must be >= 0 (0 means no limit on idle connections), got {value}"
        )
    return value


def check_max_overflow(value: int) -> int:
    """Reject a `max_overflow` below -1; -1 means no overflow limit."""
    if value < -1:
        raise ConfigurationError(
            f"max_overflow must be >= -1 (-1 means no overflow limit), got {value}"
        )
    return value


def check_timeout(value: int) -> int:
    """Reject a negative `timeout`; 0 fails at once when the pool is exhausted."""
    if value < 0:
        raise ConfigurationError(
            f"timeout must be >= 0 (0 fails at once when the pool is exhausted), got {value}"
        )
    return value


def check_recycle(value: int) -> int:
    """Reject a `recycle` of 0 or below -1; -1 turns recycling off."""
    if value == 0 or value < -1:
        raise ConfigurationError(
            f"recycle must be -1 (never recycle) or >= 1 seconds, got {value}"
        )
    return value


def check_pool_capacity(pool_size: int, max_overflow: int) -> None:
    """Reject a pool that can never open a connection."""
    if pool_size == 0 and max_overflow == 0:
        raise ConfigurationError(
            "pool_size=0 with max_overflow=0 allows no connections: every checkout "
            "would wait out the timeout. Set pool_size or max_overflow above 0 "
            "(or max_overflow=-1 for no limit)."
        )


def check_pool_tuning(pool_size: int, max_overflow: int, timeout: int, recycle: int) -> None:
    """
    Check one set of pool tuning values against the shared ranges.

    Args:
        pool_size: Connections kept in the pool; 0 means no limit.
        max_overflow: Connections allowed above `pool_size`; -1 means no limit.
        timeout: Seconds a checkout waits; 0 fails at once.
        recycle: Seconds before a connection is replaced; -1 turns recycling off.

    Raises:
        ConfigurationError: If any value is out of range, or the pool could never
            open a connection.
    """
    check_pool_size(pool_size)
    check_max_overflow(max_overflow)
    check_timeout(timeout)
    check_recycle(recycle)
    check_pool_capacity(pool_size, max_overflow)


def check_async_bounded(max_overflow: int) -> None:
    """
    Reject an unbounded overflow for an async pool.

    `AsyncPool` sizes its thread limiters to `pool_size + max_overflow`, the most
    connections the pool can hand out, so the pool needs that number to be finite.

    Raises:
        ConfigurationError: If `max_overflow` is -1.
    """
    if max_overflow == -1:
        raise ConfigurationError(
            "max_overflow=-1 (no overflow limit) is not supported by an async pool, "
            "which needs a fixed connection ceiling to size its worker threads. "
            "Set max_overflow to 0 or more."
        )
