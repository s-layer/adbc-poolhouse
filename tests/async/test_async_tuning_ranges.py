"""Async pools refuse an unbounded overflow and a pool with no connections."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from adbc_poolhouse import ConfigurationError, DuckDBConfig, create_async_pool, managed_async_pool

if TYPE_CHECKING:
    from pathlib import Path


class TestAsyncPoolTuningRanges:
    """
    The async factories run the shared range check plus an async-only bound.

    An async pool sizes its thread limiters from `pool_size + max_overflow`, so
    `max_overflow=-1` (no limit) is refused, and `pool_size=0, max_overflow=0`, which
    built a zero-token limiter that hung every `connect()`, raises instead.
    """

    def test_async_pool_rejects_unlimited_overflow_keyword(self, tmp_path: Path) -> None:
        """An async pool sizes its thread limiters from pool_size + max_overflow."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        with pytest.raises(ConfigurationError, match="not supported by an async pool"):
            create_async_pool(cfg, max_overflow=-1)

    def test_async_pool_rejects_unlimited_overflow_from_config(self, tmp_path: Path) -> None:
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"), max_overflow=-1)
        with pytest.raises(ConfigurationError, match="not supported by an async pool"):
            create_async_pool(cfg)

    def test_managed_async_pool_rejects_unlimited_overflow(self, tmp_path: Path) -> None:
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))

        async def main() -> None:
            async with managed_async_pool(cfg, max_overflow=-1):
                pass

        with pytest.raises(ConfigurationError, match="not supported by an async pool"):
            anyio.run(main)

    def test_async_pool_with_no_connections_raises_instead_of_hanging(self, tmp_path: Path) -> None:
        """pool_size=0, max_overflow=0 used to build a zero-token limiter that hung."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        with pytest.raises(ConfigurationError, match="allows no connections"):
            create_async_pool(cfg, pool_size=0, max_overflow=0)
