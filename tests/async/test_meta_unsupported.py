"""
Async metadata native-error surfacing (META-03) --- regression coverage.

Locked decision #6 (the milestone's governing principle: no bespoke async error
type) says an async metadata method mirrors the sync driver's native error. The
SQLite driver does not implement statistics, so both
`adbc_driver_manager.dbapi.Connection.adbc_get_statistics` and
`adbc_get_statistic_names` raise `adbc_driver_manager.NotSupportedError`
[VERIFIED against the installed driver]. This suite pins that the async wrapper
surfaces that native error UNCHANGED --- no `PoolhouseError` wrapping, no
swallowing --- and that the connection still checks back in cleanly after the
failed call (`pool.checkedout() == 0`, T-34-02).

SQLite is the real driver here. DuckDB served until `duckdb` 1.5.6 implemented
statistics; its happy path now lives in `test_meta_stream.py`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from adbc_driver_manager import NotSupportedError

if TYPE_CHECKING:
    from adbc_poolhouse._async._pool import AsyncPool


class TestMeta03Unsupported:
    """META-03: unsupported statistics methods surface the native `NotSupportedError`."""

    @pytest.mark.anyio
    async def test_get_statistics_unsupported_sqlite(self, sqlite_async_pool: AsyncPool) -> None:
        """
        `adbc_get_statistics()` raises the driver's native `NotSupportedError` on SQLite.

        SQLite does not implement statistics; the async wrapper must let the native
        `adbc_driver_manager.NotSupportedError` propagate unchanged (locked decision
        #6). After the failed call the connection still checks back in cleanly, so
        `pool.checkedout()` returns to 0 --- the failed metadata call does not leak
        the connection.
        """
        async with await sqlite_async_pool.connect() as conn:
            with pytest.raises(NotSupportedError):
                await conn.adbc_get_statistics()
        assert sqlite_async_pool._pool.checkedout() == 0  # noqa: SLF001

    @pytest.mark.anyio
    async def test_get_statistic_names_unsupported_sqlite(
        self, sqlite_async_pool: AsyncPool
    ) -> None:
        """
        `adbc_get_statistic_names()` raises the native `NotSupportedError` on SQLite.

        The statistic-names surface is likewise unimplemented by SQLite; the async
        wrapper surfaces `adbc_driver_manager.NotSupportedError` unchanged, and the
        connection checks back in cleanly afterward (`pool.checkedout() == 0`).
        """
        async with await sqlite_async_pool.connect() as conn:
            with pytest.raises(NotSupportedError):
                await conn.adbc_get_statistic_names()
        assert sqlite_async_pool._pool.checkedout() == 0  # noqa: SLF001
