"""SQLite warehouse configuration."""

from __future__ import annotations

from typing import Any, Self, cast

from pydantic import model_validator
from pydantic_settings import SettingsConfigDict
from typing_extensions import override

from adbc_poolhouse._base_config import BaseWarehouseConfig, DatabasePath
from adbc_poolhouse._exceptions import ConfigurationError

_MEMORY = ":memory:"


class SQLiteConfig(BaseWarehouseConfig):
    """
    SQLite warehouse configuration.

    Covers SQLite ADBC connection parameters. Pool tuning fields
    (pool_size, max_overflow, timeout, recycle) are inherited from
    BaseWarehouseConfig and loaded from SQLITE_* environment variables.

    An SQLite in-memory database is shared across all connections in the
    pool, so a second connection on database=':memory:' races connection state
    on that single DB. An in-memory pool therefore holds exactly one
    connection: pool_size 1 and max_overflow 0, and any other value (as a
    field or as a `create_pool` / `create_async_pool` keyword) is rejected.

    Example:
        ```python
        SQLiteConfig(database="/data/warehouse.db")  # file-backed: pool_size 5, max_overflow 3
        SQLiteConfig()  # in-memory: pool_size 1, max_overflow 0
        ```
    """

    model_config = SettingsConfigDict(env_prefix="SQLITE_")

    database: DatabasePath = _MEMORY
    """File path or ':memory:'. Env: SQLITE_DATABASE."""

    pool_size: int = 1
    """Number of connections in the pool. Defaults to 5 for a file-backed
    database and 1 for in-memory.

    SQLite in-memory databases are shared across all connections in the
    pool, and pool_size > 1 races connection state on that single shared
    DB, so ':memory:' pins the default to 1. A file-backed database defaults to
    5 like the other backends. Setting pool_size > 1 with database=':memory:'
    raises ValidationError, and so does pool_size=0 (no limit). Env:
    SQLITE_POOL_SIZE.
    """

    max_overflow: int = 0
    """Connections allowed above pool_size. Defaults to 3 for a file-backed
    database and 0 for in-memory.

    An overflow connection would share the in-memory database like a second pooled
    one, so ':memory:' pins this to 0 and any other value raises ValidationError.
    Env: SQLITE_MAX_OVERFLOW.
    """

    @override
    def _adbc_entrypoint(self) -> str | None:
        """
        Return the ADBC entry-point symbol for the SQLite driver.

        Internal only — not part of the public API.
        """
        # NOTE: The C source uses "AdbcDriverSqliteInit" (PascalCase), not the
        # snake_case "adbc_driver_sqlite_init" that the module name might suggest.
        # Confirmed by integration testing: "adbc_driver_sqlite_init" raises
        # dlsym symbol-not-found; "AdbcDriverSqliteInit" resolves correctly.
        return "AdbcDriverSqliteInit"

    @override
    def _driver_path(self) -> str:
        return self._resolve_driver_path("adbc_driver_sqlite")

    @override
    def to_adbc_kwargs(self) -> dict[str, str]:
        """
        Convert config to ADBC driver connection kwargs.

        Returns:
            Dict with a single ``'uri'`` key set to the database path
            (or ``':memory:'``).
        """
        return {"uri": self.database}

    @model_validator(mode="before")
    @classmethod
    def default_tuning_for_file(cls, data: Any) -> Any:
        """
        Use the other backends' pool_size and max_overflow defaults for a file database.

        The field defaults (pool_size 1, max_overflow 0) are the only safe values
        for a shared in-memory database. When the database is a file and the
        caller did not set them (via keyword or environment), they take
        BaseWarehouseConfig's defaults. This runs before validation, so the base
        class's pool-capacity check sees the file defaults rather than 1 and 0.
        """
        if not isinstance(data, dict):
            return data
        values = cast("dict[str, Any]", data)
        if values.get("database", _MEMORY) != _MEMORY:
            base = BaseWarehouseConfig.model_fields
            return {
                "pool_size": base["pool_size"].default,
                "max_overflow": base["max_overflow"].default,
                **values,
            }
        return values

    @model_validator(mode="after")
    def check_memory_single_connection(self) -> Self:
        _check_memory_tuning(self.database, self.pool_size, self.max_overflow)
        return self

    def _check_resolved_tuning(self, pool_size: int, max_overflow: int) -> None:
        """
        Check the pool size the factory resolved, keyword overrides included.

        Internal only. `create_pool` and `create_async_pool` call it with the
        values they will build the pool with, so a `max_overflow=3` keyword cannot
        open overflow connections on the shared in-memory database either.
        """
        _check_memory_tuning(self.database, pool_size, max_overflow)


def _check_memory_tuning(database: str, pool_size: int, max_overflow: int) -> None:
    if database != _MEMORY:
        return
    # pool_size=0 is "no limit on idle connections", so it is refused here for the
    # same reason as pool_size > 1.
    if pool_size != 1:
        raise ConfigurationError(
            f'pool_size={pool_size} with database=":memory:" is not supported '
            "for in-memory SQLite. In-memory SQLite is shared "
            "across all connections in the pool — so more than one pooled "
            "connection creates state races on a single shared in-memory database. "
            "Use pool_size=1 for in-memory SQLite, or set database to a "
            "file path to allow pool_size > 1."
        )
    if max_overflow != 0:
        raise ConfigurationError(
            f'max_overflow={max_overflow} with database=":memory:" is not '
            "supported for in-memory SQLite. An overflow connection shares the "
            "single in-memory database with the pooled one, and races its state. "
            "Use max_overflow=0 for in-memory SQLite, or set database to a file path."
        )
