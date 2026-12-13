"""SQLite warehouse configuration."""

from __future__ import annotations

from typing import Any, Self, cast

from pydantic import model_validator
from pydantic_settings import SettingsConfigDict

from adbc_poolhouse._base_config import BaseWarehouseConfig, DatabasePath
from adbc_poolhouse._exceptions import ConfigurationError


class SQLiteConfig(BaseWarehouseConfig):
    """
    SQLite warehouse configuration.

    Covers SQLite ADBC connection parameters. Pool tuning fields
    (pool_size, max_overflow, timeout, recycle) are inherited from
    BaseWarehouseConfig and loaded from SQLITE_* environment variables.

    An SQLite in-memory database is shared across all connections in the
    pool. This means pool_size > 1 with
    database=':memory:' is almost always unintended (connection state
    races across a single shared DB), so it is rejected by a validator.

    Example:
        ```python
        SQLiteConfig(database="/data/warehouse.db")  # file-backed, pool_size defaults to 5
        SQLiteConfig()  # in-memory, pool_size defaults to 1
        ```
    """

    model_config = SettingsConfigDict(env_prefix="SQLITE_")

    database: DatabasePath = ":memory:"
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

    def _driver_path(self) -> str:
        return self._resolve_driver_path("adbc_driver_sqlite")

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
    def default_pool_size_for_file(cls, data: Any) -> Any:
        """
        Raise the pool_size and max_overflow defaults for a file-backed database.

        The field defaults (pool_size 1, max_overflow 0) are the only safe values
        for a shared in-memory database. When the database is a file and the
        caller did not set them (via keyword or environment), they become 5 and 3,
        matching the other backends. This runs before validation, so the base
        class's pool-capacity check sees the file defaults rather than 1 and 0.
        """
        if not isinstance(data, dict):
            return data
        values = cast("dict[str, Any]", data)
        if values.get("database", ":memory:") != ":memory:":
            return {"pool_size": 5, "max_overflow": 3, **values}
        return values

    @model_validator(mode="after")
    def check_memory_pool_size(self) -> Self:
        # pool_size=0 is "no limit on idle connections", so it is refused here
        # for the same reason as pool_size > 1.
        if self.database == ":memory:" and self.pool_size != 1:
            raise ConfigurationError(
                f'pool_size={self.pool_size} with database=":memory:" is not supported '
                "for in-memory SQLite. In-memory SQLite is shared "
                "across all connections in the pool — so more than one pooled "
                "connection creates state races on a single shared in-memory database. "
                "Use pool_size=1 for in-memory SQLite, or set database to a "
                "file path to allow pool_size > 1."
            )
        if self.database == ":memory:" and self.max_overflow != 0:
            raise ConfigurationError(
                f'max_overflow={self.max_overflow} with database=":memory:" is not '
                "supported for in-memory SQLite. An overflow connection shares the "
                "single in-memory database with the pooled one, and races its state. "
                "Use max_overflow=0 for in-memory SQLite, or set database to a file path."
            )
        return self
