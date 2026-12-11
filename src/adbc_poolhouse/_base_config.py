"""Base warehouse configuration: base class and Protocol type."""

from __future__ import annotations

import importlib.util
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Annotated, Protocol, Self, runtime_checkable

from pydantic import AfterValidator, field_validator, model_validator
from pydantic_settings import BaseSettings

from adbc_poolhouse._exceptions import ConfigurationError
from adbc_poolhouse._tuning import (
    check_max_overflow,
    check_pool_capacity,
    check_pool_size,
    check_recycle,
    check_timeout,
)

if TYPE_CHECKING:
    from adbc_poolhouse._backend import ConnectionBackend


def _require_database(v: str) -> str:
    if not v or not v.strip():
        raise ConfigurationError(f"database must be a non-empty string, got {v!r}")
    return v


DatabasePath = Annotated[str, AfterValidator(_require_database)]
"""A database file path or ``":memory:"``; empty or blank is rejected."""


@runtime_checkable
class WarehouseConfig(Protocol):
    """
    Structural type for warehouse config objects.

    Any class with these attributes and methods can be passed to
    `create_pool` or `managed_pool`. The built-in config
    classes all satisfy this protocol through
    `BaseWarehouseConfig`.

    Third-party authors: inherit from `BaseWarehouseConfig`
    for pool-tuning defaults and `_resolve_driver_path`, or
    implement the full protocol from scratch.
    """

    pool_size: int
    """Number of connections to keep open in the pool."""

    max_overflow: int
    """Connections allowed above pool_size when the pool is exhausted."""

    timeout: int
    """Seconds to wait for a connection before raising `sqlalchemy.exc.TimeoutError`."""

    recycle: int
    """Seconds before a connection is closed and replaced."""

    # NOTE: pre_ping is intentionally NOT part of the protocol contract. It is a
    # field on BaseWarehouseConfig (default False), but a Protocol-only custom
    # config need not declare it — create_pool resolves it via getattr with a
    # False fallback, so the minimal contract stays at the four fields above.

    def _adbc_entrypoint(self) -> str | None:
        """
        Return the ADBC driver init symbol, or ``None`` for the default.

        Most ADBC drivers use a default init function and this method
        should return ``None``. Override only when the driver requires a
        non-standard symbol -- for example, DuckDB needs
        ``"duckdb_adbc_init"``.
        """
        ...

    def _driver_path(self) -> str | None:
        """
        Return the ADBC driver path or short name, or ``None``.

        Called by ``create_pool`` to locate the native driver library.
        Two return styles are supported:

        - An absolute filesystem path to a shared library
          (e.g. ``/usr/lib/libadbc_driver_snowflake.so``).
        - A short package name (e.g. ``"adbc_driver_snowflake"``)
          that ``adbc_driver_manager`` resolves via its manifest.

        Return ``None`` when the driver uses a Python dbapi module
        instead (see `_dbapi_module`). At least one of
        ``_driver_path`` or ``_dbapi_module`` must return a non-None
        value.

        Most implementations delegate to
        `BaseWarehouseConfig._resolve_driver_path`.
        """
        ...

    def _dbapi_module(self) -> str | None:
        """
        Return a dotted Python module path exposing ``connect()``, or ``None``.

        When set, ``create_pool`` imports this module and calls its
        ``connect()`` function instead of loading a native shared library
        through ``adbc_driver_manager``. Typical value:
        ``"adbc_driver_snowflake.dbapi"``.

        Return ``None`` (the default) for drivers that do not ship a
        Python package with a ``dbapi`` sub-module.
        """
        ...

    def to_adbc_kwargs(self) -> dict[str, str]:
        """Convert config to ADBC driver connection kwargs."""
        ...


class BaseWarehouseConfig(BaseSettings, ABC):
    """
    Base class for all warehouse config models.

    Provides pool tuning fields with library defaults. Not intended to be
    instantiated directly — use a concrete subclass (e.g. DuckDBConfig).

    Pool tuning fields are inherited by all concrete configs, and each
    concrete config's env_prefix applies to these fields automatically.
    For example, DUCKDB_POOL_SIZE populates DuckDBConfig.pool_size.
    """

    pool_size: int = 5
    """Number of connections to keep open in the pool. 0 means no limit on idle
    connections. Default: 5."""

    max_overflow: int = 3
    """Connections allowed above pool_size when pool is exhausted. -1 means no
    limit (sync pools only). Default: 3."""

    timeout: int = 30
    """Seconds to wait for a connection before raising
    `sqlalchemy.exc.TimeoutError`. 0 raises at once when the pool is exhausted.
    Default: 30."""

    recycle: int = 3600
    """Seconds before a connection is closed and replaced. -1 never replaces
    connections. Default: 3600."""

    pre_ping: bool = False
    """Whether to ping connections before checkout. Default: False.

    Does not function on a standalone `QueuePool` without a SQLAlchemy dialect;
    use `recycle` for connection health."""

    @field_validator("pool_size")
    @classmethod
    def _check_pool_size(cls, v: int) -> int:
        return check_pool_size(v)

    @field_validator("max_overflow")
    @classmethod
    def _check_max_overflow(cls, v: int) -> int:
        return check_max_overflow(v)

    @field_validator("timeout")
    @classmethod
    def _check_timeout(cls, v: int) -> int:
        return check_timeout(v)

    @field_validator("recycle")
    @classmethod
    def _check_recycle(cls, v: int) -> int:
        return check_recycle(v)

    @model_validator(mode="after")
    def _check_pool_capacity(self) -> Self:
        check_pool_capacity(self.pool_size, self.max_overflow)
        return self

    def _adbc_entrypoint(self) -> str | None:
        """
        Return the ADBC driver init symbol, or ``None`` for the default.

        The base implementation returns ``None``. Override in subclasses
        where the driver uses a non-standard init symbol (e.g. DuckDB
        returns ``"duckdb_adbc_init"``).
        """
        return None

    def _driver_path(self) -> str | None:
        """
        Return the ADBC driver path or short name, or ``None``.

        Override to provide a native ADBC driver. Most implementations
        call ``self._resolve_driver_path("adbc_driver_<name>")``.

        The base implementation returns ``None``. At least one of
        ``_driver_path`` or ``_dbapi_module`` must be overridden to
        return a non-None value.
        """
        return None

    def _dbapi_module(self) -> str | None:
        """
        Return a dotted Python module path exposing ``connect()``, or ``None``.

        The base implementation returns ``None``. Override when the
        driver ships a Python package with a ``dbapi`` sub-module
        (e.g. ``"adbc_driver_snowflake.dbapi"``).
        """
        return None

    @abstractmethod
    def to_adbc_kwargs(self) -> dict[str, str]:
        """
        Convert config to ADBC driver connection kwargs.

        Subclasses must override this method to provide backend-specific
        serialization.
        """
        ...

    def _make_backend(self) -> ConnectionBackend | None:
        """
        Return a non-ADBC `ConnectionBackend`, or ``None`` for the ADBC path.

        The base implementation returns ``None``, so every ADBC-backed config
        routes through ``adbc_driver_manager`` unchanged. A config backed by a
        native (non-ADBC) driver overrides this to return a
        `ConnectionBackend`; the pool factory then builds the pool from that
        backend instead of the ADBC source+clone path.
        """
        return None

    @staticmethod
    def _resolve_driver_path(
        pkg_name: str,
        *,
        method_name: str = "_driver_path",
    ) -> str:
        """
        Resolve driver path from a PyPI ADBC driver package.

        Tries ``find_spec`` -> ``import`` -> call ``method_name()``. Falls back
        to returning *pkg_name* for ``adbc_driver_manager`` manifest resolution.

        Args:
            pkg_name: Python package name (e.g. ``"adbc_driver_snowflake"``).
            method_name: Function name on the package module. Apache drivers
                use ``"_driver_path"``, DuckDB uses ``"driver_path"``.

        Returns:
            Absolute path to driver shared library, or *pkg_name* as fallback.
        """
        spec = importlib.util.find_spec(pkg_name)
        if spec is not None:
            pkg = importlib.import_module(pkg_name)
            return getattr(pkg, method_name)()
        return pkg_name
