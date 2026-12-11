"""The library's warehouse config classes, found from the code rather than listed by hand."""

from __future__ import annotations

from typing import Any

# Importing a submodule imports the package first, and the package imports every
# config module, which registers the subclasses.
from adbc_poolhouse._base_config import BaseWarehouseConfig


def _walk(cls: type[BaseWarehouseConfig]) -> list[type[BaseWarehouseConfig]]:
    found: list[type[BaseWarehouseConfig]] = []
    for sub in cls.__subclasses__():
        if sub.__module__.startswith("adbc_poolhouse."):
            found.append(sub)
        found.extend(_walk(sub))
    return found


CONFIG_CLASSES: tuple[type[BaseWarehouseConfig], ...] = tuple(
    sorted(set(_walk(BaseWarehouseConfig)), key=lambda c: c.__name__)
)
"""Every concrete config class the library ships."""

ENV_PREFIXES: tuple[str, ...] = tuple(
    sorted({str(cls.model_config.get("env_prefix", "")) for cls in CONFIG_CLASSES} - {""})
)
"""The env var prefix of every config class, e.g. ``"DUCKDB_"``."""

MINIMAL_KWARGS: dict[str, dict[str, str]] = {
    "ClickHouseConfig": {"host": "localhost", "username": "user"},
    "DatabricksConfig": {
        "uri": "databricks://token:t@example.cloud.databricks.com:443/sql/1.0/warehouses/w"
    },
    "DatabricksPythonConfig": {
        "host": "example.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/w",
        "token": "t",
    },
    "MySQLConfig": {"uri": "user:pass@tcp(localhost:3306)/db"},
    "QuackConfig": {"host": "localhost"},
    "SnowflakeConfig": {"account": "acct"},
    # In-memory SQLite allows only pool_size=1, so a file is used.
    "SQLiteConfig": {"database": "/tmp/pool.db"},
}
"""Keyword arguments that let each config class construct; classes not listed need none.

Lets a test build every config and reach its model validators, which pydantic runs
only once the fields validate.
"""


def minimal_kwargs(cls: type[BaseWarehouseConfig], **extra: Any) -> dict[str, Any]:
    """Return the kwargs that let ``cls`` construct, plus ``extra``, as a new dict."""
    return {**MINIMAL_KWARGS.get(cls.__name__, {}), **extra}
