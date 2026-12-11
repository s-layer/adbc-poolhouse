"""
Semi-integration tests for driver imports and pool creation wiring (TEST-01..04).

These tests run the driver import -> pool creation -> connect flow for every ADBC
backend. Real driver imports are used (not mocked), but the connect call is
replaced so each test can assert the exact call without credentials or network
access.

- Foundry drivers, DuckDB and SQLite: `adbc_driver_manager.dbapi.connect` is
  patched and the exact `driver=`, `entrypoint=` and `db_kwargs=` are asserted.
- PyPI drivers (Snowflake, BigQuery, PostgreSQL, FlightSQL, Quack): when the
  driver is installed, its own `dbapi.connect` is replaced by a stub with the
  real function's signature, so `create_adbc_connection` takes the same dispatch
  branch it takes for the real driver. When it is not installed, the manager
  path is asserted instead.
"""

from __future__ import annotations

import importlib.util
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr

from adbc_poolhouse import (
    BigQueryConfig,
    ClickHouseConfig,
    DatabricksConfig,
    DuckDBConfig,
    FlightSQLConfig,
    MSSQLConfig,
    MySQLConfig,
    PostgreSQLConfig,
    QuackConfig,
    RedshiftConfig,
    SnowflakeConfig,
    SQLiteConfig,
    TrinoConfig,
    close_pool,
    create_pool,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from adbc_poolhouse._base_config import BaseWarehouseConfig


_DATABRICKS_URI = "databricks://token:token@host:443/sql/1.0/warehouses/abc"  # pragma: allowlist secret  # noqa: E501


def _driver_installed(pkg_name: str) -> bool:
    """Check if a PyPI driver package is installed."""
    return importlib.util.find_spec(pkg_name) is not None


def _mock_conn() -> MagicMock:
    mock_conn = MagicMock()
    mock_conn.adbc_clone = MagicMock(return_value=MagicMock())
    return mock_conn


def _assert_manager_call(
    config: BaseWarehouseConfig,
    *,
    driver: str,
    entrypoint: str | None,
    db_kwargs: dict[str, str],
) -> None:
    """Build a pool from `config` and assert the exact driver manager connect call."""
    with patch("adbc_driver_manager.dbapi.connect", return_value=_mock_conn()) as mock_connect:
        close_pool(create_pool(config))
    mock_connect.assert_called_once_with(driver=driver, entrypoint=entrypoint, db_kwargs=db_kwargs)


def _assert_manager_fallback(config: BaseWarehouseConfig) -> None:
    """Driver package not installed: the config routes through the driver manager."""
    _assert_manager_call(
        config,
        driver=str(config._driver_path()),
        entrypoint=config._adbc_entrypoint(),
        db_kwargs=config.to_adbc_kwargs(),
    )


@pytest.mark.parametrize(
    ("make_config", "driver", "db_kwargs"),
    [
        (
            lambda: DatabricksConfig(
                host="host",
                http_path="/sql/1.0/warehouses/abc",
                token=SecretStr("token"),  # pragma: allowlist secret
            ),
            "databricks",
            {"uri": _DATABRICKS_URI},
        ),
        (lambda: RedshiftConfig(), "redshift", {}),
        (lambda: TrinoConfig(), "trino", {"ssl": "true", "ssl_verify": "true"}),
        (lambda: MSSQLConfig(), "mssql", {"trustServerCertificate": "false"}),
        (
            lambda: MySQLConfig(host="localhost", user="root", database="demo"),
            "mysql",
            {"uri": "root@tcp(localhost:3306)/demo"},
        ),
        (
            lambda: ClickHouseConfig(host="localhost", username="default"),
            "clickhouse",
            {"username": "default", "host": "localhost", "port": "8123"},
        ),
    ],
    ids=["databricks", "redshift", "trino", "mssql", "mysql", "clickhouse"],
)
def test_foundry_driver_wiring(
    make_config: Callable[[], BaseWarehouseConfig], driver: str, db_kwargs: dict[str, str]
) -> None:
    """
    Foundry drivers load by short name through the driver manager, no entrypoint.

    Each config is built in the test, after the autouse fixture has cleared the
    warehouse env vars, not at collection, where a set ``REDSHIFT_HOST`` or the
    like would leak into the exact ``db_kwargs``.
    """
    _assert_manager_call(make_config(), driver=driver, entrypoint=None, db_kwargs=db_kwargs)


def test_duckdb_wiring() -> None:
    """DuckDB loads its bundled library with the duckdb_adbc_init entrypoint."""
    config = DuckDBConfig()  # :memory: by default
    _assert_manager_call(
        config,
        driver=str(config._driver_path()),
        entrypoint="duckdb_adbc_init",
        db_kwargs={"path": ":memory:"},
    )


def test_sqlite_wiring() -> None:
    """SQLite goes through the driver manager (its dbapi signature does not fit)."""
    config = SQLiteConfig()  # :memory: by default
    _assert_manager_call(
        config,
        driver=str(config._driver_path()),
        entrypoint="AdbcDriverSqliteInit",
        db_kwargs={"uri": ":memory:"},
    )


class TestSnowflakeImports:
    """Semi-integration test: real Snowflake driver import, mocked connection."""

    def test_create_pool_wiring(self) -> None:
        """
        Snowflake takes the Family A branch: `connect(db_kwargs=...)`.

        The stub has the real `adbc_driver_snowflake.dbapi.connect` signature
        (optional `uri`, `db_kwargs`), so the dispatcher takes the branch it takes
        for the real driver; a `MagicMock` would read as `(*args, **kwargs)` and
        send the call down the `connect(**kwargs)` branch instead.
        """
        config = SnowflakeConfig(account="test")
        if not _driver_installed("adbc_driver_snowflake"):
            _assert_manager_fallback(config)
            return

        calls: list[dict[str, Any]] = []
        mock_conn = _mock_conn()

        def stub_connect(
            uri: str | None = None,
            db_kwargs: dict[str, str] | None = None,
            conn_kwargs: dict[str, str] | None = None,
            **kwargs: object,
        ) -> MagicMock:
            calls.append({"uri": uri, "db_kwargs": db_kwargs, "conn_kwargs": conn_kwargs, **kwargs})
            return mock_conn

        with patch("adbc_driver_snowflake.dbapi.connect", new=stub_connect):
            close_pool(create_pool(config))

        assert calls == [{"uri": None, "db_kwargs": config.to_adbc_kwargs(), "conn_kwargs": None}]
        assert calls[0]["db_kwargs"]["adbc.snowflake.sql.account"] == "test"


class TestBigQueryImports:
    """Semi-integration test: real BigQuery driver import, mocked connection."""

    def test_create_pool_wiring(self) -> None:
        """BigQuery takes the Family A branch: `connect(db_kwargs=...)`, no `uri` param."""
        config = BigQueryConfig(project_id="proj")
        if not _driver_installed("adbc_driver_bigquery"):
            _assert_manager_fallback(config)
            return

        calls: list[dict[str, Any]] = []
        mock_conn = _mock_conn()

        def stub_connect(
            db_kwargs: dict[str, str] | None = None,
            conn_kwargs: dict[str, str] | None = None,
            **kwargs: object,
        ) -> MagicMock:
            calls.append({"db_kwargs": db_kwargs, "conn_kwargs": conn_kwargs, **kwargs})
            return mock_conn

        with patch("adbc_driver_bigquery.dbapi.connect", new=stub_connect):
            close_pool(create_pool(config))

        assert calls == [{"db_kwargs": config.to_adbc_kwargs(), "conn_kwargs": None}]
        assert calls[0]["db_kwargs"] == {"adbc.bigquery.sql.project_id": "proj"}


class TestQuackImports:
    """Semi-integration test: real Quack driver import (if available), mocked connection."""

    def test_create_pool_wiring(self) -> None:
        """
        Import real Quack driver (if installed), mock connection, assert correct kwargs.

        When the Quack driver is installed, this exercises the Family A' dispatch
        branch (required-positional `uri` + keyword-only `db_kwargs`). The stub
        below reproduces the live `adbc_driver_quack.dbapi.connect` signature
        exactly so `inspect.signature` in `_driver_api.create_adbc_connection`
        sees `uri` as required-positional and routes the call accordingly.
        """
        config = QuackConfig(host="h")
        mock_conn = _mock_conn()

        if _driver_installed("adbc_driver_quack"):
            # Signature-preserving stub: shape matches
            # adbc_driver_quack.dbapi.connect so the dispatcher takes Family A'.
            captured: dict[str, Any] = {}

            def stub_connect(
                uri: str,
                *,
                db_kwargs: dict[str, str] | None = None,
                conn_kwargs: dict[str, str] | None = None,
                autocommit: bool = False,
            ) -> MagicMock:
                captured["uri"] = uri
                captured["db_kwargs"] = db_kwargs
                return mock_conn

            with patch("adbc_driver_quack.dbapi.connect", new=stub_connect):
                close_pool(create_pool(config))

            # uri arrived positionally; `uri` was popped from db_kwargs.
            assert captured["uri"] == "quack://h"
            assert "uri" not in (captured.get("db_kwargs") or {})
            # No token/tls set in this config, so db_kwargs is empty after pop.
            assert captured["db_kwargs"] == {}
        else:
            _assert_manager_fallback(config)


class TestPostgreSQLImports:
    """Semi-integration test: real PostgreSQL driver import, mocked connection."""

    def test_create_pool_wiring(self) -> None:
        """
        Import real PostgreSQL driver, mock connection, assert correct kwargs.

        When the PostgreSQL driver is installed, this exercises the Family A'
        dispatch branch (required-positional `uri` + `db_kwargs`). The stub
        reproduces the affected shape of `adbc_driver_postgresql.dbapi.connect`
        so `inspect.signature` routes the call through that branch.
        """
        config = PostgreSQLConfig(uri="postgresql://h:5432/db")
        mock_conn = _mock_conn()

        if _driver_installed("adbc_driver_postgresql"):
            # Signature-preserving stub: shape matches
            # adbc_driver_postgresql.dbapi.connect closely enough that the two
            # dispatch-detection conditions hold — `db_kwargs` in params AND
            # `uri` is required-positional (no default).
            captured: dict[str, Any] = {}

            def stub_connect(
                uri: str,
                db_kwargs: dict[str, str] | None = None,
                conn_kwargs: dict[str, str] | None = None,
                *,
                autocommit: bool = False,
                **kwargs: object,
            ) -> MagicMock:
                captured["uri"] = uri
                captured["db_kwargs"] = db_kwargs
                return mock_conn

            with patch("adbc_driver_postgresql.dbapi.connect", new=stub_connect):
                close_pool(create_pool(config))

            assert captured["uri"] == "postgresql://h:5432/db"
            assert "uri" not in (captured.get("db_kwargs") or {})
        else:
            _assert_manager_fallback(config)


class TestFlightSQLImports:
    """Semi-integration test: real FlightSQL driver import, mocked connection."""

    def test_create_pool_wiring(self) -> None:
        """
        Import real FlightSQL driver, mock connection, assert correct kwargs.

        When the FlightSQL driver is installed, this exercises the Family A'
        dispatch branch. The stub reproduces the affected shape of
        `adbc_driver_flightsql.dbapi.connect` so the dispatcher pops `uri`
        from kwargs and passes it positionally.
        """
        config = FlightSQLConfig(uri="grpc://localhost:8815")
        mock_conn = _mock_conn()

        if _driver_installed("adbc_driver_flightsql"):
            # Signature-preserving stub: shape matches
            # adbc_driver_flightsql.dbapi.connect closely enough for the two
            # detection conditions to hold (db_kwargs param + required uri).
            captured: dict[str, Any] = {}

            def stub_connect(
                uri: str,
                db_kwargs: dict[str, str] | None = None,
                conn_kwargs: dict[str, str] | None = None,
                **kwargs: object,
            ) -> MagicMock:
                captured["uri"] = uri
                captured["db_kwargs"] = db_kwargs
                return mock_conn

            with patch("adbc_driver_flightsql.dbapi.connect", new=stub_connect):
                close_pool(create_pool(config))

            assert captured["uri"] == "grpc://localhost:8815"
            assert "uri" not in (captured.get("db_kwargs") or {})
        else:
            _assert_manager_fallback(config)
