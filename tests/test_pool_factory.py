"""Integration tests for create_pool() factory (POOL-01..05, TEST-01, TEST-07)."""

import importlib
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
import sqlalchemy.pool

from adbc_poolhouse import (
    ConfigurationError,
    DuckDBConfig,
    PoolhouseError,
    SQLiteConfig,
    close_pool,
    create_pool,
    managed_pool,
)

if TYPE_CHECKING:
    from adbc_poolhouse._driver_api import Connection
    from adbc_poolhouse._pool_factory import _PoolhouseQueuePool

# Calls that break the signature on purpose, to test the run-time TypeError.
_create_pool_unchecked = cast("Any", create_pool)


def _adbc_source(pool: sqlalchemy.pool.QueuePool) -> "Connection":
    """Return the ADBC source connection of a pool built by `create_pool`."""
    source = cast("_PoolhouseQueuePool", pool)._adbc_source
    assert source is not None
    return source


class TestCreatePoolDuckDB:
    """POOL-01, POOL-02, POOL-03, TEST-01."""

    def test_create_pool_returns_queuepool(self, tmp_path: Path) -> None:
        """POOL-01: create_pool returns a QueuePool instance."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg)
        try:
            assert isinstance(pool, sqlalchemy.pool.QueuePool)
        finally:
            pool.dispose()
            _adbc_source(pool).close()

    def test_default_pool_settings(self, tmp_path: Path) -> None:
        """POOL-02: default pool settings are pool_size=5, max_overflow=3, timeout=30."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg)
        try:
            assert pool.size() == 5
            assert pool._max_overflow == 3
            assert pool._timeout == 30
        finally:
            pool.dispose()
            _adbc_source(pool).close()

    def test_pool_size_override(self, tmp_path: Path) -> None:
        """POOL-03: create_pool kwargs override defaults."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg, pool_size=10, recycle=7200)
        try:
            assert pool.size() == 10
        finally:
            pool.dispose()
            _adbc_source(pool).close()

    def test_checkout_query_checkin_dispose(self, tmp_path: Path) -> None:
        """TEST-01: full lifecycle — checkout, query, checkin, dispose."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg)
        try:
            conn = pool.connect()
            cur = conn.cursor()
            cur.execute("SELECT 42 AS answer")
            row = cur.fetchone()
            assert row == (42,)
            cur.close()
            conn.close()
            assert pool.checkedin() == 1
        finally:
            pool.dispose()
            _adbc_source(pool).close()

    @pytest.mark.optional_deps
    def test_sync_cursor_fetch_polars_returns_dataframe(self, tmp_path: Path) -> None:
        """
        A sync pool cursor's own `fetch_polars` returns a `polars.DataFrame`.

        The sync pool hands back the driver cursor unwrapped, so this is the
        driver manager's `fetch_polars`. Under polars 2, adbc-driver-manager 1.12
        and older return a one-column struct `Series` here (apache/arrow-adbc#4915);
        the `>=1.13.0` floor is what makes this hold.
        """
        polars = pytest.importorskip("polars")
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg)
        try:
            conn = pool.connect()
            cur = conn.cursor()
            cur.execute("SELECT 1::BIGINT AS a, 'x' AS b")
            df = cur.fetch_polars()
            assert isinstance(df, polars.DataFrame)
            assert df.schema == polars.Schema({"a": polars.Int64, "b": polars.String})
            assert df.to_dict(as_series=False) == {"a": [1], "b": ["x"]}
            cur.close()
            conn.close()
        finally:
            pool.dispose()
            _adbc_source(pool).close()


class TestDuckDBInMemoryShared:
    """Every pooled :memory: connection opens the one database its source connection holds."""

    @staticmethod
    def _create_table(conn: sqlalchemy.pool.PoolProxiedConnection) -> None:
        cur = conn.cursor()
        cur.execute("CREATE TABLE shared AS SELECT 42 AS x")
        cur.close()
        conn.commit()

    @staticmethod
    def _read_table(conn: sqlalchemy.pool.PoolProxiedConnection) -> list[tuple[int, ...]]:
        cur = conn.cursor()
        cur.execute("SELECT x FROM shared")
        rows = [tuple(row) for row in cur.fetchall()]
        cur.close()
        return rows

    def test_default_memory_pool_serves_five_connections_at_once(self) -> None:
        """The default :memory: pool hands out 5 distinct, working connections together."""
        with managed_pool(DuckDBConfig(max_overflow=0)) as pool:
            assert pool.size() == 5
            conns = [pool.connect() for _ in range(5)]
            try:
                assert len({id(c.dbapi_connection) for c in conns}) == 5
                self._create_table(conns[0])
                assert [self._read_table(c) for c in conns] == [[(42,)]] * 5
            finally:
                for c in conns:
                    c.close()

    def test_concurrent_connections_share_one_database(self) -> None:
        """A table committed on one checked-out connection is visible on another."""
        with managed_pool(DuckDBConfig(pool_size=2, max_overflow=0)) as pool:
            a = pool.connect()
            b = pool.connect()
            try:
                assert a.dbapi_connection is not b.dbapi_connection
                self._create_table(a)
                assert self._read_table(b) == [(42,)]
            finally:
                a.close()
                b.close()

    def test_replacement_connection_sees_existing_data(self) -> None:
        """A connection opened after every earlier one was discarded still sees the data."""
        with managed_pool(DuckDBConfig(pool_size=1, max_overflow=0)) as pool:
            conn = pool.connect()
            first = conn.dbapi_connection
            self._create_table(conn)
            conn.invalidate()  # closes the physical connection, as a recycle does
            conn.close()

            conn = pool.connect()
            try:
                assert conn.dbapi_connection is not first
                assert self._read_table(conn) == [(42,)]
            finally:
                conn.close()

    def test_separate_pools_do_not_share(self) -> None:
        """Sharing is per pool: a second :memory: pool starts with an empty database."""
        with (
            managed_pool(DuckDBConfig()) as first,
            managed_pool(DuckDBConfig()) as second,
        ):
            with first.connect() as conn:
                self._create_table(conn)
            with second.connect() as conn:
                cur = conn.cursor()
                cur.execute(
                    "SELECT count(*) FROM information_schema.tables WHERE table_name = 'shared'"
                )
                assert cur.fetchone() == (0,)
                cur.close()


class TestConfigPoolTuning:
    """Config tuning fields are forwarded to the pool (precedence: kwarg > config > default)."""

    @staticmethod
    def _close(pool: sqlalchemy.pool.QueuePool) -> None:
        pool.dispose()
        _adbc_source(pool).close()

    def test_config_pool_size_forwarded(self, tmp_path: Path) -> None:
        """A config's pool_size/max_overflow reach the pool without an explicit kwarg."""
        cfg = DuckDBConfig(database=str(tmp_path / "t.db"), pool_size=10, max_overflow=7)
        pool = create_pool(cfg)
        try:
            assert pool.size() == 10
            assert pool._max_overflow == 7
        finally:
            self._close(pool)

    def test_explicit_kwarg_overrides_config(self, tmp_path: Path) -> None:
        """An explicit create_pool kwarg wins over the config field."""
        cfg = DuckDBConfig(database=str(tmp_path / "t.db"), pool_size=10)
        pool = create_pool(cfg, pool_size=2)
        try:
            assert pool.size() == 2
        finally:
            self._close(pool)

    def test_env_var_pool_size_forwarded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A pool_size loaded from the environment reaches the pool."""
        monkeypatch.setenv("DUCKDB_DATABASE", str(tmp_path / "env.db"))
        monkeypatch.setenv("DUCKDB_POOL_SIZE", "8")
        pool = create_pool(DuckDBConfig())
        try:
            assert pool.size() == 8
        finally:
            self._close(pool)

    def test_managed_pool_forwards_config_tuning(self, tmp_path: Path) -> None:
        """managed_pool honors config tuning the same way as create_pool."""
        cfg = DuckDBConfig(database=str(tmp_path / "t.db"), pool_size=6)
        with managed_pool(cfg) as pool:
            assert pool.size() == 6

    def test_config_pre_ping_forwarded(self, tmp_path: Path) -> None:
        """A config's pre_ping reaches the pool (it is a real config field)."""
        cfg = DuckDBConfig(database=str(tmp_path / "t.db"), pre_ping=True)
        pool = create_pool(cfg)
        try:
            assert pool._pre_ping is True
        finally:
            self._close(pool)

    def test_config_timeout_and_recycle_forwarded(self, tmp_path: Path) -> None:
        """Timeout and recycle also flow from the config to the pool."""
        cfg = DuckDBConfig(database=str(tmp_path / "t.db"), timeout=45, recycle=1200)
        pool = create_pool(cfg)
        try:
            assert pool._timeout == 45
            assert pool._recycle == 1200
        finally:
            self._close(pool)


class TestArrowAllocatorCleanup:
    """POOL-04, TEST-07: Arrow allocator cleanup via reset event."""

    def test_no_cursor_accumulation_after_checkin_cycles(self, tmp_path: Path) -> None:
        """TEST-07: checkin closes every cursor left open, so none accumulate."""
        cfg = DuckDBConfig(database=str(tmp_path / "leak_test.db"))
        pool = create_pool(cfg)
        try:
            # Any: `_closed` is the dbapi cursor's private flag, not on the DBAPICursor type.
            cursors: list[Any] = []
            for i in range(10):
                conn = pool.connect()
                cur = conn.cursor()
                cur.execute(f"SELECT {i} AS val")
                cursors.append(cur)
                # Intentionally do NOT close the cursor before checkin:
                # the reset event listener must close it on return.
                conn.close()

            assert all(c._closed for c in cursors)

            # The pool still works after the cycles.
            conn = pool.connect()
            cur = conn.cursor()
            cur.execute("SELECT 999")
            assert cur.fetchone() == (999,)
            cur.close()
            conn.close()
        finally:
            close_pool(pool)


class TestNoGlobalState:
    """POOL-05: importing adbc_poolhouse creates no pool or connection."""

    def test_import_creates_no_pool_or_connection(self) -> None:
        """POOL-05: import adbc_poolhouse produces no module-level pool/connection."""
        import adbc_poolhouse

        # Inspect module namespace — no QueuePool or Connection attributes.
        # The lazy async entry points (PEP 562 ``__getattr__``) raise ImportError
        # on access when the optional ``[async]`` extra (anyio) is absent — the
        # supported sync-only install. Those names are by definition not a
        # module-level QueuePool, so skip exactly them; any OTHER name that fails
        # to read is a real regression and should still raise here.
        for name in dir(adbc_poolhouse):
            if name in adbc_poolhouse._LAZY_ASYNC_NAMES:
                continue
            val = getattr(adbc_poolhouse, name)
            assert not isinstance(val, sqlalchemy.pool.QueuePool), (
                f"Module-level QueuePool found: {name}"
            )

    def test_reimport_creates_no_pool(self) -> None:
        """POOL-05: re-importing module does not create pools."""
        importlib.reload(importlib.import_module("adbc_poolhouse"))
        import adbc_poolhouse

        for name in dir(adbc_poolhouse):
            if name in adbc_poolhouse._LAZY_ASYNC_NAMES:
                continue
            val = getattr(adbc_poolhouse, name)
            assert not isinstance(val, sqlalchemy.pool.QueuePool)


class TestDatabricksPoolFactory:
    """Mock pool-factory wiring tests for Databricks decomposed-field mode."""

    def test_decomposed_fields_wiring(self) -> None:
        """Decomposed Databricks config passes URL-encoded URI to create_adbc_connection."""
        from unittest.mock import MagicMock, patch

        from pydantic import SecretStr

        from adbc_poolhouse import DatabricksConfig, create_pool

        config = DatabricksConfig(
            host="host",
            http_path="/sql/1.0/warehouses/abc",
            token=SecretStr("dapi+test=value/path"),  # pragma: allowlist secret
        )
        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(config)
            pool.dispose()

        expected_uri = "databricks://token:dapi%2Btest%3Dvalue%2Fpath@host:443/sql/1.0/warehouses/abc"  # pragma: allowlist secret  # noqa: E501
        mock_factory.assert_called_once()
        call_args = mock_factory.call_args
        # create_adbc_connection(driver_path, kwargs, entrypoint=entrypoint)
        # kwargs is the second positional argument (index 1)
        actual_kwargs = call_args.args[1]
        assert actual_kwargs.get("uri") == expected_uri


class TestMySQLPoolFactory:
    """Mock pool-factory wiring tests for MySQLConfig decomposed-field mode."""

    def test_decomposed_fields_wiring(self) -> None:
        """Decomposed MySQLConfig passes correct Go DSN URI to create_adbc_connection."""
        from unittest.mock import MagicMock, patch

        from pydantic import SecretStr

        from adbc_poolhouse import MySQLConfig, create_pool

        config = MySQLConfig(
            host="localhost",
            user="root",
            password=SecretStr("my-secret-pw"),  # pragma: allowlist secret
            database="demo",
        )
        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(config)
            pool.dispose()

        expected_uri = "root:my-secret-pw@tcp(localhost:3306)/demo"  # pragma: allowlist secret
        mock_factory.assert_called_once()
        call_args = mock_factory.call_args
        actual_kwargs = call_args.args[1]
        assert actual_kwargs.get("uri") == expected_uri


class TestClickHousePoolFactory:
    """Mock pool-factory wiring tests for ClickHouseConfig."""

    def test_decomposed_fields_wiring(self) -> None:
        """Decomposed ClickHouseConfig passes username/host/port directly to ADBC."""
        from unittest.mock import MagicMock, patch

        from pydantic import SecretStr

        from adbc_poolhouse import ClickHouseConfig, create_pool

        config = ClickHouseConfig(
            host="localhost",
            username="default",
            password=SecretStr("secret"),  # pragma: allowlist secret
            database="mydb",
        )
        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(config)
            pool.dispose()

        mock_factory.assert_called_once()
        actual_kwargs = mock_factory.call_args.args[1]
        assert actual_kwargs.get("username") == "default"
        assert actual_kwargs.get("host") == "localhost"
        assert "uri" not in actual_kwargs, "ClickHouse decomposed mode must not emit uri kwarg"

    def test_uri_mode_wiring(self) -> None:
        """URI ClickHouseConfig passes uri kwarg to create_adbc_connection."""
        from unittest.mock import MagicMock, patch

        from pydantic import SecretStr

        from adbc_poolhouse import ClickHouseConfig, create_pool

        config = ClickHouseConfig(
            uri=SecretStr("http://user:pass@localhost:8123/db")
        )  # pragma: allowlist secret
        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(config)
            pool.dispose()

        mock_factory.assert_called_once()
        actual_kwargs = mock_factory.call_args.args[1]
        _expected = "http://user:pass@localhost:8123/db"  # pragma: allowlist secret
        assert actual_kwargs.get("uri") == _expected


class TestExceptionHierarchy:
    """Exception hierarchy: PoolhouseError, ConfigurationError, DuckDBConfig database check."""

    def test_poolhouse_error_importable(self) -> None:
        assert issubclass(PoolhouseError, Exception)

    def test_configuration_error_hierarchy(self) -> None:
        assert issubclass(ConfigurationError, PoolhouseError)
        assert issubclass(ConfigurationError, ValueError)

    def test_database_empty_string_raises_configuration_error(self) -> None:
        """database='' is rejected (must be a non-empty string)."""
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            DuckDBConfig(database="")


class TestRawDriverPath:
    """RAW-01: Tests for the driver_path overload."""

    def test_raw_driver_path_creates_pool(self) -> None:
        """create_pool(driver_path=...) calls create_adbc_connection with correct args."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(driver_path="test_driver", db_kwargs={"path": "/tmp/db"})
            try:
                assert isinstance(pool, sqlalchemy.pool.QueuePool)
            finally:
                pool.dispose()

        mock_factory.assert_called_once_with(
            "test_driver",
            {"path": "/tmp/db"},
            entrypoint=None,
            dbapi_module=None,
        )

    def test_raw_driver_path_with_entrypoint(self) -> None:
        """create_pool(driver_path=..., entrypoint=...) passes entrypoint through."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(
                driver_path="test_driver",
                db_kwargs={},
                entrypoint="my_init",
            )
            pool.dispose()

        mock_factory.assert_called_once_with(
            "test_driver",
            {},
            entrypoint="my_init",
            dbapi_module=None,
        )

    def test_raw_driver_path_pool_tuning(self) -> None:
        """Pool tuning kwargs are applied to the QueuePool."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ):
            pool = create_pool(
                driver_path="d",
                db_kwargs={},
                pool_size=10,
                max_overflow=5,
                timeout=60,
                recycle=1800,
                pre_ping=True,
            )
            try:
                assert pool.size() == 10
                assert pool._max_overflow == 5
                assert pool._timeout == 60
            finally:
                pool.dispose()


class TestRawDbApiModule:
    """RAW-02: Tests for the dbapi_module overload."""

    def test_raw_dbapi_module_creates_pool(self) -> None:
        """create_pool(dbapi_module=...) calls create_adbc_connection with correct args."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(
                dbapi_module="my.custom.dbapi",
                db_kwargs={"host": "localhost"},
            )
            try:
                assert isinstance(pool, sqlalchemy.pool.QueuePool)
            finally:
                pool.dispose()

        mock_factory.assert_called_once_with(
            "",
            {"host": "localhost"},
            entrypoint=None,
            dbapi_module="my.custom.dbapi",
        )


class TestManagedPoolRaw:
    """RAW-03: Tests for managed_pool raw variants."""

    def test_managed_raw_driver_path(self) -> None:
        """managed_pool(driver_path=...) yields pool and closes on exit."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with (
            patch(
                "adbc_poolhouse._pool_factory.create_adbc_connection",
                return_value=mock_conn,
            ),
            managed_pool(driver_path="d", db_kwargs={}) as pool,
        ):
            assert isinstance(pool, sqlalchemy.pool.QueuePool)

    def test_managed_raw_dbapi_module(self) -> None:
        """managed_pool(dbapi_module=...) yields pool and closes on exit."""
        from unittest.mock import MagicMock, patch

        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with (
            patch(
                "adbc_poolhouse._pool_factory.create_adbc_connection",
                return_value=mock_conn,
            ),
            managed_pool(dbapi_module="m.dbapi", db_kwargs={}) as pool,
        ):
            assert isinstance(pool, sqlalchemy.pool.QueuePool)


class TestRawCreatePoolErrors:
    """RAW-04, RAW-05: Tests for error conditions."""

    def test_missing_args_raises_type_error(self) -> None:
        """create_pool() with no args raises TypeError."""
        with pytest.raises(TypeError, match="requires one of"):
            _create_pool_unchecked()

    def test_pool_tuning_only_raises_type_error(self) -> None:
        """create_pool(pool_size=10) with only pool tuning raises TypeError."""
        with pytest.raises(TypeError, match="requires one of"):
            _create_pool_unchecked(pool_size=10)

    def test_mutual_exclusive_raises_type_error(self) -> None:
        """create_pool(driver_path=..., dbapi_module=...) raises TypeError."""
        with pytest.raises(TypeError, match="driver_path or dbapi_module, not both"):
            _create_pool_unchecked(driver_path="x", dbapi_module="y", db_kwargs={})

    def test_driver_path_without_db_kwargs_raises_type_error(self) -> None:
        """create_pool(driver_path=...) without db_kwargs raises TypeError."""
        with pytest.raises(TypeError, match="db_kwargs is required"):
            _create_pool_unchecked(driver_path="x")

    def test_dbapi_module_without_db_kwargs_raises_type_error(self) -> None:
        """create_pool(dbapi_module=...) without db_kwargs raises TypeError."""
        with pytest.raises(TypeError, match="db_kwargs is required"):
            _create_pool_unchecked(dbapi_module="m")

    @pytest.mark.parametrize(
        "raw_args",
        [
            {"driver_path": "x"},
            {"dbapi_module": "m"},
            {"db_kwargs": {"uri": "x"}},
            {"entrypoint": "e"},
        ],
    )
    def test_config_with_raw_driver_args_raises_type_error(self, raw_args: dict[str, Any]) -> None:
        """A config plus raw driver arguments is rejected, not silently half-ignored."""
        with pytest.raises(TypeError, match="config or raw driver arguments, not both"):
            create_pool(DuckDBConfig(), **raw_args)


class TestSQLitePoolFactory:
    """Mock wiring and integration tests for SQLite via create_pool()."""

    def test_in_memory_wiring(self) -> None:
        """Mock: create_pool(SQLiteConfig()) passes correct kwargs to create_adbc_connection."""
        from unittest.mock import MagicMock, patch

        config = SQLiteConfig()  # database=":memory:", pool_size=1
        mock_conn = MagicMock()
        mock_conn.adbc_clone = MagicMock(return_value=MagicMock())

        with patch(
            "adbc_poolhouse._pool_factory.create_adbc_connection",
            return_value=mock_conn,
        ) as mock_factory:
            pool = create_pool(config)
            pool.dispose()

        mock_factory.assert_called_once()
        call_args = mock_factory.call_args
        actual_kwargs = call_args.args[1]
        assert actual_kwargs == {"uri": ":memory:"}

    def test_sqlite_in_memory_query(self) -> None:
        """Integration: create_pool(SQLiteConfig()) executes SELECT 42 via real SQLite driver."""
        cfg = SQLiteConfig(database=":memory:", pool_size=1)
        pool = create_pool(cfg)
        try:
            conn = pool.connect()
            cur = conn.cursor()
            cur.execute("SELECT 42 AS answer")
            row = cur.fetchone()
            assert row == (42,)
            cur.close()
            conn.close()
        finally:
            pool.dispose()
            _adbc_source(pool).close()

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"max_overflow": 3}, 'max_overflow=3 with database=":memory:"'),
            ({"pool_size": 2}, 'pool_size=2 with database=":memory:"'),
        ],
    )
    def test_in_memory_keyword_overrides_are_rejected(
        self, kwargs: dict[str, Any], match: str
    ) -> None:
        """A keyword cannot open a second connection on the shared in-memory database."""
        with pytest.raises(ConfigurationError, match=match):
            create_pool(SQLiteConfig(), **kwargs)

    def test_file_database_keyword_overrides_are_allowed(self, tmp_path: Path) -> None:
        pool = create_pool(
            SQLiteConfig(database=str(tmp_path / "x.db")), pool_size=2, max_overflow=1
        )
        try:
            assert (pool.size(), pool._max_overflow) == (2, 1)  # noqa: SLF001
        finally:
            close_pool(pool)

    def test_in_memory_pool_hands_out_one_connection(self) -> None:
        """The default in-memory pool opens no overflow connection on the shared database."""
        import sqlalchemy.exc

        pool = create_pool(SQLiteConfig(), timeout=0)
        try:
            held = pool.connect()
            with pytest.raises(sqlalchemy.exc.TimeoutError):
                pool.connect()
            held.close()
        finally:
            close_pool(pool)


class TestRawDuckDBIntegration:
    """RAW-09: End-to-end test using raw driver_path with real DuckDB driver."""

    def test_raw_duckdb_driver_path_query(self, tmp_path: Path) -> None:
        """create_pool(driver_path=...) creates a working pool with real DuckDB."""
        import adbc_driver_duckdb

        pool = create_pool(
            driver_path=adbc_driver_duckdb.driver_path(),
            db_kwargs={"path": str(tmp_path / "raw_test.db")},
            entrypoint="duckdb_adbc_init",
            pool_size=1,
        )
        try:
            conn = pool.connect()
            cur = conn.cursor()
            cur.execute("SELECT 42 AS answer")
            row = cur.fetchone()
            assert row == (42,)
            cur.close()
            conn.close()
        finally:
            pool.dispose()
            _adbc_source(pool).close()


class TestPoolTuningRanges:
    """Keyword pool tuning is checked like the config fields, before any connection opens."""

    @pytest.mark.parametrize(
        ("field", "value", "match"),
        [
            ("pool_size", -1, "pool_size must be >= 0"),
            ("max_overflow", -2, "max_overflow must be >= -1"),
            ("timeout", -1, "timeout must be >= 0"),
            ("recycle", 0, "recycle must be -1"),
            ("recycle", -2, "recycle must be -1"),
        ],
    )
    def test_create_pool_rejects_out_of_range_keyword(
        self, tmp_path: Path, field: str, value: int, match: str
    ) -> None:
        """An out-of-range keyword override raises, although the config itself is valid."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        kwargs: dict[str, Any] = {field: value}
        with pytest.raises(ConfigurationError, match=match):
            create_pool(cfg, **kwargs)

    def test_raw_driver_path_checks_tuning_before_loading_driver(self) -> None:
        """The check runs before the driver loads, so a bad value opens nothing."""
        with pytest.raises(ConfigurationError, match="timeout must be >= 0"):
            create_pool(
                driver_path="/nonexistent/driver.so",
                db_kwargs={},
                timeout=-5,
            )

    def test_raw_dbapi_module_checks_tuning_before_import(self) -> None:
        with pytest.raises(ConfigurationError, match="max_overflow must be >= -1"):
            create_pool(dbapi_module="nonexistent_module.dbapi", db_kwargs={}, max_overflow=-2)

    def test_protocol_config_values_are_checked(self) -> None:
        """
        A third-party config that only satisfies WarehouseConfig has no validators.

        Its own out-of-range field reaches the pool factory with no keyword set, so
        the check has to run on the resolved value, not only on explicit keywords.
        """

        class ProtocolConfig:
            pool_size = 5
            max_overflow = 3
            timeout = -1
            recycle = 3600

            def _adbc_entrypoint(self) -> str | None:
                return None

            def _driver_path(self) -> str:
                return "/nonexistent/driver.so"

            def _dbapi_module(self) -> str | None:
                return None

            def to_adbc_kwargs(self) -> dict[str, str]:
                return {}

        with pytest.raises(ConfigurationError, match="timeout must be >= 0"):
            create_pool(ProtocolConfig())

    def test_argument_mix_is_reported_before_tuning(self, tmp_path: Path) -> None:
        """A config mixed with raw driver args raises TypeError, whatever the tuning."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        with pytest.raises(TypeError, match="not both"):
            _create_pool_unchecked(cfg, driver_path="x.so", max_overflow=-2)

    def test_keyword_pair_with_no_connections_is_rejected(self, tmp_path: Path) -> None:
        """pool_size=0 with max_overflow=0 would time out on every checkout."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        with pytest.raises(ConfigurationError, match="allows no connections"):
            create_pool(cfg, pool_size=0, max_overflow=0)

    def test_managed_pool_checks_keywords(self, tmp_path: Path) -> None:
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        with (
            pytest.raises(ConfigurationError, match="pool_size must be >= 0"),
            managed_pool(cfg, pool_size=-1),
        ):
            pass

    def test_timeout_zero_fails_at_once_when_exhausted(self, tmp_path: Path) -> None:
        """timeout=0 is SQLAlchemy's fail-fast setting, so it is accepted and honoured."""
        import sqlalchemy.exc

        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg, pool_size=1, max_overflow=0, timeout=0)
        try:
            held = pool.connect()
            with pytest.raises(sqlalchemy.exc.TimeoutError):
                pool.connect()
            held.close()
        finally:
            close_pool(pool)

    def test_unlimited_overflow_goes_past_pool_size(self, tmp_path: Path) -> None:
        """max_overflow=-1 is accepted and lets a sync pool open more than pool_size + 3."""
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"))
        pool = create_pool(cfg, pool_size=1, max_overflow=-1, timeout=0)
        try:
            held = [pool.connect() for _ in range(6)]
            assert pool.checkedout() == 6
            for conn in held:
                conn.close()
        finally:
            close_pool(pool)

    def test_recycle_off_is_accepted(self, tmp_path: Path) -> None:
        cfg = DuckDBConfig(database=str(tmp_path / "test.db"), recycle=-1)
        pool = create_pool(cfg)
        try:
            assert pool._recycle == -1  # noqa: SLF001
        finally:
            close_pool(pool)
