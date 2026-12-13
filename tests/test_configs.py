"""Unit tests for all adbc_poolhouse config models (TEST-04)."""

import sys
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from adbc_poolhouse import (
    BigQueryConfig,
    ClickHouseConfig,
    DatabricksConfig,
    DatabricksPythonConfig,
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
)


class TestDuckDBConfig:
    def test_default_construction(self) -> None:
        d = DuckDBConfig()
        assert d.database == ":memory:"
        assert d.pool_size == 5  # in-memory shares one database, so no 1-connection cap
        assert d.max_overflow == 3
        assert d.timeout == 30
        assert d.recycle == 3600
        assert d.read_only is False

    def test_memory_pool_size_gt1_is_valid(self) -> None:
        """Pooled :memory: connections share one database, so pool_size > 1 is allowed."""
        d = DuckDBConfig(database=":memory:", pool_size=4)
        assert d.pool_size == 4

    def test_env_memory_pool_size_gt1_is_valid(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """DUCKDB_POOL_SIZE > 1 with the default :memory: database is accepted."""
        monkeypatch.setenv("DUCKDB_POOL_SIZE", "3")
        d = DuckDBConfig()
        assert d.database == ":memory:"
        assert d.pool_size == 3

    def test_memory_pool_size_1_is_valid(self) -> None:
        d = DuckDBConfig(database=":memory:", pool_size=1)
        assert d.pool_size == 1

    def test_file_database_pool_size_gt1_is_valid(self) -> None:
        d = DuckDBConfig(database="/tmp/test.duckdb", pool_size=5)
        assert d.pool_size == 5

    def test_file_database_defaults_pool_size_5(self) -> None:
        """A file-backed database defaults pool_size to 5."""
        d = DuckDBConfig(database="/tmp/test.duckdb")
        assert d.pool_size == 5

    def test_env_file_database_defaults_pool_size_5(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A file database from the environment (no pool_size set) defaults to 5."""
        monkeypatch.setenv("DUCKDB_DATABASE", "/tmp/test.duckdb")
        assert DuckDBConfig().pool_size == 5


class TestSnowflakeConfig:
    def test_basic_construction(self) -> None:
        s = SnowflakeConfig(account="myaccount")
        assert s.account == "myaccount"
        assert s.pool_size == 5
        assert s.password is None

    def test_private_key_mutual_exclusion(self) -> None:
        pem = SecretStr("-----BEGIN PRIVATE KEY-----")  # pragma: allowlist secret
        with pytest.raises(ValidationError, match="private_key_path"):
            SnowflakeConfig(
                account="myaccount",
                private_key_path=Path("/tmp/key.p8"),
                private_key_pem=pem,
            )

    def test_private_key_path_only_valid(self) -> None:
        s = SnowflakeConfig(account="myaccount", private_key_path=Path("/tmp/key.p8"))
        assert s.private_key_path == Path("/tmp/key.p8")
        assert s.private_key_pem is None

    def test_private_key_pem_only_valid(self) -> None:
        pem = SecretStr("-----BEGIN")  # pragma: allowlist secret
        s = SnowflakeConfig(account="myaccount", private_key_pem=pem)
        assert s.private_key_pem is not None
        assert s.private_key_path is None

    def test_password_is_secret_str(self) -> None:
        pwd = SecretStr("supersecret")  # pragma: allowlist secret
        s = SnowflakeConfig(account="myaccount", password=pwd)
        assert "supersecret" not in repr(s)
        assert s.password is not None
        assert s.password.get_secret_value() == "supersecret"


class TestApacheBackendConfigs:
    """Smoke tests for BigQuery, PostgreSQL, FlightSQL."""

    def test_bigquery_default_construction(self) -> None:
        bq = BigQueryConfig()
        assert bq.pool_size == 5

    def test_postgresql_default_construction(self) -> None:
        pg = PostgreSQLConfig()
        assert pg.pool_size == 5
        assert pg.use_copy is True

    def test_flightsql_default_construction(self) -> None:
        f = FlightSQLConfig()
        assert f.pool_size == 5
        assert f.tls_skip_verify is False


class TestPostgreSQLConfig:
    """Unit tests for PostgreSQLConfig — individual fields and env prefix."""

    def test_individual_fields_constructs(self) -> None:
        """PostgreSQLConfig with host/user/database constructs and reads back correctly."""
        c = PostgreSQLConfig(host="db.example.com", user="me", database="mydb")
        assert c.host == "db.example.com"
        assert c.user == "me"
        assert c.database == "mydb"
        assert c.port is None

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = PostgreSQLConfig(
            host="db.example.com",
            user="me",
            password=SecretStr("hunter2"),  # pragma: allowlist secret
            database="mydb",
        )
        assert "hunter2" not in repr(c)


class TestFoundryBackendConfigs:
    """Smoke tests for Databricks, Redshift, Trino, MSSQL."""

    def test_databricks_no_args_raises(self) -> None:
        """DatabricksConfig() with no connection spec raises ValidationError."""
        with pytest.raises(ValidationError):
            DatabricksConfig()

    def test_databricks_uri_constructs(self) -> None:
        """DatabricksConfig with uri= constructs successfully."""
        db = DatabricksConfig(
            uri=SecretStr("databricks://token:dapi@host:443/sql/1.0/warehouses/abc")
        )  # pragma: allowlist secret
        assert db.pool_size == 5

    def test_databricks_token_is_secret_str(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DATABRICKS_HOST", "adb-xxx.azuredatabricks.net")
        monkeypatch.setenv("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/abc")
        monkeypatch.setenv("DATABRICKS_TOKEN", "dapi123")  # pragma: allowlist secret
        db = DatabricksConfig()
        assert isinstance(db.token, SecretStr)
        assert "dapi123" not in repr(db)

    def test_databricks_catalog_and_schema_appended(self) -> None:
        """Decomposed mode appends ?catalog=...&schema=... when both are set."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
            catalog="my_catalog",
            schema="my_schema",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert uri.endswith("?catalog=my_catalog&schema=my_schema")

    def test_databricks_only_catalog_appended(self) -> None:
        """Only catalog set -> ?catalog=... present, schema= absent."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
            catalog="my_catalog",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert "catalog=my_catalog" in uri
        assert "schema=" not in uri

    def test_databricks_only_schema_appended(self) -> None:
        """Only schema set -> ?schema=... present, catalog= absent."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
            schema="my_schema",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert "schema=my_schema" in uri
        assert "catalog=" not in uri

    def test_databricks_no_namespace_no_query_string(self) -> None:
        """Both catalog and schema None -> no query string (regression guard)."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert "?" not in uri

    def test_databricks_namespace_percent_encoded(self) -> None:
        """Reserved chars in catalog/schema are percent-encoded in the URI."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
            schema="a b/c",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert "a b/c" not in uri
        assert "%20" in uri
        assert "%2F" in uri

    def test_databricks_uri_mode_verbatim_with_namespace(self) -> None:
        """URI mode returns the user URI verbatim even when catalog/schema are set."""
        raw = "databricks://token:dapi@host:443/sql/1.0/warehouses/abc"  # pragma: allowlist secret
        db = DatabricksConfig(
            uri=SecretStr(raw),  # pragma: allowlist secret
            catalog="my_catalog",
            schema="my_schema",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert uri == raw
        assert "?catalog" not in uri

    def test_databricks_token_stays_in_built_uri(self) -> None:
        """Built URI holds the token; `db.token` stays a SecretStr and `repr` does not leak it."""
        db = DatabricksConfig(
            host="h",
            http_path="/p",
            token=SecretStr("dapi-secret"),  # pragma: allowlist secret
            catalog="my_catalog",
        )
        uri = db.to_adbc_kwargs()["uri"]
        assert "token:dapi-secret@" in uri
        assert isinstance(db.token, SecretStr)
        assert "dapi-secret" not in repr(db)

    def test_redshift_default_construction(self) -> None:
        rs = RedshiftConfig()
        assert rs.pool_size == 5

    def test_trino_default_construction(self) -> None:
        t = TrinoConfig()
        assert t.ssl is True
        assert t.ssl_verify is True

    def test_mssql_default_construction(self) -> None:
        m = MSSQLConfig()
        assert m.trust_server_certificate is False


class TestSQLiteConfig:
    def test_default_construction(self) -> None:
        s = SQLiteConfig()
        assert s.database == ":memory:"
        assert s.pool_size == 1
        assert s.max_overflow == 0  # in-memory: one connection, no overflow
        assert s.timeout == 30
        assert s.recycle == 3600

    def test_memory_pool_size_validator_fires(self) -> None:
        with pytest.raises(ValidationError, match='pool_size=2 with database=":memory:"'):
            SQLiteConfig(database=":memory:", pool_size=2)

    def test_memory_pool_size_0_is_rejected(self) -> None:
        """pool_size=0 means no limit on idle connections, so it races like pool_size > 1."""
        # With the in-memory max_overflow of 0 the pool could open nothing at all.
        with pytest.raises(ValidationError, match="pool_size=0 with max_overflow=0"):
            SQLiteConfig(database=":memory:", pool_size=0)
        with pytest.raises(ValidationError, match='pool_size=0 with database=":memory:"'):
            SQLiteConfig(database=":memory:", pool_size=0, max_overflow=1)

    def test_file_database_pool_size_0_is_valid(self) -> None:
        s = SQLiteConfig(database="/tmp/x.db", pool_size=0)
        assert s.pool_size == 0

    def test_memory_pool_size_1_is_valid(self) -> None:
        s = SQLiteConfig(database=":memory:", pool_size=1)
        assert s.pool_size == 1

    def test_file_database_pool_size_gt1_is_valid(self) -> None:
        s = SQLiteConfig(database="/tmp/x.db", pool_size=5)
        assert s.pool_size == 5

    def test_file_database_defaults_pool_size_5(self) -> None:
        """A file-backed database defaults pool_size to 5."""
        s = SQLiteConfig(database="/tmp/x.db")
        assert s.pool_size == 5

    def test_file_database_defaults_max_overflow_3(self) -> None:
        """A file-backed database keeps the other backends' overflow default."""
        s = SQLiteConfig(database="/tmp/x.db")
        assert s.max_overflow == 3

    @pytest.mark.parametrize("max_overflow", [1, 3, -1])
    def test_memory_max_overflow_is_rejected(self, max_overflow: int) -> None:
        """Overflow connections would share the one in-memory database too."""
        with pytest.raises(
            ValidationError, match=f'max_overflow={max_overflow} with database=":memory:"'
        ):
            SQLiteConfig(database=":memory:", max_overflow=max_overflow)

    def test_env_memory_max_overflow_is_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SQLITE_MAX_OVERFLOW", "2")
        with pytest.raises(ValidationError, match='max_overflow=2 with database=":memory:"'):
            SQLiteConfig()

    def test_env_file_database_gets_file_defaults(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A database path from the environment gets the file defaults too."""
        monkeypatch.setenv("SQLITE_DATABASE", "/tmp/x.db")
        s = SQLiteConfig()
        assert (s.pool_size, s.max_overflow) == (5, 3)

    def test_file_database_keeps_explicit_tuning(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SQLITE_MAX_OVERFLOW", "1")
        s = SQLiteConfig(database="/tmp/x.db", pool_size=2)
        assert (s.pool_size, s.max_overflow) == (2, 1)

    def test_file_database_max_overflow_is_valid(self) -> None:
        s = SQLiteConfig(database="/tmp/x.db", max_overflow=2)
        assert s.max_overflow == 2


class TestMySQLConfig:
    """Unit tests for MySQLConfig — connection validation and env prefix."""

    def test_no_args_raises(self) -> None:
        """MySQLConfig() with no connection spec raises ValidationError."""
        with pytest.raises(ValidationError):
            MySQLConfig()

    def test_uri_mode_constructs(self) -> None:
        """MySQLConfig with uri= constructs successfully."""
        c = MySQLConfig(uri=SecretStr("mysql://user:pass@host:3306/db"))  # pragma: allowlist secret
        assert c.uri is not None

    def test_decomposed_no_password(self) -> None:
        """MySQLConfig with host/user/database and no password constructs."""
        c = MySQLConfig(host="localhost", user="root", database="demo")
        assert c.password is None
        assert c.port == 3306

    def test_decomposed_with_password(self) -> None:
        """MySQLConfig with host/user/database/password constructs."""
        c = MySQLConfig(
            host="localhost",
            user="root",
            password=SecretStr("secret"),  # pragma: allowlist secret
            database="demo",
        )
        assert c.password is not None

    def test_host_only_raises(self) -> None:
        """MySQLConfig(host=...) with missing user and database raises ValidationError."""
        with pytest.raises(ValidationError):
            MySQLConfig(host="localhost")

    def test_host_and_user_raises(self) -> None:
        """MySQLConfig(host=..., user=...) with missing database raises ValidationError."""
        with pytest.raises(ValidationError):
            MySQLConfig(host="localhost", user="root")

    def test_custom_port(self) -> None:
        """MySQLConfig accepts a non-default port."""
        c = MySQLConfig(host="h", user="u", database="db", port=5306)
        assert c.port == 5306

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = MySQLConfig(
            host="h",
            user="u",
            password=SecretStr("hunter2"),  # pragma: allowlist secret
            database="db",
        )
        assert "hunter2" not in repr(c)


class TestRedshiftConfig:
    """Unit tests for RedshiftConfig — individual fields, SecretStr, and env prefix."""

    def test_uri_mode_constructs(self) -> None:
        """RedshiftConfig with uri= constructs successfully."""
        c = RedshiftConfig(uri="redshift://host:5439/mydb")
        assert c.uri == "redshift://host:5439/mydb"

    def test_individual_fields_construct(self) -> None:
        """RedshiftConfig with host/user/database constructs correctly."""
        c = RedshiftConfig(host="rs.example.com", user="admin", database="analytics")
        assert c.host == "rs.example.com"
        assert c.user == "admin"
        assert c.database == "analytics"
        assert c.port is None

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = RedshiftConfig(
            host="rs.example.com",
            user="admin",
            password=SecretStr("hunter2"),  # pragma: allowlist secret
            database="analytics",
        )
        assert "hunter2" not in repr(c)

    def test_aws_secret_access_key_is_secret_str(self) -> None:
        """aws_secret_access_key is SecretStr — repr does not expose value."""
        c = RedshiftConfig(
            aws_access_key_id="AKIAIOSFODNN7EXAMPLE",  # pragma: allowlist secret
            aws_secret_access_key=SecretStr(
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"  # pragma: allowlist secret
            ),
        )
        assert "wJalrXUtnFEMI" not in repr(c)


class TestTrinoConfig:
    """Unit tests for TrinoConfig — URI mode, SecretStr, schema alias, and env prefix."""

    def test_uri_mode_constructs(self) -> None:
        """TrinoConfig with uri= constructs successfully."""
        c = TrinoConfig(uri="trino://user@host:8080/catalog")
        assert c.uri == "trino://user@host:8080/catalog"

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = TrinoConfig(password=SecretStr("secret"))  # pragma: allowlist secret
        assert "secret" not in repr(c)

    def test_schema_alias_via_model_validate(self) -> None:
        """schema_ is set via model_validate({'schema': 'PUBLIC'}) to avoid keyword conflict."""
        c = TrinoConfig.model_validate({"schema": "PUBLIC"})
        assert c.schema_ == "PUBLIC"


class TestMSSQLConfig:
    """Unit tests for MSSQLConfig — URI mode, SecretStr, and env prefix."""

    def test_uri_mode_constructs(self) -> None:
        """MSSQLConfig with uri= constructs successfully."""
        c = MSSQLConfig(uri="mssql://user:pass@host/mydb")  # pragma: allowlist secret
        assert c.uri == "mssql://user:pass@host/mydb"  # pragma: allowlist secret

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = MSSQLConfig(
            host="sql.example.com",
            user="sa",
            password=SecretStr("hunter2"),  # pragma: allowlist secret
        )
        assert "hunter2" not in repr(c)


class TestClickHouseConfig:
    """Unit tests for ClickHouseConfig — connection validation and env prefix."""

    def test_no_args_raises(self) -> None:
        """ClickHouseConfig() with no connection spec raises ValidationError."""
        with pytest.raises(ValidationError):
            ClickHouseConfig()

    def test_uri_mode_constructs(self) -> None:
        """ClickHouseConfig with uri= constructs successfully."""
        c = ClickHouseConfig(
            uri=SecretStr("http://user:pass@localhost:8123/db")
        )  # pragma: allowlist secret
        assert c.uri is not None

    def test_decomposed_host_and_username(self) -> None:
        """ClickHouseConfig with host and username constructs — database is optional."""
        c = ClickHouseConfig(host="localhost", username="default")
        assert c.host == "localhost"
        assert c.username == "default"
        assert c.database is None
        assert c.port == 8123

    def test_host_only_raises(self) -> None:
        """ClickHouseConfig(host=...) without username raises ValidationError."""
        with pytest.raises(ValidationError):
            ClickHouseConfig(host="localhost")

    def test_username_only_raises(self) -> None:
        """ClickHouseConfig(username=...) without host raises ValidationError."""
        with pytest.raises(ValidationError):
            ClickHouseConfig(username="default")

    def test_port_defaults_to_8123(self) -> None:
        """HTTP interface port defaults to 8123, not 9000 (native protocol)."""
        c = ClickHouseConfig(host="h", username="u")
        assert c.port == 8123

    def test_custom_port(self) -> None:
        """ClickHouseConfig accepts a non-default port."""
        c = ClickHouseConfig(host="h", username="u", port=8443)
        assert c.port == 8443

    def test_password_is_secret_str(self) -> None:
        """Password field is SecretStr — repr does not expose value."""
        c = ClickHouseConfig(
            host="h",
            username="u",
            password=SecretStr("hunter2"),  # pragma: allowlist secret
        )
        assert "hunter2" not in repr(c)

    def test_uri_is_secret_str(self) -> None:
        """URI field is SecretStr — repr does not expose credentials."""
        c = ClickHouseConfig(uri=SecretStr("http://u:p@h:8123/db"))  # pragma: allowlist secret
        assert "p@h" not in repr(c)

    def test_field_name_is_username_not_user(self) -> None:
        """Config uses 'username' field, not 'user' — wrong key causes silent auth failure."""
        c = ClickHouseConfig(host="h", username="default")
        assert hasattr(c, "username")
        assert not hasattr(c, "user")

    def test_database_optional_in_decomposed_mode(self) -> None:
        """Database is optional in decomposed mode — unlike MySQL which requires it."""
        c = ClickHouseConfig(host="h", username="u", database="mydb")
        assert c.database == "mydb"


class TestQuackConfig:
    """Unit tests for QuackConfig — connection validation, kwargs shape, env prefix."""

    def test_uri_mode_constructs(self) -> None:
        """QuackConfig(uri=...) succeeds; host/port remain None."""
        c = QuackConfig(uri="quack://h:1234")
        assert c.uri == "quack://h:1234"
        assert c.host is None
        assert c.port is None

    def test_host_only_constructs(self) -> None:
        """QuackConfig(host=...) succeeds; port defaults to None; uri is None."""
        c = QuackConfig(host="h")
        assert c.host == "h"
        assert c.port is None
        assert c.uri is None

    def test_host_port_constructs(self) -> None:
        """QuackConfig(host=..., port=...) succeeds with both fields set."""
        c = QuackConfig(host="h", port=1234)
        assert c.host == "h"
        assert c.port == 1234

    def test_uri_and_host_raises(self) -> None:
        """Setting both uri and host raises ValidationError (mutual exclusion)."""
        with pytest.raises(ValidationError):
            QuackConfig(uri="quack://h", host="h")

    def test_neither_uri_nor_host_raises(self) -> None:
        """QuackConfig() with no connection spec raises ValidationError."""
        with pytest.raises(ValidationError):
            QuackConfig()

    def test_port_alone_raises(self) -> None:
        """Port alone (no host, no uri) raises ValidationError."""
        with pytest.raises(ValidationError):
            QuackConfig(port=1234)

    def test_uri_is_plain_str_not_secretstr(self) -> None:
        """Uri field is plain str (driver URI cannot embed credentials)."""
        c = QuackConfig(uri="quack://h")
        assert type(c.uri) is str
        assert not isinstance(c.uri, SecretStr)

    def test_token_is_secretstr(self) -> None:
        """Token is SecretStr — repr masking prevents leakage."""
        c = QuackConfig(host="h", token=SecretStr("tk"))  # pragma: allowlist secret
        assert isinstance(c.token, SecretStr)
        assert "tk" not in repr(c)

    def test_to_adbc_kwargs_uri_mode(self) -> None:
        """URI mode passes uri through verbatim, no token/tls keys."""
        c = QuackConfig(uri="quack://h:1234")
        assert c.to_adbc_kwargs() == {"uri": "quack://h:1234"}

    def test_to_adbc_kwargs_decomposed_no_port(self) -> None:
        """Decomposed mode without port: uri rebuilt as quack://host (no :None suffix)."""
        c = QuackConfig(host="h")
        assert c.to_adbc_kwargs() == {"uri": "quack://h"}

    def test_to_adbc_kwargs_decomposed_with_port(self) -> None:
        """Decomposed mode with port: uri rebuilt as quack://host:port."""
        c = QuackConfig(host="h", port=1234)
        assert c.to_adbc_kwargs() == {"uri": "quack://h:1234"}

    def test_to_adbc_kwargs_token_passthrough(self) -> None:
        """Token passes through adbc.quack.token kwarg (never embedded in URI)."""
        c = QuackConfig(host="h", token=SecretStr("tk"))  # pragma: allowlist secret
        k = c.to_adbc_kwargs()
        assert k["adbc.quack.token"] == "tk"  # pragma: allowlist secret
        # Token must NOT be embedded in the URI
        assert "tk" not in k["uri"]

    def test_to_adbc_kwargs_tls_true(self) -> None:
        """tls=True emits adbc.quack.tls = 'true'."""
        c = QuackConfig(host="h", tls=True)
        k = c.to_adbc_kwargs()
        assert k["adbc.quack.tls"] == "true"

    def test_to_adbc_kwargs_tls_false_omitted(self) -> None:
        """tls=False (default) omits adbc.quack.tls key entirely (driver default)."""
        c = QuackConfig(host="h", tls=False)
        k = c.to_adbc_kwargs()
        assert "adbc.quack.tls" not in k

    def test_to_adbc_kwargs_token_omitted_when_none(self) -> None:
        """token=None omits adbc.quack.token key entirely."""
        c = QuackConfig(host="h")
        k = c.to_adbc_kwargs()
        assert "adbc.quack.token" not in k


class TestDatabricksPythonConfig:
    """DatabricksPythonConfig: connector kwargs, auth modes, validation."""

    def test_missing_host_or_http_path_raises(self) -> None:
        """No host/http_path raises ValidationError."""
        with pytest.raises(ValidationError):
            DatabricksPythonConfig(token=SecretStr("t"))  # pragma: allowlist secret

    def test_missing_auth_raises(self) -> None:
        """host/http_path set but no auth method raises ValidationError."""
        with pytest.raises(ValidationError):
            DatabricksPythonConfig(host="h", http_path="/p")

    def test_pat_connect_kwargs(self) -> None:
        """PAT maps token -> access_token; use_kernel defaults True."""
        c = DatabricksPythonConfig(
            host="h",
            http_path="/p",
            token=SecretStr("dapi-secret"),  # pragma: allowlist secret
        )
        kw = c.to_connect_kwargs()
        assert kw["server_hostname"] == "h"
        assert kw["http_path"] == "/p"
        assert kw["access_token"] == "dapi-secret"  # pragma: allowlist secret
        assert kw["use_kernel"] is True

    def test_u2m_connect_kwargs(self) -> None:
        """OAuthU2M maps to connector auth_type='databricks-oauth'; no secret."""
        c = DatabricksPythonConfig(host="h", http_path="/p", auth_type="OAuthU2M")
        kw = c.to_connect_kwargs()
        assert kw["auth_type"] == "databricks-oauth"
        assert "access_token" not in kw
        assert "credentials_provider" not in kw

    def test_m2m_builds_credentials_provider(self) -> None:
        """OAuthM2M yields a callable credentials_provider, not invoked at build time."""
        c = DatabricksPythonConfig(
            host="h.example.net",
            http_path="/p",
            auth_type="OAuthM2M",
            client_id="cid",
            client_secret=SecretStr("csecret"),  # pragma: allowlist secret
        )
        kw = c.to_connect_kwargs()
        assert callable(kw["credentials_provider"])
        assert "access_token" not in kw

    def test_m2m_requires_client_id_and_secret(self) -> None:
        """OAuthM2M without client_id/secret raises ValidationError."""
        with pytest.raises(ValidationError):
            DatabricksPythonConfig(host="h", http_path="/p", auth_type="OAuthM2M", client_id="cid")

    def test_explicit_credentials_provider_passthrough(self) -> None:
        """An explicit credentials_provider satisfies auth and is passed verbatim."""
        provider = lambda: None  # noqa: E731
        c = DatabricksPythonConfig(host="h", http_path="/p", credentials_provider=provider)
        kw = c.to_connect_kwargs()
        assert kw["credentials_provider"] is provider

    def test_non_callable_credentials_provider_raises(self) -> None:
        """A non-callable credentials_provider is rejected at construction."""
        with pytest.raises(ValidationError):
            DatabricksPythonConfig(host="h", http_path="/p", credentials_provider="not-callable")

    def test_m2m_without_sdk_points_at_extra(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Invoking the M2M provider without databricks-sdk raises an error naming the extra."""
        # Force the SDK import to fail regardless of whether it is installed:
        # a None entry in sys.modules makes `import databricks.sdk.core` raise ImportError.
        monkeypatch.setitem(sys.modules, "databricks.sdk.core", None)  # type: ignore[arg-type]
        c = DatabricksPythonConfig(
            host="h.example.net",
            http_path="/p",
            auth_type="OAuthM2M",
            client_id="cid",
            client_secret=SecretStr("csecret"),  # pragma: allowlist secret
        )
        provider = c.to_connect_kwargs()["credentials_provider"]
        with pytest.raises(ImportError, match="databricks-python-m2m"):
            provider()

    def test_catalog_and_schema_forwarded(self) -> None:
        """Catalog and schema are forwarded as connector kwargs when set."""
        c = DatabricksPythonConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
            catalog="cat",
            schema="sch",
        )
        kw = c.to_connect_kwargs()
        assert kw["catalog"] == "cat"
        assert kw["schema"] == "sch"

    def test_token_is_secret_and_not_leaked(self) -> None:
        """Token stays a SecretStr; plaintext appears only via to_connect_kwargs."""
        c = DatabricksPythonConfig(
            host="h",
            http_path="/p",
            token=SecretStr("dapi-plain"),  # pragma: allowlist secret
        )
        assert isinstance(c.token, SecretStr)
        assert "dapi-plain" not in repr(c)
        assert c.to_connect_kwargs()["access_token"] == "dapi-plain"  # pragma: allowlist secret

    def test_env_prefix_isolated_from_databricks(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """DATABRICKS_PYTHON_* env vars populate this config independently."""
        monkeypatch.setenv("DATABRICKS_PYTHON_HOST", "envhost")
        monkeypatch.setenv("DATABRICKS_PYTHON_HTTP_PATH", "/env/path")
        monkeypatch.setenv("DATABRICKS_PYTHON_TOKEN", "env-token")  # pragma: allowlist secret
        c = DatabricksPythonConfig()  # type: ignore[call-arg]
        assert c.host == "envhost"
        assert c.http_path == "/env/path"

    def test_to_adbc_kwargs_not_supported(self) -> None:
        """to_adbc_kwargs is inapplicable for the native connector backend."""
        c = DatabricksPythonConfig(
            host="h",
            http_path="/p",
            token=SecretStr("t"),  # pragma: allowlist secret
        )
        with pytest.raises(NotImplementedError):
            c.to_adbc_kwargs()
