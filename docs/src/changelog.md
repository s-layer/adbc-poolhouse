# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [1.9.1] - 2026-12-13

### Fixed

- An in-memory `SQLiteConfig` now defaults `max_overflow` to `0` and refuses any other value, as it already did for `pool_size` above 1. The pool factories now apply the same rule to their `pool_size` and `max_overflow` keywords, which used to override the config unchecked. Every connection in the pool shares the one in-memory database, and the default `max_overflow=3` let a busy pool open up to three more connections on it, racing its state. A file-backed `SQLiteConfig` still defaults to `pool_size=5` and `max_overflow=3`.

## [1.9.0] - 2026-12-11

### Changed

- The `duckdb` extra now requires `duckdb>=1.5.0`, up from `>=1.4.1`. DuckDB 1.4.x's ADBC driver does not implement statement cancel, so cancelling an async `execute` or fetch on it raised `NotSupportedError: AdbcStatementCancel not implemented` instead of interrupting the query.
- `create_pool`, `managed_pool`, `create_async_pool` and `managed_async_pool` now raise `TypeError` when given a config together with `driver_path`, `dbapi_module`, `db_kwargs` or `entrypoint`. Those arguments used to be ignored without a word.
- Pool tuning values are now checked against the ranges SQLAlchemy's `QueuePool` gives a meaning, on every config and on the `pool_size`, `max_overflow`, `timeout` and `recycle` keywords of `create_pool`, `managed_pool`, `create_async_pool` and `managed_async_pool`. `pool_size=0` (no limit on idle connections), `max_overflow=-1` (no overflow limit), `timeout=0` (raise at once when the pool is exhausted) and `recycle=-1` (never recycle) are accepted. A negative `pool_size` or `timeout`, a `max_overflow` below -1, a `recycle` of 0 or below -1, and `pool_size=0` with `max_overflow=0` (a pool that can never open a connection) raise `ConfigurationError`, wrapped in `ValidationError` when it comes from a config. Before, only `DuckDBConfig` and `SQLiteConfig` checked their fields, and more strictly: they refused the four special values above, which they now accept. The other configs and the keywords were not checked at all, so `SnowflakeConfig(pool_size=-1)` built a pool with no size limit and a negative `timeout` failed only once the pool ran out.
- `create_async_pool` and `managed_async_pool` refuse `max_overflow=-1` with `ConfigurationError`. An async pool sizes its worker-thread limiters to `pool_size + max_overflow`, so it needs a finite ceiling. `max_overflow=-1` used to cap the limiters at `pool_size - 1`, and `pool_size=0` with `max_overflow=0` made every `connect()` wait forever, ignoring `timeout`.
- In-memory `SQLiteConfig` refuses `pool_size=0` as well as `pool_size > 1`.

### Fixed

- `PostgreSQLConfig` and `RedshiftConfig` now build a connection URI when only `port` is set. They used to return no URI, so the driver connected on its default port. A `RedshiftConfig` whose `cluster_identifier` or `workgroup_name` names the endpoint still sends no URI for a port alone. The database name and `sslmode` are now percent-encoded, a password given without a user is kept rather than dropped, and an IPv6 address host is put in brackets. `DatabricksConfig` now percent-encodes `http_path`.
- Opening a connection no longer reports `ImportError: ADBC driver ... not found` when the driver loaded and then failed with `NOT_FOUND`, for example on a missing catalog or database, or when an error's message merely contained `NOT_FOUND`. Only the driver manager's own failure to load the driver becomes `ImportError`; the driver's errors pass through unchanged.

## [1.8.1] - 2026-11-20

### Changed

- adbc-poolhouse now requires `adbc-driver-manager>=1.13.0`, up from `>=1.8.0`. Under polars 2, older driver managers return a one-column struct `Series` from `fetch_polars()` instead of a `polars.DataFrame` ([apache/arrow-adbc#4915](https://github.com/apache/arrow-adbc/issues/4915)). 1.13.0 fixes that, so `fetch_polars()` returns a frame on every cursor: the async cursor, and now also the sync driver cursor that a `create_pool` pool hands out, which adbc-poolhouse never wrapped. The unnest added to `AsyncCursor.fetch_polars` in 1.6.4 is gone, since the driver now returns the frame itself. adbc-driver-manager 1.13.0 requires Python 3.11 or newer, the same as adbc-poolhouse.

## [1.8.0] - 2026-11-19

### Changed

- `pool.connect()` on a pool closed with `close_pool`, `close_async_pool` or by leaving `managed_pool` / `managed_async_pool` now raises the new `PoolClosedError` (a `PoolhouseError`), and so does a `connect()` that was already waiting for a free connection when the pool closed. On the ADBC backends it used to fail with the driver's `ProgrammingError: Database is not initialized`, and on a `DatabricksPythonConfig` pool it opened a new connection that nothing would close. Calling `close_pool` again is now a no-op, unless closing the source failed the first time, in which case it tries again.

- The `databricks-python` and `databricks-python-m2m` extras now install `databricks-sql-connector[kernel,pyarrow]`, up from `[pyarrow]`. `DatabricksPythonConfig` defaults to `use_kernel=True`, and the connector's kernel path, which Lakehouse//RT requires, needs the `databricks-sql-kernel` package that only the `kernel` extra brings. Without it, a pool on the default config could not open a connection until you installed the kernel yourself. The kernel requires `pyarrow>=23.0.1,<24`, so these extras, and `all`, which includes `databricks-python-m2m`, now hold PyArrow below 24. PyArrow 23 has no Python 3.15 wheels, and the kernel has no wheels for musl (Alpine) or glibc older than 2.28, so installs there build from source; the Databricks Python guide lists the details.

### Fixed

- A connection still checked out when its pool was closed is now closed when it is checked in. It used to go back into the closed pool and stay open, and `pool.checkedout()` then read -1. `checkedout()` now keeps counting such connections until they return.
- `DatabricksPythonConfig` pools now raise `adbc_driver_manager.dbapi` errors. The connector's own `databricks.sql.exc` errors used to pass through unchanged, so a handler written for the ADBC backends, `except adbc_driver_manager.dbapi.Error`, missed a failed connection or a rejected query on this one. Each is now re-raised as the ADBC class of the same DB-API category, with the connector's error as `__cause__`.

## [1.7.0] - 2026-10-19

### Changed

- The `duckdb` extra now requires `duckdb>=1.4.1`, up from `>=0.9.1`. `DuckDBConfig` never worked below 1.4.1: older releases have no `adbc_driver_duckdb.driver_path()`, so creating a pool failed with `KeyError: 'driver_path'`, and in 1.4.0 that function points at a library without the ADBC entrypoint.
- `DuckDBConfig(database=":memory:")` now accepts `pool_size > 1` and defaults to 5 connections, like a file-backed database. The 1-connection cap rested on the belief that each pooled connection got its own empty in-memory database. That was never true: every connection is cloned from one source connection and shares its database, on every DuckDB release from 0.9.1 to 1.5.6, including connections the pool opens to replace recycled ones. If you relied on an in-memory pool holding a single connection, for example to keep a temporary table or a `SET` visible on every checkout, pass `pool_size=1, max_overflow=0`.

## [1.6.4] - 2026-10-16

### Fixed

- The async pool no longer stalls when more tasks use it at once than it has connections. `AsyncPool.connect()` ran its blocking checkout under the same limiter that `execute`, the `fetch*` methods and `close` use. Once the pool was full, the tasks waiting for a connection took every limiter token while they waited, so the tasks holding connections could not run the calls that would give one back. Nothing moved until the pool's `timeout` expired: with a 2 + 3 pool and 10 concurrent queries, 5 finished after the full timeout and 5 raised `sqlalchemy.exc.TimeoutError`. Checkout now has its own limiter of the same size, so extra tasks simply queue for a connection. The sync pool was never affected.
- `AsyncCursor.fetch_polars` returns a `polars.DataFrame` again under polars 2.0. polars 2 changed `polars.from_arrow` to return a one-column struct `Series` when it is given an Arrow stream, which is what the ADBC driver manager passes it, so the method was handing back a `Series` whose single struct column held every result column. adbc-poolhouse now unnests it into the frame you expect, with the same column names, dtypes and rows. polars 1 is unaffected.

## [1.6.3] - 2026-10-14

### Changed

- The project moved to the s-layer GitHub organisation. The package's Homepage, Documentation, Source and Changelog links now point at github.com/s-layer/adbc-poolhouse and s-layer.github.io/adbc-poolhouse. No code changes.

## [1.6.2] - 2026-08-03

### Fixed

- Cancelling an in-flight async query no longer risks hanging the cancelling task forever. The cancellation path fired the driver's `adbc_cancel` and then immediately invalidated the connection, which closes it — without waiting for the aborted worker thread to come back out of the driver call. Closing a connection while a thread is still inside a call on it is the concurrent access ADBC forbids, and DuckDB deadlocked on it, wedging that worker permanently. Because the offload is deliberately non-abandoning, the awaiting task could then never complete: an enclosing `move_on_after` could not rescue it, so a client disconnect during a query hung that request task and leaked a thread plus a connection. The poison-recovery now waits for the aborted worker to return before it drops the connection.

  Affects `AsyncCursor.execute`, `executemany`, the `fetch_*` methods, `adbc_ingest`, `adbc_execute_partitions`, `adbc_read_partition`, and streaming pulls on `AsyncRecordBatchReader` — every path that invalidates on abort. The non-poisoning paths (`adbc_prepare`, `adbc_execute_schema`, metadata readers) never invalidated and were never affected. No API change.

- A cancellation that arrived just after its query finished no longer evicts a healthy connection. The watcher could not distinguish "the worker is still in the driver" from "the worker just finished", so it fired `adbc_cancel` at a completed statement and ran the poison-recovery on a connection nothing had poisoned, dropping it from the pool. It now checks whether the worker is already out and leaves a finished call alone. The cancellation still propagates as before, so the only visible change is that the pool keeps a connection it used to discard.

### Documentation

The guides were audited against a live database, and the corrections below are behavioural rather than editorial. If you followed any of these, your code was affected.

- `pre_ping` was documented as an inert no-op on the standalone `QueuePool`. It is not inert: `pre_ping=True` raises `NotImplementedError` on the first re-checkout of a pooled connection. The first checkout succeeds, so this passes a smoke test and fails on the second request. Leave it at its `False` default and use `recycle`.
- Nothing said that pooled ADBC connections are not in autocommit mode. A write you never commit is rolled back when the connection checks in, silently and with the driver's row count already reported back to you. The async bulk-ingest example claimed "6 total" rows and then lost them. A new [Committing writes](guides/pool-lifecycle.md#committing-writes) section covers what to call and when.
- The SQLAlchemy ORM pattern has been removed rather than fixed. `creator=pool.connect` cannot work with any dialect, because a dialect is written against one specific DBAPI and calls that driver's own extras on every connection. It is replaced by a working FastAPI lifespan example and an explanation of the limitation.
- `adbc_execute_schema` was said to raise `NotSupportedError` on DuckDB. DuckDB implements it and returns a schema.
- Several config fields were named wrongly: `SnowflakeConfig` has `oauth_token` and `auth_type` (not `token` / `authenticator`), `BigQueryConfig` has `auth_credentials` (not `auth_credentials_path`), and the Snowflake schema keyword is `schema`, which its own alias requires — `schema_=` is rejected. `MySQLConfig.database` was documented as optional and is required.
- The raw `driver_path` example raised `ImportError`. A driver installed from PyPI ships no ADBC manifest, so a short name does not resolve to it; pass the package's own path helper, such as `adbc_driver_duckdb.driver_path()`.
- Config validation errors surface as Pydantic's `ValidationError`, not as `ConfigurationError` or `PoolhouseError`, because the validators run inside Pydantic. `except PoolhouseError` never fired there. Corrected across the ClickHouse, MySQL, Databricks and Databricks Python guides.

New coverage: async pool saturation and limiter sizing, choosing a `recycle` value against a warehouse idle timeout, FastAPI lifespan examples for both pools, a warning against calling the sync pool from an `async def` handler, and a note that non-ADBC connectors are not a supported extension point.

## [1.6.1] - 2026-07-08

### Added

- `pre_ping` is now a field on `BaseWarehouseConfig` (default `False`), so it can be set on any config or loaded from the `{PREFIX}_PRE_PING` environment variable — previously it was only a `create_pool` keyword. This completes the set of config-tunable pool fields.

### Fixed

- `create_pool`, `managed_pool`, and their async counterparts now honor a config's pool-tuning fields (`pool_size`, `max_overflow`, `timeout`, `recycle`, `pre_ping`). Previously these were read off the config but never forwarded, so `create_pool(SnowflakeConfig(pool_size=10))` and the documented `SNOWFLAKE_POOL_SIZE` environment override both silently produced a default-sized pool. Precedence is now: an explicit `create_pool` keyword overrides the config field, which overrides the built-in default used by the raw driver paths.
- Closed a related data-loss hazard: `create_pool(DuckDBConfig())` (in-memory) previously built a 5-connection pool, giving each connection an isolated empty database. It now honors the config's `pool_size=1`.

### Changed

- `DuckDBConfig` and `SQLiteConfig` now default `pool_size` conditionally: `1` for an in-memory database (the only safe value for their per-connection isolation / shared-state semantics) and `5` for a file-backed database, matching the other backends. An explicitly set `pool_size` (keyword or environment) is respected as before. File-backed pools are unaffected in size; in-memory pools now correctly stay at 1 end to end.

## [1.6.0] - 2026-07-08

### Features

- Add `DatabricksPythonConfig`, a Databricks backend built on the `databricks-sql-connector` package rather than the ADBC driver. It connects over the connector's Statement Execution ("kernel") path instead of Thrift, which is what **Lakehouse//RT** requires — RT rejects the Thrift protocol that the ADBC and ODBC drivers use. Reach for it only when you need that non-Thrift path; `DatabricksConfig` (the ADBC driver) stays the default for ordinary SQL warehouses.
- Install it with the new `databricks-python` extra (`pip install "adbc-poolhouse[databricks-python]"`), which pulls in `databricks-sql-connector[pyarrow]`. OAuth machine-to-machine auth also needs `databricks-sdk`; install the `databricks-python-m2m` extra for that, which layers the SDK on top of the base extra.
- Supports the same auth methods as `DatabricksConfig`: personal access token, OAuth U2M (browser), OAuth M2M (service principal), or a bring-your-own `credentials_provider` callable. Fields load from `DATABRICKS_PYTHON_*` environment variables, a separate namespace from the `DATABRICKS_*` prefix `DatabricksConfig` uses. Selecting OAuth M2M without `databricks-sdk` installed fails when the pool opens its first connection, with an error that points you at the `databricks-python-m2m` extra.
- Pooled connections present the ADBC DBAPI cursor surface, so downstream query code is unchanged, and the backend works with both the sync pool and the async surface. The ADBC-only methods the connector has no equivalent for (`adbc_ingest`, `adbc_prepare`, `adbc_execute_partitions`, the `adbc_get_*` metadata methods, and raw `fetch_arrow`) raise `NotSupportedError`.

The existing ADBC backends and public API are unchanged; this release only adds the new backend, so upgrading from 1.5.x needs no code changes.

## [1.5.1] - 2026-07-07

### Features

- Add `adbc_execute_partitions()` and `adbc_read_partition()` to `AsyncCursor`, closing the last gap in async/sync parity for the ADBC methods the sync raw-cursor path exposes. Both are thread-offloaded wrappers over the sync cursor:
  - `adbc_execute_partitions(operation, parameters=None)` executes a query and returns `(partitions, schema)` — a list of opaque partition descriptors plus the result-set schema (or `None`).
  - `adbc_read_partition(partition)` reads one descriptor into the cursor's result set; drain it afterwards with the existing async `fetch_*` methods.
- Both are cancellable and, like `execute`, invalidate the connection on abort (partitioned execution runs the query, so it is poisoning — unlike the non-poisoning `adbc_prepare` / `adbc_execute_schema`). Partitioned execution is a distributed/Flight-SQL extension; backends that do not implement it (DuckDB, etc.) surface the driver's native `NotSupportedError` unchanged through the offload chokepoint.

The async API stays behind the `[async]` extra and is still experimental. The sync path is unchanged.

## [1.5.0] - 2026-07-05

### Features

- Complete the async cursor surface. The four cursor methods deferred in 1.4.0 are now available on `AsyncCursor`, each a thread-offloaded wrapper over the underlying sync ADBC cursor:
  - `fetch_record_batch()` returns an `AsyncRecordBatchReader` for lazy Arrow streaming (`async for batch in reader:`), with each batch pull offloaded individually. The reader's lifetime is bound to its checked-out connection; reading after checkin surfaces the driver's native closed-stream error.
  - `adbc_ingest(table_name, data, mode=...)` bulk-writes Arrow data and returns the affected row count. `mode` is a typed `Literal`; note that `mode="replace"` **drops** the existing table.
  - `fetch_df()` and `fetch_polars()` return a `pandas.DataFrame` / `polars.DataFrame`. pandas and polars stay user-supplied — a missing dependency raises the native `ModuleNotFoundError` unchanged.
- Add the six `adbc_get_*` connection metadata methods (`adbc_get_info`, `adbc_get_objects`, `adbc_get_table_schema`, `adbc_get_table_types`, `adbc_get_statistics`, `adbc_get_statistic_names`) on `AsyncConnection` as offload wrappers; the streaming ones surface their native `RecordBatchReader`.
- Add `adbc_prepare()` and `adbc_execute_schema()` on `AsyncCursor`; `adbc_execute_schema()` returns the result Arrow schema without executing the query.
- Cancelling or timing out any of these calls fires `adbc_cancel` once and, for the stateful `adbc_ingest`, invalidates the connection so the pool is never left poisoned. Reads and schema resolutions are cancellable but non-poisoning.

This completes async/sync parity for the ADBC methods the sync raw-cursor path exposes (partitioned result sets remain deferred). The async API stays behind the `[async]` extra and is still experimental. The sync path is unchanged.

## [1.4.0] - 2026-07-01

### Features

- Add an optional `[async]` extra providing an anyio-based async surface (asyncio + trio). The async API is **experimental**: its surface may change between minor releases, and several features are not yet available.
- Add the async entry points `create_async_pool`, `managed_async_pool`, and `close_async_pool`, mirroring the sync `create_pool` / `managed_pool` / `close_pool` signatures.
- Add `AsyncPool`, `AsyncConnection`, and `AsyncCursor` wrappers exposing the awaited DBAPI surface, including `fetch_arrow_table`. Each blocking ADBC call runs on a worker thread.
- Size each async pool with a per-pool `CapacityLimiter` of `pool_size + max_overflow`, capping concurrent offloaded calls.
- Shield connection checkin so a cancelled task returns its connection cleanly, and route query cancellation through `adbc_cancel`.

The sync path is unchanged and gains no async dependency: installing without the `[async]` extra pulls in no anyio or trio.

## [1.3.1] - 2026-06-24

### Bug Fixes

- Propagate `catalog` and `schema` to the Databricks connection (DBX-02). `DatabricksConfig.to_adbc_kwargs()` now appends URL-encoded `?catalog=...&schema=...` to the DSN in decomposed mode, so unqualified table and view names resolve against the configured default namespace instead of failing with `TABLE_OR_VIEW_NOT_FOUND`. URI mode is unchanged. Matches how `SnowflakeConfig` and `TrinoConfig` already wire their namespace through.

## [1.3.0] - 2026-05-21

### Refactoring

- Route PyPI drivers through their own DBAPI module so pytest-adbc-replay monkeypatches intercept at the correct location

## [1.1.0] - 2026-03-07

### Bug Fixes

- Correct SQLite ADBC entrypoint to AdbcDriverSqliteInit
- Add --pre flag to ClickHouse dbc install; backfill SUMMARY requirements-completed
- Mark SQLT-01–05 and DBC-02 complete in REQUIREMENTS.md; fix traceability table
- Fix cassette test connect kwargs for recording
- Revise plan 04 per checker feedback
- Add autouse fixture clearing warehouse env vars before each test
- Use per-warehouse dotenv files in integration tests
- Resolve all v1.0 tech debt items
- Add version headers and filter noise from changelog

### Features

- Add model_validator to DatabricksConfig (DBX-01)
- Implement decomposed-field URI in translate_databricks() (DBX-02)
- Add SQLiteConfig and translate_sqlite()
- Register SQLiteConfig in _PYPI_PACKAGES and translate_config
- Export SQLiteConfig and add sqlite optional extra
- Add install-dbc and install-foundry-drivers just recipes
- Create MySQLConfig Pydantic BaseSettings class
- Create translate_mysql() pure function
- Wire MySQLConfig into driver registry, translator dispatch, and public API
- Add individual field support to PostgreSQLConfig
- Add individual field support + full backend test coverage
- Implement ClickHouseConfig Pydantic BaseSettings model
- Implement translate_clickhouse() pure translator function
- Register ClickHouseConfig in _FOUNDRY_DRIVERS
- Wire ClickHouseConfig into translators and public API
- Add ClickHouse warehouse guide and update doc surfaces
- Add MySQL and ClickHouse to homepage table and config class list
- Migrate Snowflake/Databricks tests to pytest-adbc-replay cassettes
- Record Snowflake cassettes and unify dotenv loading

### Miscellaneous

- Bump adbc-driver-manager floor to >=1.8.0
- Add duckdb extra to dev dependency group
- Pass --group docs to uv run in Justfile build/serve recipes
- Remove synthetic cassette files
- Bump version to 1.1.0

### Testing

- Add SQLite config, translator, and pool-factory tests
- Add MySQLConfig, translate_mysql(), and pool-factory wiring tests
- Add TestPostgreSQLConfig for individual field support
- Add TestClickHouseConfig, TestClickHouseTranslator, and dispatch test
- Add test_clickhouse_returns_short_name and TestClickHousePoolFactory

## [1.0.1] - 2026-02-28

### Features

- Rewrite README.md as a consumer-facing landing page

### Miscellaneous

- Add [project.urls] to pyproject.toml
- Bump version to 1.0.1 and update docs/README

## [1.0.0] - 2026-02-28

### Bug Fixes

- Set basedpyright pythonVersion to 3.11
- Add Foundry NOT_FOUND catch-and-reraise to _driver_api.py (DRIV-03)
- Revise plans based on checker feedback
- Revise plans based on checker feedback
- Add duckdb extra to CI sync and pin mkdocs-material<9.7.0
- Call main() unconditionally in gen_ref_pages.py
- Add --extra duckdb to pr workflow sync step
- Fix git-cliff install and config path in release workflow
- Use orhun/git-cliff-action instead of manual binary install
- Remove deploy-docs from release workflow

### Features

- Declare runtime deps, optional extras, and dev deps
- Commit lock file covering all optional warehouse driver deps
- Add BaseWarehouseConfig abstract base and WarehouseConfig Protocol
- Add DuckDBConfig with in-memory pool_size validator
- Implement MSSQLConfig for SQL Server/Azure SQL/Fabric/Synapse
- Implement TeradataConfig with LOW-confidence source-attributed fields
- Add DatabricksConfig and RedshiftConfig
- Add TrinoConfig
- Add BigQueryConfig and PostgreSQLConfig
- Add FlightSQLConfig with gRPC, auth, TLS, and timeout fields
- Wire all config models into public API via __init__.py
- Add DuckDB and PostgreSQL translator functions
- Add BigQuery and FlightSQL translator functions
- Implement Foundry backend translators (Databricks, Redshift, Trino, MSSQL, Teradata)
- Add translate_config() dispatch coordinator (_translators.py)
- Add driver detection, ADBC facade, and type scaffold
- All driver detection tests pass
- Create exception hierarchy (_exceptions.py)
- Add _adbc_entrypoint to WarehouseConfig Protocol and BaseWarehouseConfig
- Update DuckDBConfig with ConfigurationError, _adbc_entrypoint, and bounds validators
- Add Snowflake snapshot test infrastructure
- Add Snowflake integration tests and CONTRIBUTING.md
- Create adbc-poolhouse-docs-author skill (TOOL-01)
- Create CLAUDE.md documentation quality gate (TOOL-02)
- Extend release.yml with TestPyPI, smoke test, and docs deploy jobs
- Complete config class docstrings with attribute docstrings
- Restructure mkdocs.yml nav and fix reference generation
- Add Databricks and Redshift warehouse guide pages
- Add Trino, MSSQL, and Teradata warehouse guide pages
- Export close_pool and managed_pool from __init__.py
- Add Warehouse Guides sub-section to mkdocs.yml nav

### Miscellaneous

- Initial project structure from cookiecutter
- Add detect-secrets hook and generate baseline
- Resolve 8 audit items from v1.0 milestone
- Add docs/src/reference/ to gitignore
- Add justfile with build and serve recipes
- Bump the github-actions group with 5 updates
- Add --dirtyreload to justfile serve recipe
- Use --livereload flag in justfile serve recipe
- Add mkdocs watch paths for src and docs
- Bump version to 1.0.0

### Testing

- Add config model unit tests for all 11 warehouse configs (TEST-04)
- Add failing translator unit tests
- Add failing tests for create_pool factory (RED)
- Complete UAT - 6 passed, 0 issues
- Complete UAT - 5 passed, 1 issue
- Diagnose UAT gap - addopts behavior, update marker docs

### Ci

- Gate release on quality checks passing

### Remove

- Drop TeradataConfig — no ADBC driver exists
