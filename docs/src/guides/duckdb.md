# DuckDB guide

## Installation

Install the DuckDB extra:

```bash
pip install adbc-poolhouse[duckdb]
```

Or with uv:

```bash
uv add "adbc-poolhouse[duckdb]"
```

The extra requires DuckDB 1.5.0 or later. Releases before 1.4.1 ship an ADBC driver that `DuckDBConfig` cannot load, and the 1.4.x driver cannot cancel a running query, so the async API's cancellation fails on it.

## Connection

[`DuckDBConfig`][adbc_poolhouse.DuckDBConfig] supports file-backed and in-memory databases.

Both default to a [`pool_size`][adbc_poolhouse.DuckDBConfig.pool_size] of 5 connections. The pool clones every connection from one source connection, so they all open the same database. With `:memory:` that means one in-memory database shared by the whole pool: a table one connection creates and commits is visible to the others, including connections the pool opens later to replace ones it [recycled](configuration.md#keeping-connections-healthy-with-recycle). The database lasts until you close the pool with [`close_pool`][adbc_poolhouse.close_pool], or until the [`managed_pool`][adbc_poolhouse.managed_pool] block exits.

### File-backed

```python
from adbc_poolhouse import DuckDBConfig, create_pool

config = DuckDBConfig(database="/tmp/warehouse.db")
pool = create_pool(config)
```

### In-memory

Set up tables and data once, on any connection, and commit. ADBC connections start with autocommit off, so other connections see nothing until you commit.

```python
from adbc_poolhouse import DuckDBConfig, create_pool

config = DuckDBConfig(database=":memory:")
pool = create_pool(config)

with pool.connect() as conn:
    cur = conn.cursor()
    cur.execute("CREATE TABLE events AS SELECT 1 AS id")
    cur.close()
    conn.commit()
```

Temporary tables and connection-level settings such as `SET search_path` still belong to one connection, as they do with a file-backed database.

### Read-only

```python
config = DuckDBConfig(database="/data/warehouse.db", read_only=True)
pool = create_pool(config)
```

## Loading from environment variables

[`DuckDBConfig`][adbc_poolhouse.DuckDBConfig] reads all fields from environment variables with the `DUCKDB_` prefix:

```bash
export DUCKDB_DATABASE=/data/warehouse.db
export DUCKDB_READ_ONLY=false
```

```python
config = DuckDBConfig()  # reads from env
```

## See also

- [Configuration](configuration.md) — env_prefix, pool tuning
- [Pool lifecycle](pool-lifecycle.md) — close_pool, pytest fixtures
