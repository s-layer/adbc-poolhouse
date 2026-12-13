# SQLite guide

## Installation

Install the SQLite extra:

```bash
pip install adbc-poolhouse[sqlite]
```

Or with uv:

```bash
uv add "adbc-poolhouse[sqlite]"
```

## Connection

[`SQLiteConfig`][adbc_poolhouse.SQLiteConfig] supports file-backed and in-memory databases.

For a pool with more than one connection, use a file path. In-memory SQLite is limited to one connection.

### File-backed

```python
from adbc_poolhouse import SQLiteConfig, create_pool

config = SQLiteConfig(database="/tmp/warehouse.db")
pool = create_pool(config)
```

### In-memory

An in-memory pool holds exactly one connection: `pool_size` is `1` and `max_overflow` is `0`, and neither can be changed. All connections in the pool share the same in-memory database, so a second pooled connection (`pool_size > 1`, or `pool_size=0`, which means no limit) or an overflow connection would race connection state on that single database. Combining any other `pool_size` or `max_overflow` with `:memory:` raises [`ConfigurationError`][adbc_poolhouse.ConfigurationError]: wrapped as a Pydantic `ValidationError` when it is a config field, and raised directly when it is a keyword to `create_pool`, `managed_pool`, `create_async_pool` or `managed_async_pool`. With one connection, a second concurrent `pool.connect()` waits for the first to be returned, up to `timeout`.

```python
config = SQLiteConfig(database=":memory:")
pool = create_pool(config)
```

## Loading from environment variables

[`SQLiteConfig`][adbc_poolhouse.SQLiteConfig] reads all fields from environment variables with the `SQLITE_` prefix:

```bash
export SQLITE_DATABASE=/data/warehouse.db
export SQLITE_POOL_SIZE=3
```

```python
config = SQLiteConfig()  # reads from env
```

## See also

- [Configuration](configuration.md) — env_prefix, pool tuning
- [Pool lifecycle](pool-lifecycle.md) — close_pool, pytest fixtures
