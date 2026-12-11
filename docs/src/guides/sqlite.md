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

`pool_size` defaults to `1` for in-memory databases and cannot be changed. All connections in the pool share the same in-memory database, so `pool_size > 1` would race connection state on that single database, and so would `pool_size=0`, which means no limit. Combining any `pool_size` other than `1` with `:memory:` raises [`ConfigurationError`][adbc_poolhouse.ConfigurationError] (wrapped as a Pydantic `ValidationError`).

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
