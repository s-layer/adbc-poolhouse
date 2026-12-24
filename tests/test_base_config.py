"""Unit tests for BaseWarehouseConfig and WarehouseConfig Protocol."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from adbc_poolhouse._base_config import BaseWarehouseConfig, WarehouseConfig
from tests._configs import CONFIG_CLASSES, ENV_PREFIXES, minimal_kwargs


class TestWarehouseConfigProtocol:
    """A class need not inherit BaseWarehouseConfig to be a WarehouseConfig."""

    def test_concrete_class_satisfies_protocol(self) -> None:
        """A concrete class with all required methods satisfies WarehouseConfig Protocol."""

        class ConcreteConfig:
            pool_size: int = 5
            max_overflow: int = 3
            timeout: int = 30
            recycle: int = 3600

            def _adbc_entrypoint(self) -> str | None:
                return None

            def _driver_path(self) -> str:
                return "test"

            def _dbapi_module(self) -> str | None:
                return None

            def to_adbc_kwargs(self) -> dict[str, str]:
                return {"key": "value"}

        assert isinstance(ConcreteConfig(), WarehouseConfig)


class TestBaseWarehouseConfig:
    """Verify BaseWarehouseConfig is ABC with correct abstract methods."""

    def test_cannot_instantiate_abstract(self) -> None:
        """BaseWarehouseConfig cannot be instantiated directly (ABC enforcement)."""
        with pytest.raises(TypeError, match="abstract method"):
            BaseWarehouseConfig()  # ty: ignore[abstract-class-instantiation] -- the test checks this raises

    def test_abstract_methods(self) -> None:
        """BaseWarehouseConfig declares to_adbc_kwargs as abstract."""
        assert BaseWarehouseConfig.__abstractmethods__ == frozenset({"to_adbc_kwargs"})


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("pool_size", -1),
        ("max_overflow", -2),
        ("timeout", -1),
        ("recycle", 0),
        ("recycle", -2),
    ],
)
def test_every_config_rejects_out_of_range_pool_tuning(
    config_cls: type[BaseWarehouseConfig], field: str, value: int
) -> None:
    """
    Pool tuning is bounded on every config, not only DuckDB and SQLite.

    ``pool_size=-1`` would otherwise reach ``QueuePool``, which reads it as "no limit",
    and a negative ``timeout`` would only fail once the pool ran out.
    """
    kwargs: dict[str, Any] = {field: value}
    with pytest.raises(ValidationError) as exc_info:
        config_cls(**kwargs)
    errors = [e for e in exc_info.value.errors() if e["loc"] == (field,)]
    assert errors, exc_info.value
    assert str(value) in errors[0]["msg"]


# SQLAlchemy's QueuePool gives each of these a meaning: no cap on idle connections,
# no overflow limit, fail at once when exhausted, never recycle.
_SQLALCHEMY_SPECIAL_VALUES = [
    ("pool_size", 0),
    ("max_overflow", -1),
    ("timeout", 0),
    ("recycle", -1),
]


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_every_config_constructs_from_minimal_kwargs(
    config_cls: type[BaseWarehouseConfig],
) -> None:
    """The fixture the tests below build on: a new config class needs an entry."""
    config_cls(**minimal_kwargs(config_cls))


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
@pytest.mark.parametrize(("field", "value"), _SQLALCHEMY_SPECIAL_VALUES)
def test_every_config_accepts_sqlalchemy_special_values(
    config_cls: type[BaseWarehouseConfig], field: str, value: int
) -> None:
    """Values with a meaning in ``QueuePool`` pass every field and model validator."""
    config = config_cls(**minimal_kwargs(config_cls, **{field: value}))
    assert getattr(config, field) == value


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_every_config_rejects_a_pool_with_no_connections(
    config_cls: type[BaseWarehouseConfig],
) -> None:
    """``pool_size=0`` with ``max_overflow=0`` could never open a connection."""
    with pytest.raises(ValidationError, match="allows no connections"):
        config_cls(**minimal_kwargs(config_cls, pool_size=0, max_overflow=0))
    assert config_cls(**minimal_kwargs(config_cls, pool_size=0, max_overflow=1)).pool_size == 0
    assert config_cls(**minimal_kwargs(config_cls, pool_size=1, max_overflow=0)).max_overflow == 0


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_pool_tuning_loads_from_own_env_prefix_only(
    config_cls: type[BaseWarehouseConfig], monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Each config reads pool tuning from its own env prefix, and no other.

    An out-of-range value (-1) is used so the read shows up as a validation error even
    on configs whose other required fields are unset.
    """
    own_prefix = str(config_cls.model_config.get("env_prefix"))
    for prefix in ENV_PREFIXES:
        if prefix != own_prefix:
            monkeypatch.setenv(f"{prefix}POOL_SIZE", "-1")

    def pool_size_errors() -> list[object]:
        try:
            config_cls()
        except ValidationError as exc:
            return [e for e in exc.errors() if e["loc"] == ("pool_size",)]
        return []

    assert pool_size_errors() == [], "another config's prefix leaked into this one"
    monkeypatch.setenv(f"{own_prefix}POOL_SIZE", "-1")
    assert pool_size_errors() != [], f"{own_prefix}POOL_SIZE was not read"
