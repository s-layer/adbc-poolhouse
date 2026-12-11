"""Unit tests for BaseWarehouseConfig and WarehouseConfig Protocol."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from adbc_poolhouse._base_config import BaseWarehouseConfig, WarehouseConfig
from tests._configs import CONFIG_CLASSES, ENV_PREFIXES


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
            BaseWarehouseConfig()  # type: ignore[abstract]

    def test_abstract_methods(self) -> None:
        """BaseWarehouseConfig declares to_adbc_kwargs as abstract."""
        assert BaseWarehouseConfig.__abstractmethods__ == frozenset({"to_adbc_kwargs"})


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
@pytest.mark.parametrize(
    ("field", "value"),
    [("pool_size", 0), ("pool_size", -1), ("max_overflow", -1), ("timeout", 0), ("recycle", 0)],
)
def test_every_config_rejects_out_of_range_pool_tuning(
    config_cls: type[BaseWarehouseConfig], field: str, value: int
) -> None:
    """
    Pool tuning is bounded on every config, not only DuckDB and SQLite.

    ``pool_size=0`` would otherwise reach ``QueuePool``, which reads it as "no limit".
    """
    kwargs: dict[str, Any] = {field: value}
    with pytest.raises(ValidationError) as exc_info:
        config_cls(**kwargs)
    errors = [e for e in exc_info.value.errors() if e["loc"] == (field,)]
    assert errors, exc_info.value
    assert str(value) in errors[0]["msg"]


@pytest.mark.parametrize("config_cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_pool_tuning_loads_from_own_env_prefix_only(
    config_cls: type[BaseWarehouseConfig], monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Each config reads pool tuning from its own env prefix, and no other.

    An out-of-range value is used so the read shows up as a validation error even on
    configs whose other required fields are unset.
    """
    own_prefix = str(config_cls.model_config.get("env_prefix"))
    for prefix in ENV_PREFIXES:
        if prefix != own_prefix:
            monkeypatch.setenv(f"{prefix}POOL_SIZE", "0")

    def pool_size_errors() -> list[object]:
        try:
            config_cls()  # pyright: ignore[reportCallIssue]
        except ValidationError as exc:
            return [e for e in exc.errors() if e["loc"] == ("pool_size",)]
        return []

    assert pool_size_errors() == [], "another config's prefix leaked into this one"
    monkeypatch.setenv(f"{own_prefix}POOL_SIZE", "0")
    assert pool_size_errors() != [], f"{own_prefix}POOL_SIZE was not read"
