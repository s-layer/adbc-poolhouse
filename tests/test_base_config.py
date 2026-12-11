"""Unit tests for BaseWarehouseConfig and WarehouseConfig Protocol."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from adbc_poolhouse._base_config import BaseWarehouseConfig, WarehouseConfig
from tests._configs import CONFIG_CLASSES


class TestWarehouseConfigProtocol:
    """Verify WarehouseConfig Protocol declares expected methods."""

    def test_protocol_has_to_adbc_kwargs(self) -> None:
        """WarehouseConfig Protocol declares to_adbc_kwargs() method."""
        assert hasattr(WarehouseConfig, "to_adbc_kwargs")

    def test_protocol_has_driver_path(self) -> None:
        """WarehouseConfig Protocol declares _driver_path() method."""
        assert hasattr(WarehouseConfig, "_driver_path")

    def test_protocol_has_dbapi_module(self) -> None:
        """WarehouseConfig Protocol declares _dbapi_module() method."""
        assert hasattr(WarehouseConfig, "_dbapi_module")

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
