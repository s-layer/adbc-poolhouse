"""The library's warehouse config classes, found from the code rather than listed by hand."""

from __future__ import annotations

# Importing a submodule imports the package first, and the package imports every
# config module, which registers the subclasses.
from adbc_poolhouse._base_config import BaseWarehouseConfig


def _walk(cls: type[BaseWarehouseConfig]) -> list[type[BaseWarehouseConfig]]:
    found: list[type[BaseWarehouseConfig]] = []
    for sub in cls.__subclasses__():
        if sub.__module__.startswith("adbc_poolhouse."):
            found.append(sub)
        found.extend(_walk(sub))
    return found


CONFIG_CLASSES: tuple[type[BaseWarehouseConfig], ...] = tuple(
    sorted(set(_walk(BaseWarehouseConfig)), key=lambda c: c.__name__)
)
"""Every concrete config class the library ships."""

ENV_PREFIXES: tuple[str, ...] = tuple(
    sorted({str(cls.model_config.get("env_prefix", "")) for cls in CONFIG_CLASSES} - {""})
)
"""The env var prefix of every config class, e.g. ``"DUCKDB_"``."""
