"""
Async DataFrame signature contract (DF-01/DF-02).

`AsyncCursor.fetch_df` / `fetch_polars` take only `self`, unlike `adbc_ingest`,
which forwards a payload. This runtime-introspection test pins that with
`inspect.signature`, so an implementation that adds a parameter fails here.
basedpyright-strict over `_cursor.py` checks that the `_SyncCursor` Protocol
carries both methods.
"""

from __future__ import annotations

import inspect

import pytest

from adbc_poolhouse._async._cursor import AsyncCursor

# The two new zero-arg methods under test.
_METHODS = ("fetch_df", "fetch_polars")


@pytest.mark.parametrize("method_name", _METHODS)
def test_method_takes_only_self(method_name: str) -> None:
    """
    `fetch_df` / `fetch_polars` take only `self` --- no extra parameters.

    Introspects the public signature and asserts the sole parameter is `self`
    (D-31-03: bare method reference, no `functools.partial`, no args --- unlike
    `adbc_ingest`). A GREEN implementation that adds a parameter fails here.
    """
    signature = inspect.signature(getattr(AsyncCursor, method_name))
    assert list(signature.parameters) == ["self"], (
        f"{method_name} must take only self, got {list(signature.parameters)}"
    )
