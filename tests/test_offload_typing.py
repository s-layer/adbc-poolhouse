"""
Static-typing regression pinning the PKG-05 offload tightening (D-03).

Phase 26 replaced the loose `Callable[..., _T]` + `*args: object` signature on
`offload` / `cancellable_offload` with the PEP 646 `TypeVarTuple` / `Unpack`
variadic forwarder, so a wrong-typed positional argument at the dispatch boundary
can be a type error instead of being silently accepted.

The positive `assert_type(...)` calls below pin that a correctly-typed call
returns the callable's exact return type; ty checks them (`uv run ty check`).

The negative calls pass a `str` where the callable takes an `int`. basedpyright
rejected them, and this fixture carried a required ignore on each so a signature
regression would turn it red. ty 1.5 does not yet check positional arguments
forwarded through a `TypeVarTuple`, so it accepts these calls and an ignore on
them is reported unused: the negative half has no teeth under ty for now. When
ty learns PEP 646 forwarding, add `# ty: ignore[invalid-argument-type]` back to
the two `"not-an-int"` lines; `unused-ignore-comment` is an error project-wide,
so the fixture then fails again if the signature regresses.

The module is anyio-free at import time: the real `offload` /
`cancellable_offload` symbols are imported only under `TYPE_CHECKING`, so pytest
can collect this file in the no-anyio environment. The single runtime test is a
trivial sentinel; the real assertions are static.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_type

if TYPE_CHECKING:
    from adbc_poolhouse._async._cancel import cancellable_offload
    from adbc_poolhouse._async._offload import offload

    # A typed stand-in callable mirroring a real bound driver method: it takes an
    # `int` positionally and returns a `str`. The offload boundary must now check
    # the forwarded positional against this signature.
    def _takes_int(value: int) -> str:
        return str(value)

    def _adbc_cancel() -> None:  # the leading param of cancellable_offload
        return None

    async def _offload_typing_probe() -> None:
        """Static probe --- never executed; ty type-checks the body."""
        from anyio import CapacityLimiter

        limiter = CapacityLimiter(1)

        # --- offload: positive (correct positional type-checks, return preserved) ---
        good = await offload(_takes_int, 7, limiter=limiter)
        assert_type(good, str)

        # --- offload: NEGATIVE (the PKG-05 win) -------------------------------
        # A `str` given where `_takes_int` expects an `int`. basedpyright rejected
        # this; ty 1.5 does not check it yet (see the module docstring).
        bad = await offload(
            _takes_int,
            "not-an-int",
            limiter=limiter,
        )
        assert_type(bad, str)

        # --- cancellable_offload: same tightening, leading adbc_cancel intact ---
        good_c = await cancellable_offload(_adbc_cancel, _takes_int, 7, limiter=limiter)
        assert_type(good_c, str)

        bad_c = await cancellable_offload(
            _adbc_cancel,
            _takes_int,
            "not-an-int",
            limiter=limiter,
        )
        assert_type(bad_c, str)

    # Reference the probe so it is not reported unused; it is never executed
    # (the assertions it carries are checked statically by ty).
    _ = _offload_typing_probe


def test_offload_typing_fixture_is_static() -> None:
    """Sentinel: the real PKG-05 assertions are static (ty, 0 errors)."""
    assert True
