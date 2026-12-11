"""
Cooperative cancellation for the non-interruptible offload.

An offloaded ADBC call runs on a worker thread that anyio cannot interrupt: the
worker is blocked in the driver's C call and never reaches a cancellation
checkpoint. The one abort path is the driver's thread-safe `adbc_cancel`, and
the only way the event loop can fire it while otherwise parked on the offload is
a second task that receives the framework cancellation.

[`cancellable_offload`][adbc_poolhouse._async._cancel.cancellable_offload]
supplies that structure: a two-task anyio task group pairing a *watcher* (parks
on an `Event`, fires `adbc_cancel` if it is cancelled) with a *worker* (runs the
blocking call through the [`offload`][adbc_poolhouse._async._offload.offload]
chokepoint). The worker stays `abandon_on_cancel=False`, so it is always joined
rather than abandoned in an unknown state.

This module calls `offload`, never `to_thread.run_sync` directly, so the
`scan_async_package` source guard still audits the offload discipline in exactly
one place.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, TypeVar, TypeVarTuple, Unpack

import anyio
from anyio import get_cancelled_exc_class

from adbc_poolhouse._async._offload import offload

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from anyio import CapacityLimiter

_T = TypeVar("_T")
_Ts = TypeVarTuple("_Ts")


async def cancellable_offload(
    adbc_cancel: Callable[[], None],
    fn: Callable[[Unpack[_Ts]], _T],
    *args: Unpack[_Ts],  # noqa: UP044  Unpack[] spelling for 3.11 clarity
    limiter: CapacityLimiter,
    on_abort: Callable[[], Awaitable[None]] | None = None,
) -> _T:
    """
    Run a blocking call off the loop, abortable via the driver's `adbc_cancel`.

    Runs `fn(*args)` on a worker thread through the
    [`offload`][adbc_poolhouse._async._offload.offload] chokepoint. A watcher task
    parks on an `Event` until the worker finishes. If the surrounding scope is
    cancelled while the worker is inside the driver call, the watcher fires
    `adbc_cancel()` once, shielded, from the loop thread, waits for the worker to
    leave the driver call, then awaits `on_abort()`.

    Nothing is aborted or recovered when the cancellation arrives while the worker
    is still queued for a limiter token (it never touched the driver), or after the
    worker has already finished (there is nothing left to abort). In every
    cancelled case the call raises; it never returns a value.

    The worker's error after our own `adbc_cancel` (for example DuckDB's
    `ProgrammingError("...Interrupted!")`) is recognised by a flag set when the
    cancel fires, never by its type or message, and is swallowed in favour of the
    cancellation.

    Args:
        adbc_cancel: The driver's thread-safe cancel hook (e.g.
            `cursor.adbc_cancel`). Called at most once, and only when the scope is
            cancelled while the worker is inside the driver call.
        fn: The blocking callable to run off the event loop (typically a bound
            method of the sync cursor).
        *args: Positional arguments forwarded to `fn`.
        limiter: The pool's `anyio.CapacityLimiter`, forwarded to `offload`. A
            token is held only for the duration of this one call.
        on_abort: Optional async recovery, typically the owning connection's
            `invalidate`, run shielded after an abort once the worker has left
            the driver call.

    Returns:
        Whatever `fn(*args)` returns, on the success path only.

    Raises:
        BaseException: When cancelled, the framework cancellation
            (`anyio.get_cancelled_exc_class()`), or the enclosing scope's own
            cancellation if one is pending. If `on_abort` raised, that exception
            is raised bare instead. On the non-cancel path, the worker's error
            (e.g. an `AdbcError`) is raised bare, unwrapped from its
            single-member `ExceptionGroup` with its type and traceback intact.
    """
    done = anyio.Event()
    result: dict[str, _T] = {}
    worker_started = False
    aborted_by_us = False
    # Set when the cancellation arrived after the worker finished. It routes the
    # unwind down the same cancel branch as `aborted_by_us` --- a cancelled call
    # surfaces the cancellation, never the worker's error --- without having fired
    # `adbc_cancel` or the recovery.
    cancelled_late = False
    # A holder (the same idiom as `result`) so a failed poison-recovery survives the
    # `_watcher` closure without a captured Optional --- mutated, never rebound.
    abort_error: dict[str, BaseException] = {}

    def _mark_started() -> None:
        # `offload` calls this synchronously on the loop thread once it holds the
        # limiter token, just before dispatching the worker. The watcher reads the
        # flag on the same thread, so there is no cross-thread race. A call
        # cancelled while still queued for a token never gets here, so the flag
        # stays False and nothing is aborted.
        nonlocal worker_started
        worker_started = True

    async def _watcher() -> None:
        nonlocal aborted_by_us, abort_error, cancelled_late
        try:
            await done.wait()  # event-driven park, NOT a poll
        except get_cancelled_exc_class():
            # A set `done` means the worker is already out of the driver call, off its
            # pool token, with its result or error in hand: there is nothing to abort
            # and nothing poisoned to recover. The cancellation still propagates below.
            # This is reachable on both backends: `set()` only schedules the waiting
            # watcher, so a cancellation delivered before it resumes lands here with
            # the event already set.
            if worker_started and not done.is_set():
                with anyio.CancelScope(shield=True):
                    adbc_cancel()  # thread-safe; unblocks the worker, fires ONCE
                    # From here the worker's resulting error is our interrupt,
                    # recognised by this flag alone, never by its type or message.
                    # Set before `on_abort` so a failing recovery is still
                    # attributed to the cancel path.
                    aborted_by_us = True
                    if on_abort is not None:
                        # Let the aborted worker leave the driver call before
                        # recovering. `on_abort` closes the connection, and closing one
                        # whose worker thread is still unwinding out of the C call is
                        # concurrent access to one connection, which ADBC forbids:
                        # DuckDB deadlocks on it and wedges the worker for good. The
                        # worker sets `done` in its `finally`, so this wait ends exactly
                        # when it is out. It adds no new way to hang: with
                        # `abandon_on_cancel=False` the task group cannot exit without
                        # joining that worker anyway; this only moves the join ahead of
                        # the close. Kept outside the `try` so only an `on_abort`
                        # failure lands in `abort_error`.
                        await done.wait()
                        try:
                            await on_abort()  # recovery, shielded
                        except BaseException as exc:  # noqa: BLE001
                            # Capture it so the handler raises it bare on the cancel
                            # branch, rather than as a multi-member `ExceptionGroup`
                            # next to our own expected interrupt.
                            abort_error["exc"] = exc
            elif worker_started:
                # Too late to abort: the worker is already out. Nothing is fired
                # and nothing is recovered, but the call was still cancelled, so
                # flag it to unwind down the cancel branch below rather than the
                # ordinary worker-error path. Otherwise a worker that failed in this
                # same turn would surface its driver error --- or, under trio, a
                # two-member `ExceptionGroup` of that error next to the cancellation ---
                # where every other cancelled call raises the cancellation alone.
                cancelled_late = True
            raise  # never swallow the cancellation

    async def _worker() -> None:
        try:
            result["v"] = await offload(
                fn,
                *args,
                limiter=limiter,
                on_dispatch=_mark_started,
            )  # abandon_on_cancel=False
        finally:
            done.set()  # release the watcher on the success/error path

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(_watcher)
            tg.start_soon(_worker)
    except BaseExceptionGroup as eg:
        if aborted_by_us or cancelled_late:
            # Cancel path, entered on either flag. With `aborted_by_us`, our
            # `adbc_cancel` aborted the worker and it raised the driver's interrupt,
            # the expected side effect. With `cancelled_late` the worker was already
            # out and whatever it carried belongs to a call the caller has since
            # cancelled. Either way the caller sees the cancellation.
            if "exc" in abort_error:
                # The recovery failed. Raise that bare: it is the actionable error,
                # and the interrupt beside it is expected.
                raise abort_error["exc"] from None
            # Swallow the expected interrupt and raise the cancellation; never return
            # a value. Yield once so an enclosing cancelled scope (the caller's
            # fail_after / move_on_after / scope.cancel) surfaces its own cancellation
            # here, and if none is pending raise the framework cancellation outright,
            # so a cancelled call never looks like a successful `None` result.
            await anyio.sleep(0)
            raise get_cancelled_exc_class() from None
        # Non-cancel path: the task group wraps a lone worker error in a
        # single-member group. Unwrap it to keep its exact type and worker frame.
        if len(eg.exceptions) == 1:
            raise eg.exceptions[0] from None
        raise
    if cancelled_late:
        # The task group absorbed the cancellation instead of propagating it, so no
        # group reached the handler above. The call was still cancelled and must not
        # hand back the value the worker happened to finish with.
        await anyio.sleep(0)
        raise get_cancelled_exc_class() from None
    return result["v"]
