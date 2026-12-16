# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Command-line interface ``ate-env-fleet`` (FL-75 to FL-77)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Sequence
from datetime import datetime, timezone
from typing import Any, TypeVar

import grpc

from .client import DEFAULT_ATESPACE, Client
from .config import (
    _DNS1123_LABEL,
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    ValidationError,
    validate_label_value,
)
from .errors import (
    EnvError,
    FailedPreconditionError,
    PermissionDeniedError,
    PreflightError,
    RpcError,
)
from .reap import (
    _list_all_pages,
    _require_labels_feature,
    _validate_finite_float,
    _validate_min_age,
    reap_by_label_async,
    reap_orphans_async,
    verify_by_label_async,
)
from .types import ReapReport, TeardownReport

__all__ = ["main"]

_T = TypeVar("_T")
_R = TypeVar("_R")


_SIGNAL_FORCE_AFTER_S = 1.0
_SIGNAL_CLEANUP_TIMEOUT_S = 5.0


class _TerminatedBySignal(Exception):
    """Raised after SIGTERM cancels the CLI coroutine so main exits with 143."""


class _ForceExitSignal(KeyboardInterrupt):
    """Raised when a follow-up signal arrives after the signal coalesce window."""


def _run_async(
    coro: Coroutine[Any, Any, _T],
    *,
    _signal_force_after_s: float = _SIGNAL_FORCE_AFTER_S,
    _cleanup_timeout_s: float = _SIGNAL_CLEANUP_TIMEOUT_S,
) -> _T:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        coro.close()
        raise RuntimeError("_run_async() cannot be called from a running event loop")

    sigint_num = getattr(signal, "SIGINT", None)
    sigterm_num = getattr(signal, "SIGTERM", None)
    sigterm_received = False
    sigint_received = False
    aborted_by_signal = False
    cancel_requested = False
    first_signal_at: float | None = None
    allow_force_raise = False
    force_exit_requested = False
    forced_abort = False
    coro_ref: Coroutine[Any, Any, _T] | None = coro
    active_loop: asyncio.AbstractEventLoop | None = None
    active_task: asyncio.Task[_T] | None = None
    created_task: asyncio.Task[_T] | None = None
    abort_future: asyncio.Future[None] | None = None
    cleanup_timer: asyncio.TimerHandle | None = None
    abort_timer: asyncio.TimerHandle | None = None
    teardown_abort_future: asyncio.Future[None] | None = None
    teardown_timer: asyncio.TimerHandle | None = None

    def _remaining_cleanup_budget() -> float | None:
        if first_signal_at is None:
            return None
        return max(0.0, (first_signal_at + _cleanup_timeout_s) - time.monotonic())

    def _trigger_force_abort() -> None:
        nonlocal forced_abort
        if active_task is not None and not active_task.done():
            forced_abort = True
            if abort_future is not None and not abort_future.done():
                abort_future.set_result(None)
        if teardown_abort_future is not None and not teardown_abort_future.done():
            teardown_abort_future.set_result(None)

    def _on_cleanup_timeout() -> None:
        nonlocal abort_timer
        if active_task is None or active_task.done():
            return
        active_task.cancel()
        loop = active_loop
        if loop is not None and not loop.is_closed():
            grace_s = min(0.05, max(0.01, _cleanup_timeout_s / 4.0))
            abort_timer = loop.call_later(grace_s, _trigger_force_abort)
        else:
            _trigger_force_abort()

    def _on_signal_on_loop() -> None:
        nonlocal cancel_requested, cleanup_timer, teardown_timer
        loop = active_loop
        if not cancel_requested and active_task is not None:
            cancel_requested = True
            active_task.cancel()
            if loop is not None and not loop.is_closed():
                delay = _remaining_cleanup_budget()
                cleanup_timer = loop.call_later(
                    _cleanup_timeout_s if delay is None else delay,
                    _on_cleanup_timeout,
                )
        if (
            teardown_abort_future is not None
            and not teardown_abort_future.done()
            and teardown_timer is None
            and loop is not None
            and not loop.is_closed()
        ):
            delay = _remaining_cleanup_budget()
            teardown_timer = loop.call_later(
                _cleanup_timeout_s if delay is None else delay,
                _trigger_force_abort,
            )

    def _on_signal(signum: int, _frame: Any) -> None:
        nonlocal sigterm_received, sigint_received, first_signal_at
        nonlocal allow_force_raise, force_exit_requested
        if signum == sigterm_num:
            sigterm_received = True
        elif signum == sigint_num:
            sigint_received = True
        now = time.monotonic()
        if first_signal_at is None:
            first_signal_at = now
        elif allow_force_raise and (now - first_signal_at) >= _signal_force_after_s:
            allow_force_raise = False
            force_exit_requested = True
            loop = active_loop
            if loop is not None and not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(_trigger_force_abort)
                except RuntimeError:
                    pass
            raise _ForceExitSignal
        loop = active_loop
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(_on_signal_on_loop)
            except RuntimeError:
                pass

    def _run_interruptible(fn: Callable[[], _R]) -> tuple[bool, _R | None]:
        nonlocal allow_force_raise, forced_abort, aborted_by_signal
        try:
            try:
                allow_force_raise = True
                return True, fn()
            finally:
                allow_force_raise = False
        except _ForceExitSignal:
            allow_force_raise = False
            forced_abort = True
            aborted_by_signal = True
            return False, None

    def _wait_tasks_bounded(
        loop: asyncio.AbstractEventLoop,
        tasks: list[asyncio.Task[Any]],
    ) -> bool:
        if not tasks:
            return True
        if force_exit_requested:
            return False
        budget = _remaining_cleanup_budget()
        if budget is not None and budget <= 0.0:
            return False

        async def _waiter() -> bool:
            nonlocal teardown_abort_future, teardown_timer
            teardown_abort_future = loop.create_future()
            try:
                if first_signal_at is not None:
                    delay = _remaining_cleanup_budget()
                    teardown_timer = loop.call_later(
                        0.0 if delay is None else delay,
                        _trigger_force_abort,
                    )
                while True:
                    pending = [t for t in tasks if not t.done()]
                    if not pending:
                        return True
                    if teardown_abort_future.done() or force_exit_requested:
                        return False
                    await asyncio.wait(
                        [*pending, teardown_abort_future],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
            finally:
                if teardown_timer is not None:
                    teardown_timer.cancel()
                    teardown_timer = None
                teardown_abort_future = None

        waiter_coro = _waiter()
        try:
            waiter_task = loop.create_task(waiter_coro)
        except BaseException:
            waiter_coro.close()
            raise
        return loop.run_until_complete(waiter_task)

    def _await_bounded(
        loop: asyncio.AbstractEventLoop,
        coro_factory: Callable[[], Coroutine[Any, Any, Any]],
    ) -> bool:
        if force_exit_requested:
            return False
        budget = _remaining_cleanup_budget()
        if budget is not None and budget <= 0.0:
            return False
        sub_coro = coro_factory()
        try:
            task = loop.create_task(sub_coro)
        except BaseException:
            sub_coro.close()
            raise
        if not _wait_tasks_bounded(loop, [task]):
            return False
        if not task.cancelled():
            task.result()
        return True

    def _graceful_teardown(loop: asyncio.AbstractEventLoop) -> bool:
        nonlocal active_loop
        if force_exit_requested:
            return False
        active_loop = loop
        try:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            if pending:
                for t in pending:
                    t.cancel()
                if not _wait_tasks_bounded(loop, pending):
                    return False
                for t in pending:
                    if t.cancelled():
                        continue
                    exc = t.exception()
                    if exc is not None:
                        loop.call_exception_handler(
                            {
                                "message": "unhandled exception during _run_async() shutdown",
                                "exception": exc,
                                "task": t,
                            }
                        )
            if not _await_bounded(loop, loop.shutdown_asyncgens):
                return False
            return _await_bounded(loop, loop.shutdown_default_executor)
        finally:
            active_loop = None

    def _forced_teardown(loop: asyncio.AbstractEventLoop) -> None:
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for _ in range(2):
            if not pending:
                break
            for t in pending:
                t.cancel()
            loop.run_until_complete(asyncio.wait(pending, timeout=0.05))
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for t in asyncio.all_tasks(loop):
            t._log_destroy_pending = False
        loop.set_exception_handler(lambda _loop, _ctx: None)

    outer_installed: list[tuple[signal.Signals, Any]] = []

    async def _runner() -> _T | None:
        nonlocal active_loop, active_task, created_task, abort_future, coro_ref
        nonlocal aborted_by_signal
        loop = asyncio.get_running_loop()
        if sigterm_received or sigint_received:
            aborted_by_signal = True
            return None
        abort_future = loop.create_future()
        assert coro_ref is not None
        active_task = loop.create_task(coro_ref)
        coro_ref = None
        created_task = active_task
        active_loop = loop
        if sigterm_received or sigint_received:
            _on_signal_on_loop()
        try:
            done, _ = await asyncio.wait(
                {active_task, abort_future},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if active_task in done:
                return active_task.result()
            aborted_by_signal = True
            return None
        except asyncio.CancelledError:
            if sigterm_received or sigint_received:
                aborted_by_signal = True
                return None
            raise
        finally:
            if cleanup_timer is not None:
                cleanup_timer.cancel()
            if abort_timer is not None:
                abort_timer.cancel()
            active_task = None
            active_loop = None
            abort_future = None

    loop: asyncio.AbstractEventLoop | None = None
    runner_task: asyncio.Task[_T | None] | None = None
    result: _T | None = None
    try:
        # Guard SIGINT and SIGTERM across loop execution and teardown so late signals
        # during grpc.aio channel close and loop shutdown neither raise tracebacks nor
        # hit SIG_DFL before _run_async returns.
        if threading.current_thread() is threading.main_thread():
            for signum in (sigint_num, sigterm_num):
                if signum is None:
                    continue
                prev = signal.getsignal(signum)
                if prev is None or prev == signal.SIG_IGN:
                    continue
                try:
                    signal.signal(signum, _on_signal)
                    outer_installed.append((signum, prev))
                except (OSError, RuntimeError, ValueError):
                    continue
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        runner_task = loop.create_task(_runner())
        ok, result = _run_interruptible(lambda: loop.run_until_complete(runner_task))
        if not ok:
            result = None
    finally:
        try:
            if loop is not None:
                try:
                    if not forced_abort:
                        td_ok, td_done = _run_interruptible(
                            lambda: _graceful_teardown(loop)
                        )
                        if not td_ok or not td_done:
                            forced_abort = True
                            if sigterm_received or sigint_received:
                                aborted_by_signal = True
                    if forced_abort:
                        _forced_teardown(loop)
                finally:
                    for t in (created_task, runner_task):
                        if t is not None and t.done() and not t.cancelled():
                            t.exception()
                    created_task = None
                    runner_task = None
                    asyncio.set_event_loop(None)
                    loop.close()
        finally:
            try:
                if coro_ref is not None:
                    coro_ref.close()
            finally:
                for signum, prev in reversed(outer_installed):
                    signal.signal(signum, prev)

    if aborted_by_signal:
        if sigterm_received:
            raise _TerminatedBySignal
        if sigint_received:
            raise KeyboardInterrupt
    return result  # type: ignore[return-value]


def _validate_target_and_atespace(endpoint: str, atespace: str) -> None:
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise ValidationError(f"endpoint must be a non-empty str, got {endpoint!r}")
    if endpoint != endpoint.strip():
        raise ValidationError(
            f"endpoint must not have leading or trailing whitespace, got {endpoint!r}"
        )
    if not isinstance(atespace, str) or not atespace.strip():
        raise ValidationError(f"atespace must be a non-empty str, got {atespace!r}")
    if atespace != atespace.strip():
        raise ValidationError(
            f"atespace must not have leading or trailing whitespace, got {atespace!r}"
        )


def _validate_cli_run_id(flag: str, value: Any, *, repeatable: bool = False) -> str:
    if not isinstance(value, str) or not _DNS1123_LABEL.fullmatch(value):
        hint = (
            f"; pass one run id per {flag} flag (repeatable, not comma-separated)"
            if repeatable
            else ""
        )
        raise ValidationError(
            f"{flag} value {value!r} is not a valid DNS-1123 label{hint}"
        )
    return value


def _validate_cli_owner(flag: str, value: Any, *, repeatable: bool = False) -> str:
    validate_label_value(flag, value)
    if "," in value or any(ch.isspace() for ch in value):
        hint = (
            f"; pass one owner id per {flag} flag (repeatable, not comma-separated)"
            if repeatable
            else ""
        )
        raise ValidationError(
            f"{flag} value {value!r} must not contain commas or whitespace{hint}"
        )
    return value


def _validate_orphan_cli_args(
    alive_runs: Sequence[str] | None,
    run_id: str | None,
    alive_owners: Sequence[str] | None,
    min_age_s: float,
) -> None:
    run_mode = alive_runs is not None and run_id is None and alive_owners is None
    owner_mode = alive_runs is None and run_id is not None and alive_owners is not None
    if not (run_mode or owner_mode):
        raise ValidationError(
            "Pass either --alive-run (run mode) or both --run-id and --alive-owner (owner mode)"
        )
    if run_mode:
        assert alive_runs is not None
        for val in alive_runs:
            _validate_cli_run_id("--alive-run", val, repeatable=True)
    else:
        _validate_cli_run_id("--run-id", run_id)
        assert alive_owners is not None
        for val in alive_owners:
            _validate_cli_owner("--alive-owner", val, repeatable=True)
    _validate_min_age(min_age_s)


def _open_client(endpoint: str, auth_token_file: str | None) -> Client:
    try:
        return Client(endpoint, auth_token_file=auth_token_file)
    except ValueError as e:
        msg = str(e)
        if auth_token_file is not None and (
            msg.startswith("ate_env_rl: auth_token_file")
            or msg.startswith("ate_env_rl: reading auth_token_file")
        ):
            raise ValueError(msg.replace("auth_token_file", "--auth-token-file", 1)) from e
        raise


def _escape_tsv_field(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace("\t", "\\t")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
    )


def _reap_report_to_dict(
    report: ReapReport,
    *,
    atespace: str,
    run_id: str | None = None,
    owner: str | None = None,
    alive_runs: Sequence[str] | None = None,
    alive_owners: Sequence[str] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "atespace": atespace,
        "run_id": run_id,
    }
    if alive_runs is not None or alive_owners is not None:
        payload["alive_runs"] = list(alive_runs) if alive_runs is not None else None
        payload["alive_owners"] = list(alive_owners) if alive_owners is not None else None
    else:
        payload["owner"] = owner
    payload.update(
        {
            "matched": list(report.matched),
            "deleted": list(report.deleted),
            "already_gone": list(report.already_gone),
            "failed": dict(report.failed),
            "dry_run": report.dry_run,
            "ok": report.ok,
        }
    )
    return payload


def _teardown_report_to_dict(
    report: TeardownReport,
    *,
    atespace: str,
    run_id: str,
    owner: str | None,
) -> dict[str, Any]:
    return {
        "atespace": atespace,
        "run_id": run_id,
        "owner": owner,
        "checked": report.checked,
        "surviving": list(report.surviving),
        "by_status": {status.name: count for status, count in report.by_status.items()},
        "clean": report.clean,
    }


def _print_reap_report(
    report: ReapReport,
    *,
    as_json: bool,
    atespace: str,
    run_id: str | None = None,
    owner: str | None = None,
    alive_runs: Sequence[str] | None = None,
    alive_owners: Sequence[str] | None = None,
) -> None:
    if as_json:
        print(
            json.dumps(
                _reap_report_to_dict(
                    report,
                    atespace=atespace,
                    run_id=run_id,
                    owner=owner,
                    alive_runs=alive_runs,
                    alive_owners=alive_owners,
                )
            )
        )
        return
    prefix = "dry-run " if report.dry_run else ""
    print(
        f"{prefix}matched={len(report.matched)} deleted={len(report.deleted)} "
        f"already_gone={len(report.already_gone)} failed={len(report.failed)}"
    )
    if report.dry_run:
        for env_id in report.matched:
            print(f"  {env_id}")
    else:
        for env_id in report.deleted:
            print(f"  {env_id}")
    for env_id, err in report.failed.items():
        print(f"  failed {env_id}: {err}", file=sys.stderr)


def _print_verify_report(
    report: TeardownReport,
    *,
    as_json: bool,
    atespace: str,
    run_id: str,
    owner: str | None,
) -> None:
    if as_json:
        print(
            json.dumps(
                _teardown_report_to_dict(
                    report, atespace=atespace, run_id=run_id, owner=owner
                )
            )
        )
        return
    if report.clean:
        print("clean: 0 surviving environments")
        return
    counts = ", ".join(
        f"{status.name}={count}" for status, count in report.by_status.items()
    )
    print(f"surviving={len(report.surviving)} ({counts})")
    for env_id in report.surviving:
        print(f"  {env_id}")


async def _reap_async(
    endpoint: str,
    run_id: str,
    *,
    atespace: str,
    owner: str | None,
    auth_token_file: str | None,
    dry_run: bool,
    deadline_s: float | None,
    as_json: bool,
) -> ReapReport:
    _validate_target_and_atespace(endpoint, atespace)
    _validate_cli_run_id("--run-id", run_id)
    if owner is not None:
        _validate_cli_owner("--owner", owner)
    client = _open_client(endpoint, auth_token_file)
    try:
        if not as_json:
            owner_part = f" owner={owner!r}" if owner is not None else ""
            dry_part = " (dry-run)" if dry_run else ""
            print(
                f"reap atespace={atespace!r} run_id={run_id!r}{owner_part}{dry_part}",
                file=sys.stderr,
            )
        return await reap_by_label_async(
            client,
            run_id,
            atespace=atespace,
            owner=owner,
            dry_run=dry_run,
            deadline_s=deadline_s,
        )
    finally:
        await client.close()


async def _reap_orphans_async(
    endpoint: str,
    *,
    atespace: str,
    alive_runs: Sequence[str] | None,
    run_id: str | None,
    alive_owners: Sequence[str] | None,
    min_age_s: float,
    auth_token_file: str | None,
    dry_run: bool,
    deadline_s: float | None,
    as_json: bool,
) -> ReapReport:
    _validate_target_and_atespace(endpoint, atespace)
    _validate_orphan_cli_args(alive_runs, run_id, alive_owners, min_age_s)

    def _warn_unmatched(unmatched: tuple[str, ...]) -> None:
        if alive_runs is not None:
            print(
                f"warning: --alive-run matched no listed environments: {', '.join(unmatched)}",
                file=sys.stderr,
            )
        else:
            print(
                f"warning: --alive-owner matched no listed environments in run {run_id!r}: "
                f"{', '.join(unmatched)}",
                file=sys.stderr,
            )

    client = _open_client(endpoint, auth_token_file)
    try:
        if not as_json:
            dry_part = " (dry-run)" if dry_run else ""
            if alive_runs is not None:
                scope = f"alive_runs={list(alive_runs)!r}"
            else:
                assert alive_owners is not None
                scope = f"run_id={run_id!r} alive_owners={list(alive_owners)!r}"
            print(
                f"reap-orphans atespace={atespace!r} {scope} min_age_s={min_age_s:g}{dry_part}",
                file=sys.stderr,
            )
        return await reap_orphans_async(
            client,
            atespace=atespace,
            alive_runs=alive_runs,
            run_id=run_id,
            alive_owners=alive_owners,
            min_age_s=min_age_s,
            dry_run=dry_run,
            deadline_s=deadline_s,
            _on_unmatched_alive=_warn_unmatched,
        )
    finally:
        await client.close()


async def _verify_async(
    endpoint: str,
    run_id: str,
    *,
    atespace: str,
    owner: str | None,
    auth_token_file: str | None,
    settle_s: float,
    deadline_s: float | None,
) -> TeardownReport:
    _validate_target_and_atespace(endpoint, atespace)
    _validate_cli_run_id("--run-id", run_id)
    if owner is not None:
        _validate_cli_owner("--owner", owner)
    _validate_finite_float("settle_s", settle_s, allow_zero=True)
    client = _open_client(endpoint, auth_token_file)
    try:
        coro = verify_by_label_async(
            client,
            run_id,
            atespace=atespace,
            owner=owner,
            settle_s=settle_s,
        )
        if deadline_s is not None:
            try:
                return await asyncio.wait_for(coro, timeout=deadline_s)
            except (TimeoutError, asyncio.TimeoutError) as e:
                raise TimeoutError(
                    f"verify exceeded --deadline-s ({deadline_s:g} s)"
                ) from e
        return await coro
    finally:
        await client.close()


def _remaining_timeout(deadline: float | None, op: str) -> float | None:
    if deadline is None:
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"Timed out before {op}")
    return remaining


async def _check_async(
    endpoint: str,
    atespace: str,
    auth_token_file: str | None,
    *,
    deadline_s: float | None = None,
) -> tuple[bool, list[str], list[str]]:
    _validate_target_and_atespace(endpoint, atespace)
    deadline = time.monotonic() + deadline_s if deadline_s is not None else None
    client = _open_client(endpoint, auth_token_file)
    labels_supported: bool | None = None
    list_allowed: bool | None = None
    list_atespace_missing = False
    errors: list[str] = []
    try:
        si_timeout = _remaining_timeout(deadline, "GetServerInfo")
        try:
            info = (
                await client.server_info(timeout=si_timeout)
                if si_timeout is not None
                else await client.server_info()
            )
            labels_supported = "labels" in info.features
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                labels_supported = False
            elif e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"GetServerInfo exceeded deadline: {e}") from e
            else:
                errors.append(f"GetServerInfo failed: {e}")
        except Exception as e:
            errors.append(f"GetServerInfo failed: {e}")

        list_timeout = _remaining_timeout(deadline, "ListEnvironments")
        try:
            await client.list_environments(
                atespace=atespace,
                label_selector={FLEET_RUN_ID_LABEL: "__ate_env_fleet_check__"},
                page_size=1,
                timeout=list_timeout,
            )
            list_allowed = True
        except PermissionDeniedError as e:
            list_allowed = False
            if "list-environments-atespaces" in str(e):
                list_atespace_missing = True
            else:
                errors.append(f"ListEnvironments failed: {e}")
        except FailedPreconditionError:
            # Server has store disabled and allowed the atespace; deduplicate
            # into the single missing-store report above.
            labels_supported = False
        except RpcError as e:
            if e.code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError(f"ListEnvironments exceeded deadline: {e}") from e
            errors.append(f"ListEnvironments failed: {e}")
        except Exception as e:
            errors.append(f"ListEnvironments failed: {e}")
    finally:
        await client.close()

    missing_flags: list[str] = []
    if labels_supported is False:
        missing_flags.append("--environment-metadata (--environment-store=configmaps)")
    if list_atespace_missing:
        missing_flags.append(f"--list-environments-atespaces={atespace}")
    ok = (labels_supported is True) and (list_allowed is True) and not errors
    return ok, missing_flags, errors


async def _runs_async(
    endpoint: str,
    atespace: str,
    auth_token_file: str | None,
    *,
    deadline_s: float | None = None,
) -> list[dict[str, Any]]:
    _validate_target_and_atespace(endpoint, atespace)
    deadline = time.monotonic() + deadline_s if deadline_s is not None else None
    client = _open_client(endpoint, auth_token_file)
    try:
        await _require_labels_feature(client, deadline=deadline, clock=time.monotonic)
        envs = await _list_all_pages(
            client,
            atespace=atespace,
            page_size=1000,
            label_selector=None,
            deadline=deadline,
            clock=time.monotonic,
        )
    finally:
        await client.close()

    seen: set[str] = set()
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for env in envs:
        if env.id in seen:
            continue
        seen.add(env.id)
        run_id = env.labels.get(FLEET_RUN_ID_LABEL, "")
        owner = env.labels.get(FLEET_OWNER_LABEL, "")
        if not run_id or not owner:
            continue
        key = (run_id, owner)
        entry = groups.get(key)
        if entry is None:
            entry = {"count": 0, "oldest": None}
            groups[key] = entry
        entry["count"] += 1
        if env.create_time is not None:
            ctime = (
                env.create_time
                if env.create_time.tzinfo is not None
                else env.create_time.replace(tzinfo=timezone.utc)
            )
            prev: datetime | None = entry["oldest"]
            if prev is None or ctime < prev:
                entry["oldest"] = ctime

    rows: list[dict[str, Any]] = []
    for (run_id, owner), entry in sorted(groups.items()):
        oldest: datetime | None = entry["oldest"]
        rows.append(
            {
                "run_id": run_id,
                "owner": owner,
                "count": entry["count"],
                "oldest_create_time": oldest.isoformat() if oldest is not None else None,
            }
        )
    return rows


def _build_parser() -> argparse.ArgumentParser:
    auth_help = (
        "file containing the bearer token "
        "(default: $SUBSTRATE_ENV_AUTH_TOKEN_FILE or $SUBSTRATE_ENV_AUTH_TOKEN)"
    )
    deadline_help = "overall wall-clock deadline in seconds (optional)"

    root_common = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    root_common.add_argument(
        "--endpoint",
        default=None,
        help="ate-env-api target (default: $ATE_ENV_API_TARGET or 127.0.0.1:7777)",
    )
    root_common.add_argument(
        "--atespace",
        default=None,
        help=f"target atespace (default: {DEFAULT_ATESPACE})",
    )
    root_common.add_argument(
        "--auth-token-file",
        default=None,
        help=auth_help,
    )
    root_common.add_argument(
        "--deadline-s",
        type=float,
        default=None,
        help=deadline_help,
    )

    sub_common = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    sub_common.add_argument(
        "--endpoint",
        default=argparse.SUPPRESS,
        help="ate-env-api target (default: $ATE_ENV_API_TARGET or 127.0.0.1:7777)",
    )
    sub_common.add_argument(
        "--atespace",
        default=argparse.SUPPRESS,
        help=f"target atespace (default: {DEFAULT_ATESPACE})",
    )
    sub_common.add_argument(
        "--auth-token-file",
        default=argparse.SUPPRESS,
        help=auth_help,
    )
    sub_common.add_argument(
        "--deadline-s",
        type=float,
        default=argparse.SUPPRESS,
        help=deadline_help,
    )

    parser = argparse.ArgumentParser(
        prog="ate-env-fleet",
        parents=[root_common],
        allow_abbrev=False,
        description="Reap, sweep orphans, inspect, and verify labeled fleet environments.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    reap_p = subparsers.add_parser(
        "reap",
        parents=[sub_common],
        allow_abbrev=False,
        help="Reap environments for a run id (and optional owner).",
    )
    reap_p.add_argument(
        "--run-id", required=True, help="fleet run id (DNS-1123 label) to reap"
    )
    reap_p.add_argument(
        "--owner",
        default=None,
        help="optional fleet owner id to scope reap (no commas or whitespace)",
    )
    reap_p.add_argument("--dry-run", action="store_true", help="list matches without deleting")
    reap_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    orphans_p = subparsers.add_parser(
        "reap-orphans",
        parents=[sub_common],
        allow_abbrev=False,
        help="Reap orphaned fleet environments while sparing live runs or live owners.",
    )
    orphans_p.add_argument(
        "--alive-run",
        action="append",
        dest="alive_runs",
        metavar="RUN_ID",
        default=None,
        help="one live run id (DNS-1123 label) to spare; repeat once per id (not comma-separated)",
    )
    orphans_p.add_argument(
        "--run-id",
        default=None,
        help="fleet run id (DNS-1123 label) for owner-mode orphan sweep",
    )
    orphans_p.add_argument(
        "--alive-owner",
        action="append",
        dest="alive_owners",
        metavar="OWNER",
        default=None,
        help="one live owner id to spare within --run-id; repeat once per id (not comma-separated)",
    )
    orphans_p.add_argument(
        "--min-age-s",
        type=float,
        default=60.0,
        help="minimum environment age in seconds (default: 60.0)",
    )
    orphans_p.add_argument("--dry-run", action="store_true", help="list matches without deleting")
    orphans_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    verify_p = subparsers.add_parser(
        "verify",
        parents=[sub_common],
        allow_abbrev=False,
        help="Verify no environments matching a run id (and optional owner) remain.",
    )
    verify_p.add_argument(
        "--run-id", required=True, help="fleet run id (DNS-1123 label) to verify"
    )
    verify_p.add_argument(
        "--owner",
        default=None,
        help="optional fleet owner id (no commas or whitespace)",
    )
    verify_p.add_argument(
        "--settle-s", type=float, default=0.0, help="settle window seconds (default: 0.0)"
    )
    verify_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    subparsers.add_parser(
        "check",
        parents=[sub_common],
        allow_abbrev=False,
        help="Check server label store support and ListEnvironments permission for an atespace.",
    )

    runs_p = subparsers.add_parser(
        "runs",
        parents=[sub_common],
        allow_abbrev=False,
        help="List fleet-labeled environments grouped by (run_id, owner).",
    )
    runs_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``ate-env-fleet`` and ``python -m ate_env_rl.cli``."""
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as e:
        return 0 if e.code in (None, 0) else 2

    endpoint = getattr(args, "endpoint", None)
    if endpoint is None:
        endpoint = os.environ.get("ATE_ENV_API_TARGET") or "127.0.0.1:7777"
    atespace = getattr(args, "atespace", None)
    if atespace is None:
        atespace = DEFAULT_ATESPACE
    auth_token_file = getattr(args, "auth_token_file", None)
    deadline_s = getattr(args, "deadline_s", None)

    try:
        _validate_target_and_atespace(endpoint, atespace)
        if deadline_s is not None:
            deadline_s = _validate_finite_float("deadline_s", deadline_s)

        if args.command == "reap":
            report = _run_async(
                _reap_async(
                    endpoint,
                    args.run_id,
                    atespace=atespace,
                    owner=args.owner,
                    auth_token_file=auth_token_file,
                    dry_run=args.dry_run,
                    deadline_s=deadline_s,
                    as_json=args.as_json,
                )
            )
            _print_reap_report(
                report,
                as_json=args.as_json,
                atespace=atespace,
                run_id=args.run_id,
                owner=args.owner,
            )
            return 0 if report.ok else 1

        if args.command == "reap-orphans":
            report = _run_async(
                _reap_orphans_async(
                    endpoint,
                    atespace=atespace,
                    alive_runs=args.alive_runs,
                    run_id=args.run_id,
                    alive_owners=args.alive_owners,
                    min_age_s=args.min_age_s,
                    auth_token_file=auth_token_file,
                    dry_run=args.dry_run,
                    deadline_s=deadline_s,
                    as_json=args.as_json,
                )
            )
            _print_reap_report(
                report,
                as_json=args.as_json,
                atespace=atespace,
                run_id=args.run_id,
                alive_runs=args.alive_runs,
                alive_owners=args.alive_owners,
            )
            return 0 if report.ok else 1

        if args.command == "verify":
            vreport = _run_async(
                _verify_async(
                    endpoint,
                    args.run_id,
                    atespace=atespace,
                    owner=args.owner,
                    auth_token_file=auth_token_file,
                    settle_s=args.settle_s,
                    deadline_s=deadline_s,
                )
            )
            _print_verify_report(
                vreport,
                as_json=args.as_json,
                atespace=atespace,
                run_id=args.run_id,
                owner=args.owner,
            )
            return 0 if vreport.clean else 1

        if args.command == "check":
            ok, missing_flags, errors = _run_async(
                _check_async(
                    endpoint, atespace, auth_token_file, deadline_s=deadline_s
                )
            )
            if ok:
                print(f"ok: labels and ListEnvironments are enabled for atespace {atespace}")
            else:
                for flag in missing_flags:
                    print(f"missing server configuration: {flag}", file=sys.stderr)
                for err in errors:
                    print(f"error: {err}", file=sys.stderr)
            return 0 if ok else 2

        if args.command == "runs":
            rows = _run_async(
                _runs_async(
                    endpoint, atespace, auth_token_file, deadline_s=deadline_s
                )
            )
            if args.as_json:
                print(json.dumps({"atespace": atespace, "runs": rows}))
            elif not rows:
                print(f"no fleet-labeled environments in atespace {atespace}")
            else:
                for row in rows:
                    oldest = row["oldest_create_time"] or "-"
                    run_id = _escape_tsv_field(row["run_id"])
                    owner = _escape_tsv_field(row["owner"])
                    print(f"{run_id}\t{owner}\t{row['count']}\t{oldest}")
            return 0
    except KeyboardInterrupt:
        print(
            "interrupted: some deletes may have completed; "
            "run 'ate-env-fleet verify' to check remaining environments",
            file=sys.stderr,
        )
        return 130
    except _TerminatedBySignal:
        print(
            "terminated by SIGTERM: some deletes may have completed; "
            "run 'ate-env-fleet verify' to check remaining environments",
            file=sys.stderr,
        )
        return 143
    except (
        ValidationError,
        PreflightError,
        EnvError,
        TimeoutError,
        asyncio.TimeoutError,
        ValueError,
    ) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
