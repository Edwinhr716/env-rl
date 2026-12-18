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

"""Stateful property-based tests for handle and runtime liveness and recycle.

Covers FL-102.1 and FL-102.2 against real AsyncSandboxFleet, SandboxHandle,
SubstrateBackendDriver, SubstrateEnvClientRuntime, Env, and follow_output
with an in-process scripted client and an inline LoopRunner (zero threads,
zero sleeps, zero assume/filter).
"""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
import sys
import threading
from collections import deque
from collections.abc import Callable, Coroutine, Sequence
from datetime import timedelta
from typing import Any

import grpc
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)

from ate_env_rl import (
    AsyncSandboxFleet,
    CommandExecutionError,
    CommandStartError,
    CommandTimeoutError,
    EnvironmentStatus,
    ExecResult,
    FailedPreconditionError,
    FleetConfig,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProbeResult,
    ProcessExitedError,
    ProcessLostError,
    RpcError,
    SandboxHandle,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    Task,
)
from ate_env_rl._gen.ateenv.v1alpha import guest_pb2
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import ObservabilityConfig
from ate_env_rl.env import Env
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.types import EgressHostCheck, ShellResult

# ---------------------------------------------------------------------------
# Independent reference tables (do not import production mapping helpers)
# ---------------------------------------------------------------------------

_INTERNAL_PROBE_TIMEOUT_S = 10.0

_UID_POOL = ("u1", "u2", "")
_BOOT_POOL = ("b1", "b2", "")
_CRASH_REASONS = ("", "oom", "init exited 137")

_ALL_STATUSES = (
    EnvironmentStatus.UNSPECIFIED,
    EnvironmentStatus.RESUMING,
    EnvironmentStatus.RUNNING,
    EnvironmentStatus.SUSPENDING,
    EnvironmentStatus.SUSPENDED,
    EnvironmentStatus.PAUSED,
    EnvironmentStatus.CRASHED,
    EnvironmentStatus.DELETING,
)
_ALL_GUEST_PROBES = (
    GuestProbe.UNSPECIFIED,
    GuestProbe.NOT_PROBED,
    GuestProbe.REACHABLE,
    GuestProbe.UNREACHABLE,
)

_RETRYABLE_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }
)
_LOSS_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.UNKNOWN,
        None,
    }
)
_RPC_CODES: tuple[grpc.StatusCode | None, ...] = (
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNKNOWN,
    None,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.UNIMPLEMENTED,
    grpc.StatusCode.UNAUTHENTICATED,
)

_VALID_TIMEOUTS: tuple[float | timedelta | None, ...] = (
    None,
    0,
    5.0,
    timedelta(seconds=12),
)
_INVALID_TIMEOUTS: tuple[tuple[Any, type[Exception]], ...] = (
    ("5", TypeError),
    (True, TypeError),
    (False, TypeError),
    (-1, ValueError),
    (float("nan"), ValueError),
    (timedelta(seconds=-1), ValueError),
)


def _rpc_status_str(code: grpc.StatusCode | None) -> str:
    return f"grpc {code.name}" if code is not None else "grpc RpcError"


@dataclasses.dataclass(frozen=True)
class _ErrCase:
    tag: str
    factory: Callable[[], Exception]
    is_env_not_found: bool = False
    rpc_code: grpc.StatusCode | None = None
    has_rpc_code: bool = False
    start_reason: str | None = None
    is_start_error: bool = False
    is_lost_error: bool = False
    is_unavailable: bool = False
    is_process_lost: bool = False


_GUEST_ERR_CASES: tuple[_ErrCase, ...] = (
    _ErrCase(
        "start_crashed_none_id",
        lambda: SandboxStartError("crashed", status="grpc FAILED_PRECONDITION", reason="crashed"),
        is_start_error=True,
        start_reason="crashed",
    ),
    _ErrCase(
        "start_crashed_empty_msg",
        lambda: SandboxStartError("", status=None, reason="crashed", sandbox_id="other"),
        is_start_error=True,
        start_reason="crashed",
    ),
    _ErrCase(
        "start_no_capacity",
        lambda: SandboxStartError("full", status="grpc RESOURCE_EXHAUSTED", reason="no-capacity"),
        is_start_error=True,
        start_reason="no-capacity",
    ),
    _ErrCase(
        "start_none_reason",
        lambda: SandboxStartError("failed", status=None, reason=None, sandbox_id="other"),
        is_start_error=True,
        start_reason=None,
    ),
    _ErrCase(
        "preexisting_lost_deleted",
        lambda: SandboxLostError("gone", status="grpc NOT_FOUND", reason="deleted"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "preexisting_lost_crashed",
        lambda: SandboxLostError("dead", reason="crashed", crash_reason="oom"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "preexisting_lost_replaced",
        lambda: SandboxLostError("replaced", reason="replaced"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_grpc",
        lambda: SandboxUnavailableError("down", status="grpc UNAVAILABLE"),
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_deadline",
        lambda: SandboxUnavailableError("slow", status="grpc DEADLINE_EXCEEDED"),
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_none_status",
        lambda: SandboxUnavailableError("drop", status=None),
        is_unavailable=True,
    ),
    _ErrCase(
        "process_lost",
        lambda: ProcessLostError("proc missing", status="grpc NOT_FOUND", process_id="p1"),
        is_process_lost=True,
    ),
    _ErrCase("protocol", lambda: SandboxProtocolError("bad")),
    _ErrCase("cmd_start", lambda: CommandStartError("no bin")),
    _ErrCase("bare_infra", lambda: InfrastructureError("bare")),
    _ErrCase("invalid_arg", lambda: InvalidArgumentError("bad arg")),
    _ErrCase("permission_denied", lambda: PermissionDeniedError("denied")),
    _ErrCase("failed_precond", lambda: FailedPreconditionError("precond")),
    _ErrCase("process_exited", lambda: ProcessExitedError("exited")),
    _ErrCase("nf_env", lambda: NotFoundError('environment "sb-1" not found'), is_env_not_found=True),
    _ErrCase("nf_actor", lambda: NotFoundError('actor "sb-1" missing'), is_env_not_found=True),
    _ErrCase("nf_file_actor", lambda: NotFoundError('file "/tmp/actor/state.json" not found')),
    _ErrCase(
        "nf_file_env",
        lambda: NotFoundError("open /var/environment/cfg: no such file or directory"),
    ),
    _ErrCase("nf_file_plain", lambda: NotFoundError('file "/tmp/missing.txt" not found')),
    _ErrCase("nf_generic", lambda: NotFoundError("process not found")),
    _ErrCase("runtime_err", lambda: RuntimeError("unexpected")),
    *(
        _ErrCase(
            f"rpc_{'NONE' if code is None else code.name}",
            (lambda c: lambda: RpcError(f"rpc {c}", c))(code),
            rpc_code=code,
            has_rpc_code=True,
        )
        for code in _RPC_CODES
    ),
)


@dataclasses.dataclass(frozen=True)
class _IsAliveErrSpec:
    tag: str
    factory: Callable[[], Exception]
    expected_type: type[Exception] | None  # None means returns False
    same_object: bool = False
    expect_owned_id: bool = False
    expected_status: str | None = None
    check_status: bool = True


_IS_ALIVE_ERR_TABLE: tuple[_IsAliveErrSpec, ...] = (
    _IsAliveErrSpec("nf", lambda: NotFoundError('environment "sb-1" not found'), None),
    _IsAliveErrSpec(
        "start_crashed_none_id",
        lambda: SandboxStartError("boom", status="grpc FAILED_PRECONDITION", reason="crashed"),
        SandboxStartError,
        same_object=True,
        expect_owned_id=True,
        expected_status="grpc FAILED_PRECONDITION",
    ),
    _IsAliveErrSpec(
        "start_nocap_with_id",
        lambda: SandboxStartError("full", sandbox_id="keep", reason="no-capacity"),
        SandboxStartError,
        same_object=True,
        expect_owned_id=False,
        expected_status=None,
    ),
    _IsAliveErrSpec(
        "unavail",
        lambda: SandboxUnavailableError("down", status="grpc UNAVAILABLE"),
        SandboxUnavailableError,
        same_object=True,
        expected_status="grpc UNAVAILABLE",
    ),
    _IsAliveErrSpec(
        "lost",
        lambda: SandboxLostError("gone", reason="deleted"),
        SandboxLostError,
        same_object=True,
        expected_status=None,
    ),
    _IsAliveErrSpec(
        "protocol", lambda: SandboxProtocolError("bad"), SandboxProtocolError, same_object=True
    ),
    _IsAliveErrSpec(
        "cmd_start", lambda: CommandStartError("no bin"), CommandStartError, same_object=True
    ),
    _IsAliveErrSpec(
        "bare_infra", lambda: InfrastructureError("bare"), InfrastructureError, same_object=True
    ),
    _IsAliveErrSpec(
        "invalid_arg", lambda: InvalidArgumentError("bad"), SandboxProtocolError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "perm", lambda: PermissionDeniedError("denied"), SandboxProtocolError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "precond",
        lambda: FailedPreconditionError("precond"),
        SandboxProtocolError,
        expect_owned_id=True,
    ),
    _IsAliveErrSpec(
        "proc_exited",
        lambda: ProcessExitedError("exited"),
        SandboxProtocolError,
        expect_owned_id=True,
    ),
    _IsAliveErrSpec(
        "runtime_err", lambda: RuntimeError("boom"), InfrastructureError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "timeout_err", lambda: TimeoutError("local"), InfrastructureError, expect_owned_id=True
    ),
    *(
        _IsAliveErrSpec(
            f"rpc_{'NONE' if code is None else code.name}",
            (lambda c: lambda: RpcError(f"rpc {c}", c))(code),
            SandboxUnavailableError if code in _RETRYABLE_GRPC_CODES else SandboxProtocolError,
            expect_owned_id=True,
            expected_status=_rpc_status_str(code),
        )
        for code in _RPC_CODES
    ),
)

_INTERNAL_PROBE_ERRORS: tuple[tuple[str, Callable[[], Exception]], ...] = (
    ("nf", lambda: NotFoundError('environment "sb-1" not found')),
    ("unimpl", lambda: RpcError("not implemented", grpc.StatusCode.UNIMPLEMENTED)),
    ("unavail", lambda: RpcError("unavailable", grpc.StatusCode.UNAVAILABLE)),
    ("deadline", lambda: RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED)),
    ("internal", lambda: RpcError("internal", grpc.StatusCode.INTERNAL)),
    ("unauth", lambda: RpcError("unauth", grpc.StatusCode.UNAUTHENTICATED)),
    ("perm", lambda: PermissionDeniedError("denied")),
    ("timeout", lambda: TimeoutError("local timeout")),
    ("runtime", lambda: RuntimeError("probe boom")),
    ("start_crashed", lambda: SandboxStartError("crashed", reason="crashed")),
)


def _probe_result_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from(_ALL_STATUSES),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.sampled_from(_ALL_GUEST_PROBES),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _suspended_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from((EnvironmentStatus.SUSPENDED, EnvironmentStatus.PAUSED)),
        crash_reason=st.just(""),
        guest=st.just(GuestProbe.NOT_PROBED),
        uid=st.sampled_from(("u1", "")),
        guest_boot_id=st.just(""),
    )


def _reachable_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from((EnvironmentStatus.RUNNING, EnvironmentStatus.SUSPENDED)),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.just(GuestProbe.REACHABLE),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _crashed_collision_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from(
            (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING, EnvironmentStatus.RUNNING)
        ),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.sampled_from((GuestProbe.NOT_PROBED, GuestProbe.UNREACHABLE, GuestProbe.REACHABLE)),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _internal_probe_outcome_strategy(
    *, bias_suspended: bool = False
) -> st.SearchStrategy[tuple[str, Any]]:
    crashed_with_reason = st.builds(
        ProbeResult,
        status=st.just(EnvironmentStatus.CRASHED),
        crash_reason=st.sampled_from(("oom", "init exited 137")),
        guest=st.just(GuestProbe.NOT_PROBED),
        uid=st.sampled_from(("u1", "")),
        guest_boot_id=st.just(""),
    )
    result_part = st.one_of(
        _probe_result_strategy(),
        _reachable_probe_strategy(),
        _crashed_collision_probe_strategy(),
        crashed_with_reason,
    ).map(lambda r: ("result", r))
    err_part = st.sampled_from(_INTERNAL_PROBE_ERRORS).map(lambda pair: ("err", pair))
    unimpl_part = st.just(("err", _INTERNAL_PROBE_ERRORS[1]))
    if bias_suspended:
        return st.one_of(
            _suspended_probe_strategy().map(lambda r: ("result", r)),
            _suspended_probe_strategy().map(lambda r: ("result", r)),
            _reachable_probe_strategy().map(lambda r: ("result", r)),
            result_part,
            err_part,
            unimpl_part,
        )
    return st.one_of(result_part, result_part, err_part, unimpl_part)


def _materialize_probe(spec: tuple[str, Any]) -> ProbeResult | Exception:
    kind, payload = spec
    if kind == "result":
        return payload
    _, factory = payload
    return factory()


# ---------------------------------------------------------------------------
# In-process fakes (single-threaded, zero sleeps)
# ---------------------------------------------------------------------------


class _InlineLoopRunner:
    """LoopRunner-compatible helper driving a single test-owned event loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self.run_calls = 0

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def on_loop_thread(self) -> bool:
        return False

    def run(self, coro: Coroutine[Any, Any, Any], timeout: float | None = None) -> Any:
        self.run_calls += 1
        if self._loop.is_closed():
            coro.close()
            return None
        return self._loop.run_until_complete(coro)

    def stop(self) -> None:
        pass


class _FakeChannel:
    def get_state(self, try_to_connect: bool = False) -> grpc.ChannelConnectivity:
        return grpc.ChannelConnectivity.READY


class _FakeStreamCall:
    def __init__(self, exit_code: int, timed_out: bool) -> None:
        self._items: deque[Any] = deque(
            [
                guest_pb2.ProcessOutput(stdout=b"ok"),
                guest_pb2.ProcessOutput(
                    exit=guest_pb2.Process(
                        process_id="proc-1",
                        exit_code=exit_code,
                        timed_out=timed_out,
                    )
                ),
            ]
        )
        self._done = False

    async def initial_metadata(self) -> grpc.aio.Metadata:
        return grpc.aio.Metadata()

    async def read(self) -> Any:
        if self._items:
            return self._items.popleft()
        self._done = True
        return grpc.aio.EOF

    def done(self) -> bool:
        return self._done

    def cancel(self) -> bool:
        self._done = True
        return True


class _FakeProcess:
    def __init__(self, env: Env, exit_code: int, timed_out: bool) -> None:
        self.id = "proc-1"
        self._env = env
        self._stub = self
        self._exit_code = exit_code
        self._timed_out = timed_out
        self.killed = False

    def StreamProcessOutput(self, req: Any, metadata: Any = None) -> _FakeStreamCall:
        return _FakeStreamCall(self._exit_code, self._timed_out)

    async def kill(self) -> None:
        self.killed = True


class _ScriptedEnv(Env):
    """Real Env keeping probe/is_alive/identity intact; guest RPCs are queued."""

    def __init__(self, client: Any, id: str, atespace: str) -> None:
        super().__init__(client, id, atespace)
        self.guest_queue: deque[Any] = deque()
        self.guest_calls: list[str] = []

    def _pop(self, op: str) -> Any:
        self.guest_calls.append(op)
        assert self.guest_queue, f"no scripted outcome for {op}"
        return self.guest_queue.popleft()

    async def shell(
        self,
        command: str,
        *,
        cwd: str = "",
        env: Any = None,
        timeout: float | timedelta | None = None,
    ) -> ShellResult:
        item = self._pop("shell")
        if isinstance(item, BaseException):
            raise item
        exit_code, timed_out = item
        return ShellResult(stdout="ok", stderr="", exit_code=exit_code, timed_out=timed_out)

    async def start_process(
        self,
        command: Sequence[str],
        *,
        cwd: str = "",
        env: Any = None,
        stdin: bool = False,
        timeout: float | timedelta | None = None,
    ) -> Any:
        item = self._pop("start_process")
        if isinstance(item, BaseException):
            raise item
        exit_code, timed_out = item
        return _FakeProcess(self, exit_code, timed_out)

    async def write_file(self, path: str, data: Any, **kwargs: Any) -> None:
        item = self._pop("write_file")
        if isinstance(item, BaseException):
            raise item

    async def read_file_bytes(self, path: str) -> bytes:
        item = self._pop("read_file_bytes")
        if isinstance(item, BaseException):
            raise item
        return item

    async def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        item = self._pop("check_egress")
        if isinstance(item, BaseException):
            raise item
        return [EgressHostCheck(hostname=h, result="addresses", ips=("1.2.3.4",)) for h in hostnames]


@dataclasses.dataclass
class _ProbeCall:
    env_id: str
    timeout: Any
    outcome: ProbeResult | Exception
    cancelled: bool = False
    completed: bool = False


class _FakeClient:
    def __init__(self) -> None:
        self._channel = _FakeChannel()
        self.tracer = None
        self.live: set[str] = set()
        self.suspends: list[str] = []
        self.deletes: list[str] = []
        self.delete_error: Exception | None = None
        self.probe_calls: list[tuple[str, Any]] = []
        self.probe_queue: deque[tuple[ProbeResult | Exception, asyncio.Event | None]] = deque()
        self.active_probes: list[_ProbeCall] = []

    def _auth_metadata(self) -> tuple[tuple[str, str], ...]:
        return ()

    def env(self, env_id: str, *, atespace: str = "ate-env") -> _ScriptedEnv:
        return _ScriptedEnv(self, env_id, atespace)

    async def create(self, actor_id: str, **kw: Any) -> None:
        self.live.add(actor_id)

    async def get(self, actor_id: str, **kw: Any) -> None:
        if actor_id not in self.live:
            raise NotFoundError(f'environment "{actor_id}" not found')

    async def suspend(self, actor_id: str, **kw: Any) -> None:
        self.suspends.append(actor_id)

    async def delete(self, actor_id: str, **kw: Any) -> None:
        self.deletes.append(actor_id)
        if self.delete_error is not None:
            raise self.delete_error
        self.live.discard(actor_id)

    async def probe(
        self, actor_id: str, *, atespace: str = "ate-env", timeout: Any = None
    ) -> ProbeResult:
        self.probe_calls.append((actor_id, timeout))
        assert self.probe_queue, f"unexpected probe RPC for {actor_id} (timeout={timeout!r})"
        outcome, gate = self.probe_queue.popleft()
        call = _ProbeCall(env_id=actor_id, timeout=timeout, outcome=outcome)
        self.active_probes.append(call)
        if gate is not None:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                call.cancelled = True
                raise
        call.completed = True
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def close(self) -> None:
        pass


class _TestDriver(SubstrateBackendDriver):
    """Real SubstrateBackendDriver with optional acquire start failure and release gating."""

    def __init__(self, client: _FakeClient, loop_runner: _InlineLoopRunner) -> None:
        super().__init__(
            client=client,  # type: ignore[arg-type]
            loop_runner=loop_runner,  # type: ignore[arg-type]
            default_template="tmpl",
            background_delete_timeout_s=0.0,
        )
        self.acquire_start_error: SandboxStartError | None = None
        self.release_calls: list[tuple[str, bool]] = []
        self.release_gate: asyncio.Event | None = None
        self.raise_on_release: Exception | None = None

    async def acquire_async(self, *args: Any, **kwargs: Any) -> Any:
        if self.acquire_start_error is not None:
            err = self.acquire_start_error
            self.acquire_start_error = None
            raise err
        return await super().acquire_async(*args, **kwargs)

    async def release_async(self, instance_id: str, recycle: bool = False) -> None:
        self.release_calls.append((instance_id, recycle))
        if self.release_gate is not None:
            await self.release_gate.wait()
        if self.raise_on_release is not None:
            err = self.raise_on_release
            self.raise_on_release = None
            raise err
        await super().release_async(instance_id, recycle=recycle)


async def _spin(turns: int = 8) -> None:
    for _ in range(turns):
        await asyncio.sleep(0)


# ---------------------------------------------------------------------------
# Pure independent state model
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _HandleModel:
    env_id: str
    uid: str = ""
    boot_id: str = ""
    env_guest_reached: bool = False
    rt_guest_reached: bool = False
    probe_unimplemented: bool = False
    sandbox_lost: bool = False
    ever_lost: bool = False
    closed: bool = False
    releasing: bool = False
    released: bool = False
    owned: bool = True

    def has_guest_reached(self) -> bool:
        return self.rt_guest_reached or self.env_guest_reached

    def mark_lost(self) -> None:
        self.sandbox_lost = True
        self.ever_lost = True


def _model_record_identity(m: _HandleModel, res: ProbeResult) -> tuple[bool, bool]:
    if not m.uid and res.uid:
        m.uid = res.uid
    uid_mismatch = bool(m.uid and res.uid and res.uid != m.uid)
    if not m.boot_id and res.guest_boot_id and (not m.uid or res.uid == m.uid):
        m.boot_id = res.guest_boot_id
    if res.guest == GuestProbe.REACHABLE and (not m.uid or res.uid == m.uid):
        m.env_guest_reached = True
    boot_mismatch = bool(m.boot_id and res.guest_boot_id and res.guest_boot_id != m.boot_id)
    return uid_mismatch, boot_mismatch


def _model_apply_initial_or_fill(m: _HandleModel, outcome: ProbeResult | Exception) -> None:
    if isinstance(outcome, ProbeResult):
        _model_record_identity(m, outcome)
        # Current SubstrateEnvClientRuntime (_probe_initial_async / _run_fill_probe)
        # flips _guest_reached on any REACHABLE without checking uid == env._uid.
        if outcome.guest == GuestProbe.REACHABLE:
            m.rt_guest_reached = True
    elif isinstance(outcome, RpcError) and outcome.code == grpc.StatusCode.UNIMPLEMENTED:
        m.probe_unimplemented = True


def _model_lost_probe(m: _HandleModel, outcome: ProbeResult | Exception) -> tuple[str, str] | None:
    if isinstance(outcome, NotFoundError):
        return ("deleted", "")
    if isinstance(outcome, RpcError):
        if outcome.code == grpc.StatusCode.UNIMPLEMENTED:
            m.probe_unimplemented = True
        return None
    if isinstance(outcome, Exception):
        return None
    uid_mismatch, boot_mismatch = _model_record_identity(m, outcome)
    if uid_mismatch:
        return ("replaced", "")
    if outcome.status == EnvironmentStatus.CRASHED:
        return ("crashed", outcome.crash_reason)
    if outcome.status == EnvironmentStatus.DELETING:
        return ("deleted", "")
    if boot_mismatch:
        return ("restarted", "")
    if outcome.status == EnvironmentStatus.RUNNING and outcome.guest == GuestProbe.UNREACHABLE:
        return ("unreachable", "")
    return None


def _attach_observer_spy(fleet: AsyncSandboxFleet) -> tuple[list[tuple[str, str]], list[str]]:
    phases: list[tuple[str, str]] = []
    release_failures: list[str] = []
    obs = fleet.observer
    orig_record = obs.record_phase
    orig_rel_fail = obs.release_failed

    def record_phase(
        name: str, dur: float, *, backend: str = "-", family: str = "-", status: str = "ok"
    ) -> None:
        phases.append((name, status))
        orig_record(name, dur, backend=backend, family=family, status=status)

    def release_failed(backend: str) -> None:
        release_failures.append(backend)
        orig_rel_fail(backend)

    obs.record_phase = record_phase  # type: ignore[method-assign]
    obs.release_failed = release_failed  # type: ignore[method-assign]
    return phases, release_failures


def _make_fleet(
    loop: asyncio.AbstractEventLoop,
) -> tuple[
    _FakeClient,
    _InlineLoopRunner,
    _TestDriver,
    AsyncSandboxFleet,
    list[tuple[str, str]],
    list[str],
]:
    client = _FakeClient()
    runner = _InlineLoopRunner(loop)
    driver = _TestDriver(client, runner)
    cfg = FleetConfig(
        backend="substrate",
        template="tmpl",
        observability=ObservabilityConfig(enable_metrics=False),
    )
    fleet = AsyncSandboxFleet(cfg, driver=driver)
    phases, release_failures = _attach_observer_spy(fleet)
    return client, runner, driver, fleet, phases, release_failures


def _assert_guest_error(
    op: str,
    case: _ErrCase,
    orig: Exception,
    orig_sandbox_id: str | None,
    raised: BaseException | None,
    m: _HandleModel,
    client: _FakeClient,
    probes_before: int,
    probe_outcome: ProbeResult | Exception | None,
) -> None:
    """Verify raised exception, __cause__, probe count/timeout, and lost flag."""
    assert raised is not None, f"{op} with {case.tag} unexpectedly succeeded"
    new_probes = client.probe_calls[probes_before:]

    def expect_no_probe() -> None:
        assert new_probes == [], f"{op}/{case.tag} sent unexpected probe: {new_probes}"

    def expect_one_probe_if_enabled() -> bool:
        if m.probe_unimplemented:
            assert new_probes == [], f"{op}/{case.tag} probed while UNIMPLEMENTED-suppressed"
            return False
        assert new_probes == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)], (
            f"{op}/{case.tag} probe mismatch: {new_probes}"
        )
        assert probe_outcome is not None
        return True

    if op == "check_egress":
        expect_no_probe()
        assert raised is orig
        if case.is_start_error:
            want_id = m.env_id if orig_sandbox_id is None else orig_sandbox_id
            assert raised.sandbox_id == want_id  # type: ignore[attr-defined]
            m.mark_lost()
        elif case.is_process_lost:
            pass  # ProcessLostError subclasses NotFoundError but stays recyclable
        elif case.is_unavailable:
            m.mark_lost()
        elif case.has_rpc_code:
            if case.rpc_code in _LOSS_GRPC_CODES:
                m.mark_lost()
        elif isinstance(orig, NotFoundError):
            m.mark_lost()
        return

    # exec, write_file, read_file_bytes, initialize
    if case.is_start_error:
        assert raised is not None
        if case.start_reason == "crashed":
            if expect_one_probe_if_enabled():
                assert probe_outcome is not None
                lost = _model_lost_probe(m, probe_outcome)
                want_crash = (
                    lost[1] if (lost is not None and lost[0] == "crashed" and lost[1]) else ""
                )
            else:
                want_crash = ""
            assert type(raised) is SandboxLostError
            assert raised.reason == "crashed"
            assert raised.crash_reason == want_crash
            assert raised.sandbox_id == m.env_id
            assert raised.status == orig.status  # type: ignore[attr-defined]
            assert raised.__cause__ is orig
            m.mark_lost()
        else:
            expect_no_probe()
            assert raised is orig
            want_id = m.env_id if orig_sandbox_id is None else orig_sandbox_id
            assert raised.sandbox_id == want_id  # type: ignore[attr-defined]
            m.mark_lost()
        return

    if case.is_lost_error:
        expect_no_probe()
        assert raised is orig
        m.mark_lost()
        return

    if case.is_unavailable or case.is_process_lost:
        lost = None
        if expect_one_probe_if_enabled():
            assert probe_outcome is not None
            lost = _model_lost_probe(m, probe_outcome)
        if lost is not None:
            assert type(raised) is SandboxLostError
            assert raised.reason == lost[0]
            assert raised.crash_reason == lost[1]
            assert raised.sandbox_id == m.env_id
            assert raised.status == orig.status  # type: ignore[attr-defined]
            assert raised.__cause__ is orig
            m.mark_lost()
        else:
            assert raised is orig
            if case.is_unavailable:
                m.mark_lost()
        return

    if isinstance(orig, InfrastructureError):
        expect_no_probe()
        assert raised is orig
        return

    def check_mapped_unavailable(want_status: str | None) -> None:
        lost = None
        if expect_one_probe_if_enabled():
            assert probe_outcome is not None
            lost = _model_lost_probe(m, probe_outcome)
        if lost is not None:
            assert type(raised) is SandboxLostError
            assert raised.reason == lost[0]
            assert raised.crash_reason == lost[1]
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            infra = raised.__cause__
            assert type(infra) is SandboxUnavailableError
            assert infra.sandbox_id == m.env_id
            assert infra.status == want_status
            assert infra.__cause__ is orig
        else:
            assert type(raised) is SandboxUnavailableError
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            assert raised.__cause__ is orig
        m.mark_lost()

    if isinstance(orig, NotFoundError):
        if op == "write_file":
            check_mapped_unavailable(None)
        elif op == "read_file_bytes":
            if case.is_env_not_found:
                check_mapped_unavailable(None)
            else:
                expect_no_probe()
                assert type(raised) is FileNotFoundError
                assert raised.__cause__ is orig
        else:  # exec / initialize
            if case.is_env_not_found:
                check_mapped_unavailable(None)
            else:
                expect_no_probe()
                assert type(raised) is CommandStartError
                assert raised.sandbox_id == m.env_id
                assert raised.__cause__ is orig
        return

    if case.has_rpc_code:
        want_status = _rpc_status_str(case.rpc_code)
        if case.rpc_code in _RETRYABLE_GRPC_CODES:
            check_mapped_unavailable(want_status)
        else:
            expect_no_probe()
            assert type(raised) is SandboxProtocolError
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            assert raised.__cause__ is orig
        return

    expect_no_probe()
    if isinstance(orig, InvalidArgumentError):
        assert type(raised) is SandboxProtocolError
    elif op in ("exec", "initialize") and isinstance(
        orig, (PermissionDeniedError, FailedPreconditionError)
    ):
        assert type(raised) is SandboxProtocolError
    else:
        assert type(raised) is InfrastructureError
    assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
    assert raised.__cause__ is orig


def _err_triggers_probe(op: str, case: _ErrCase) -> bool:
    if op == "check_egress":
        return False
    if case.is_start_error:
        return case.start_reason == "crashed"
    if case.is_lost_error:
        return False
    if case.is_unavailable or case.is_process_lost:
        return True
    if case.tag.startswith("nf_"):
        return True if op == "write_file" else case.is_env_not_found
    if case.has_rpc_code:
        return case.rpc_code in _RETRYABLE_GRPC_CODES
    return False


# ---------------------------------------------------------------------------
# FL-102.1: Handle/runtime liveness, error conversion, and sticky recycle
# ---------------------------------------------------------------------------


def _exec_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    return st.one_of(
        st.just(("ok", (0, False))),
        st.sampled_from((1, 2, 127)).map(lambda code: ("nonzero", (code, False))),
        st.just(("timeout", (137, True))),
        st.just(("local_timeout", None)),
        st.sampled_from(_GUEST_ERR_CASES).map(lambda c: ("err", c)),
        st.sampled_from(_GUEST_ERR_CASES).map(lambda c: ("err", c)),
    )


def _file_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    return st.one_of(
        st.just(("ok", None)),
        st.sampled_from(_GUEST_ERR_CASES).map(lambda c: ("err", c)),
        st.sampled_from(_GUEST_ERR_CASES).map(lambda c: ("err", c)),
    )


class _HandleLivenessMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.client, self.runner, self.driver, self.fleet, self.phases, self.release_failures = (
            _make_fleet(self.loop)
        )
        self._task_seq = itertools.count()
        self.handle: SandboxHandle | None = None
        self.runtime: SubstrateEnvClientRuntime | None = None
        self.env: _ScriptedEnv | None = None
        self.model: _HandleModel | None = None
        self.recycle_task: asyncio.Task[None] | None = None
        self.recycle_gate: asyncio.Event | None = None
        self.recycle_ctx: dict[str, Any] | None = None

    def _is_open(self) -> bool:
        m = self.model
        return m is not None and not m.closed and not m.releasing and not m.released

    def _do_acquire(self, init_probe: tuple[str, Any]) -> None:
        outcome = _materialize_probe(init_probe)
        self.client.probe_queue.append((outcome, None))
        probes_before = len(self.client.probe_calls)
        phases_before = len(self.phases)
        task = Task(id=f"t-{next(self._task_seq)}", image="img", template="tmpl")
        handle = self.loop.run_until_complete(self.fleet.acquire(task))
        assert isinstance(handle.runtime, SubstrateEnvClientRuntime)
        assert self.client.probe_calls[probes_before:] == [
            (handle.sandbox_id, _INTERNAL_PROBE_TIMEOUT_S)
        ]
        assert not self.client.probe_queue
        assert self.phases[phases_before:] == [("acquire", "ok")]
        m = _HandleModel(env_id=handle.sandbox_id)
        _model_apply_initial_or_fill(m, outcome)
        self.handle = handle
        self.runtime = handle.runtime
        self.env = handle.runtime.env  # type: ignore[assignment]
        self.model = m

    @initialize(init_probe=_internal_probe_outcome_strategy(bias_suspended=True))
    def init_handle(self, init_probe: tuple[str, Any]) -> None:
        self._do_acquire(init_probe)

    @precondition(
        lambda self: self.recycle_task is None
        and (self.model is None or self.model.released)
    )
    @rule(init_probe=_internal_probe_outcome_strategy(bias_suspended=True))
    def acquire_ok(self, init_probe: tuple[str, Any]) -> None:
        self._do_acquire(init_probe)

    @precondition(lambda self: self.recycle_task is None)
    @rule(reason=st.sampled_from(("crashed", "no-capacity", None)))
    def acquire_start_error(self, reason: str | None) -> None:
        orig = SandboxStartError("start failed", status="grpc FAILED_PRECONDITION", reason=reason)
        self.driver.acquire_start_error = orig
        probes_before = len(self.client.probe_calls)
        phases_before = len(self.phases)
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(
                self.fleet.acquire(Task(id=f"f-{next(self._task_seq)}", image="img", template="tmpl"))
            )
        except BaseException as exc:
            raised = exc
        assert raised is orig
        assert type(raised) is SandboxStartError
        assert self.client.probe_calls[probes_before:] == []
        assert self.phases[phases_before:] == [("acquire", "error")]

    def _run_exec_like(
        self,
        op: str,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
        *,
        use_list: bool,
        check: bool,
        invoke: Callable[[], ExecResult],
    ) -> None:
        assert self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        calls_before = len(self.env.guest_calls)
        probe_outcome: ProbeResult | Exception | None = None

        if kind == "err":
            case: _ErrCase = payload
            orig = case.factory()
            orig_sandbox_id = getattr(orig, "sandbox_id", None)
            self.env.guest_queue.append(orig)
            if _err_triggers_probe(op, case) and not m.probe_unimplemented:
                probe_outcome = _materialize_probe(probe_spec)
                self.client.probe_queue.append((probe_outcome, None))
            raised: BaseException | None = None
            try:
                invoke()
            except BaseException as exc:
                raised = exc
            assert self.env.guest_calls[calls_before:] == [
                "start_process" if use_list else "shell"
            ]
            _assert_guest_error(
                op, case, orig, orig_sandbox_id, raised, m, self.client, probes_before, probe_outcome
            )
            return

        if kind == "local_timeout":
            self.env.guest_queue.append(TimeoutError("local exec timeout"))
            want_exit, want_timeout = None, True
        else:
            exit_code, timed_out = payload
            self.env.guest_queue.append((exit_code, timed_out))
            want_exit = None if timed_out else exit_code
            want_timeout = timed_out

        fill_expected = (not want_timeout) and want_exit == 0 and (
            not m.has_guest_reached() and not m.probe_unimplemented
        )
        if fill_expected:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))

        raised_ok: BaseException | None = None
        res: ExecResult | None = None
        try:
            res = invoke()
        except BaseException as exc:
            raised_ok = exc

        assert self.env.guest_calls[calls_before:] == ["start_process" if use_list else "shell"]
        new_probes = self.client.probe_calls[probes_before:]
        if fill_expected:
            assert new_probes == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
            assert probe_outcome is not None
            _model_apply_initial_or_fill(m, probe_outcome)
        else:
            assert new_probes == []

        if check and want_timeout:
            assert type(raised_ok) is CommandTimeoutError
        elif check and want_exit != 0:
            assert type(raised_ok) is CommandExecutionError
        else:
            assert raised_ok is None and res is not None
            assert res.exit_code == want_exit
            assert res.timed_out is want_timeout

    @precondition(lambda self: self._is_open())
    @rule(
        use_list=st.sampled_from((True, False)),
        check=st.booleans(),
        outcome=_exec_outcome_strategy(),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def call_exec_async(
        self,
        use_list: bool,
        check: bool,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
    ) -> None:
        assert self.handle is not None
        cmd: str | list[str] = ["echo", "hi"] if use_list else "echo hi"
        self._run_exec_like(
            "exec",
            outcome,
            probe_spec,
            use_list=use_list,
            check=check,
            invoke=lambda: self.loop.run_until_complete(
                self.handle.exec_async(cmd, check=check)  # type: ignore[union-attr]
            ),
        )

    @precondition(lambda self: self._is_open())
    @rule(
        script=st.sampled_from((None, "", "echo init")),
        outcome=_exec_outcome_strategy(),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def call_initialize_sync(
        self,
        script: str | None,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
    ) -> None:
        assert self.handle is not None and self.env is not None
        if not script:
            runs_before = self.runner.run_calls
            probes_before = len(self.client.probe_calls)
            calls_before = len(self.env.guest_calls)
            res = self.handle.initialize(init_script=script)
            assert res.exit_code == 0 and res.timed_out is False
            assert self.runner.run_calls == runs_before
            assert self.client.probe_calls[probes_before:] == []
            assert self.env.guest_calls[calls_before:] == []
            return
        runs_before = self.runner.run_calls
        self._run_exec_like(
            "initialize",
            outcome,
            probe_spec,
            use_list=True,
            check=False,
            invoke=lambda: self.handle.initialize(init_script=script),  # type: ignore[union-attr]
        )
        assert self.runner.run_calls == runs_before + 1

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy(), probe_spec=_internal_probe_outcome_strategy())
    def call_write_file_async(
        self, outcome: tuple[str, Any], probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(None)
            fill_expected = not m.has_guest_reached() and not m.probe_unimplemented
            probe_outcome = _materialize_probe(probe_spec) if fill_expected else None
            if probe_outcome is not None:
                self.client.probe_queue.append((probe_outcome, None))
            self.loop.run_until_complete(self.handle.write_file_async("/tmp/f", b"data"))
            if fill_expected:
                assert self.client.probe_calls[probes_before:] == [
                    (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
                ]
                assert probe_outcome is not None
                _model_apply_initial_or_fill(m, probe_outcome)
            else:
                assert self.client.probe_calls[probes_before:] == []
            return
        case: _ErrCase = payload
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probe_outcome = None
        if _err_triggers_probe("write_file", case) and not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.write_file_async("/tmp/actor/f", b"data"))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "write_file",
            case,
            orig,
            orig_sandbox_id,
            raised,
            m,
            self.client,
            probes_before,
            probe_outcome,
        )

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy(), probe_spec=_internal_probe_outcome_strategy())
    def call_read_file_bytes_async(
        self, outcome: tuple[str, Any], probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(b"payload")
            fill_expected = not m.has_guest_reached() and not m.probe_unimplemented
            probe_outcome = _materialize_probe(probe_spec) if fill_expected else None
            if probe_outcome is not None:
                self.client.probe_queue.append((probe_outcome, None))
            data = self.loop.run_until_complete(self.handle.read_file_bytes_async("/tmp/f"))
            assert data == b"payload"
            if fill_expected:
                assert self.client.probe_calls[probes_before:] == [
                    (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
                ]
                assert probe_outcome is not None
                _model_apply_initial_or_fill(m, probe_outcome)
            else:
                assert self.client.probe_calls[probes_before:] == []
            return
        case: _ErrCase = payload
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probe_outcome = None
        if _err_triggers_probe("read_file_bytes", case) and not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(
                self.handle.read_file_bytes_async("/tmp/actor/environment/file")
            )
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "read_file_bytes",
            case,
            orig,
            orig_sandbox_id,
            raised,
            m,
            self.client,
            probes_before,
            probe_outcome,
        )

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy())
    def call_check_egress_async(self, outcome: tuple[str, Any]) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(None)
            checks = self.loop.run_until_complete(self.handle.check_egress_async(["example.com"]))
            assert len(checks) == 1
            assert self.client.probe_calls[probes_before:] == []
            return
        case: _ErrCase = payload
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.check_egress_async(["example.com"]))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "check_egress", case, orig, orig_sandbox_id, raised, m, self.client, probes_before, None
        )

    @precondition(lambda self: self.handle is not None and self.model is not None)
    @rule(
        timeout=st.sampled_from(_VALID_TIMEOUTS),
        outcome=st.one_of(
            _probe_result_strategy().map(lambda r: ("result", r)),
            _reachable_probe_strategy().map(lambda r: ("result", r)),
            st.sampled_from(_IS_ALIVE_ERR_TABLE).map(lambda s: ("err", s)),
        ),
    )
    def call_is_alive_valid(
        self, timeout: float | timedelta | None, outcome: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        probes_before = len(self.client.probe_calls)
        if m.releasing or m.released or m.closed:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == []
            if m.closed and not m.releasing and not m.released:
                m.mark_lost()
            return

        kind, payload = outcome
        if kind == "result":
            res: ProbeResult = payload
            self.client.probe_queue.append((res, None))
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert type(alive) is bool
            assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
            uid_mismatch, boot_mismatch = _model_record_identity(m, res)
            want_alive = not (
                uid_mismatch
                or boot_mismatch
                or res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                or res.guest == GuestProbe.UNREACHABLE
            )
            assert alive is want_alive
            if not want_alive:
                m.mark_lost()
            return

        spec: _IsAliveErrSpec = payload
        orig = spec.factory()
        orig_id = getattr(orig, "sandbox_id", None)
        self.client.probe_queue.append((orig, None))
        if spec.expected_type is None:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
            m.mark_lost()
            return

        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
        except BaseException as exc:
            raised = exc
        assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
        assert raised is not None and type(raised) is spec.expected_type
        if spec.same_object:
            assert raised is orig
            if spec.expect_owned_id and orig_id is None:
                assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
            elif orig_id is not None:
                assert raised.sandbox_id == orig_id  # type: ignore[attr-defined]
        else:
            assert raised.__cause__ is orig
            if spec.expect_owned_id:
                assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
        if spec.check_status:
            assert raised.status == spec.expected_status  # type: ignore[attr-defined]
        # Raising is_alive_async never latches sandbox_lost or _probe_unimplemented.

    @precondition(lambda self: self.handle is not None and self.model is not None)
    @rule(bad=st.sampled_from(_INVALID_TIMEOUTS))
    def call_is_alive_invalid_timeout(self, bad: tuple[Any, type[Exception]]) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        bad_value, want_exc = bad
        probes_before = len(self.client.probe_calls)
        if m.releasing or m.released or m.closed:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=bad_value))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == []
            if m.closed and not m.releasing and not m.released:
                m.mark_lost()
            return
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.is_alive_async(timeout=bad_value))
        except BaseException as exc:
            raised = exc
        assert raised is not None and type(raised) is want_exc
        assert self.client.probe_calls[probes_before:] == []

    def _begin_recycle(self, via_fleet: bool, mode: str, paused: bool) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        want_recycle_arg = not m.sandbox_lost
        # SubstrateBackendDriver delete-swallow applies only on delete (recycle=False).
        effective_mode = "ok" if (mode == "swallow_delete_err" and want_recycle_arg) else mode
        ctx = {
            "via_fleet": via_fleet,
            "mode": effective_mode,
            "want_recycle_arg": want_recycle_arg,
            "rel_before": len(self.driver.release_calls),
            "phases_before": len(self.phases),
            "suspends_before": len(self.client.suspends),
            "deletes_before": len(self.client.deletes),
            "rel_fail_before": len(self.release_failures),
            "probes_before": len(self.client.probe_calls),
        }
        if effective_mode == "swallow_delete_err":
            self.client.delete_error = RuntimeError("delete failed")
        elif effective_mode == "raise_err":
            self.driver.raise_on_release = RuntimeError("backend release failed")

        async def _coro() -> None:
            assert self.handle is not None
            if via_fleet:
                await self.fleet.recycle(self.handle)
            else:
                await self.handle.recycle_async()

        if paused:
            gate = asyncio.Event()
            self.driver.release_gate = gate
            task = self.loop.create_task(_coro())
            self.loop.run_until_complete(_spin())
            assert not task.done()
            assert self.handle._releasing is True
            assert self.driver.release_calls[ctx["rel_before"] :] == [
                (m.env_id, want_recycle_arg)
            ]
            m.releasing = True
            self.recycle_task = task
            self.recycle_gate = gate
            self.recycle_ctx = ctx
            return

        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(_coro())
        except BaseException as exc:
            raised = exc
        self._verify_recycle_done(ctx, raised)

    def _verify_recycle_done(self, ctx: dict[str, Any], raised: BaseException | None) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        self.client.delete_error = None
        self.driver.release_gate = None
        self.driver.raise_on_release = None
        mode = ctx["mode"]
        want_recycle_arg = ctx["want_recycle_arg"]
        assert self.client.probe_calls[ctx["probes_before"] :] == []
        assert self.driver.release_calls[ctx["rel_before"] :] == [(m.env_id, want_recycle_arg)]

        want_phase = "recycle" if want_recycle_arg else "release"
        if ctx["via_fleet"]:
            want_status = "error" if mode == "raise_err" else "ok"
            assert self.phases[ctx["phases_before"] :] == [(want_phase, want_status)]
        else:
            assert self.phases[ctx["phases_before"] :] == []

        m.releasing = False
        m.closed = True
        if mode == "ok":
            assert raised is None
            m.released = True
            if want_recycle_arg:
                assert self.client.suspends[ctx["suspends_before"] :] == [m.env_id]
                assert self.client.deletes[ctx["deletes_before"] :] == []
                m.owned = True
            else:
                assert self.client.deletes[ctx["deletes_before"] :] == [m.env_id]
                assert self.client.suspends[ctx["suspends_before"] :] == []
                m.owned = False
            assert id(self.handle) not in self.fleet._fleet._active_handles
        elif mode == "swallow_delete_err":
            assert raised is None
            m.released = True
            assert self.client.deletes[ctx["deletes_before"] :] == [m.env_id]
            assert self.client.suspends[ctx["suspends_before"] :] == []
            assert len(self.release_failures) == ctx["rel_fail_before"] + 1
            m.owned = True
            assert id(self.handle) not in self.fleet._fleet._active_handles
        else:  # raise_err
            assert type(raised) is RuntimeError
            m.released = False
            m.owned = True
            assert id(self.handle) in self.fleet._fleet._active_handles

    @precondition(
        lambda self: self.model is not None
        and not self.model.releasing
        and not self.model.released
        and self.recycle_task is None
    )
    @rule(
        via_fleet=st.booleans(),
        mode=st.sampled_from(("ok", "swallow_delete_err", "raise_err")),
        paused=st.booleans(),
    )
    def start_recycle(self, via_fleet: bool, mode: str, paused: bool) -> None:
        self._begin_recycle(via_fleet=via_fleet, mode=mode, paused=paused)

    @precondition(lambda self: self.recycle_task is not None)
    @rule()
    def finish_recycle(self) -> None:
        assert self.recycle_task is not None
        assert self.recycle_gate is not None
        assert self.recycle_ctx is not None
        task = self.recycle_task
        ctx = self.recycle_ctx
        self.recycle_gate.set()
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(task)
        except BaseException as exc:
            raised = exc
        self.recycle_task = None
        self.recycle_gate = None
        self.recycle_ctx = None
        self._verify_recycle_done(ctx, raised)

    @precondition(
        lambda self: self.model is not None and (self.model.released or self.model.releasing)
    )
    @rule(via_fleet=st.booleans())
    def recycle_again_noop(self, via_fleet: bool) -> None:
        assert self.handle is not None
        rel_before = len(self.driver.release_calls)
        phases_before = len(self.phases)
        probes_before = len(self.client.probe_calls)
        if via_fleet:
            self.loop.run_until_complete(self.fleet.recycle(self.handle))
        else:
            self.loop.run_until_complete(self.handle.recycle_async())
        assert self.driver.release_calls[rel_before:] == []
        assert self.phases[phases_before:] == []
        assert self.client.probe_calls[probes_before:] == []

    @invariant()
    def state_matches_model(self) -> None:
        assert not self.client.probe_queue
        if self.handle is None or self.runtime is None or self.env is None or self.model is None:
            return
        m = self.model
        assert not m.ever_lost or m.sandbox_lost is True
        assert self.runtime._closed is m.closed
        assert self.handle._releasing is m.releasing
        assert self.handle._released is m.released
        assert self.handle._sandbox_lost is m.sandbox_lost
        assert self.runtime._probe_unimplemented is m.probe_unimplemented
        assert self.env._uid == m.uid
        assert self.env._guest_boot_id == m.boot_id
        assert self.env._guest_reached is m.env_guest_reached
        assert (self.runtime._guest_reached or self.env._guest_reached) is m.has_guest_reached()
        assert (m.env_id in self.driver._owned_actors) is m.owned
        assert not self.env.guest_queue

    def teardown(self) -> None:
        try:
            if sys.exc_info()[0] is None:
                if self.recycle_task is not None:
                    self.finish_recycle()
                if self.model is not None and not self.model.released:
                    self._begin_recycle(via_fleet=True, mode="ok", paused=False)
                self.client.delete_error = None
                self.driver.raise_on_release = None
                self.driver.release_gate = None
                self.loop.run_until_complete(self.fleet.teardown())
                assert not self.driver._owned_actors
                assert not self.client.live
                self.loop.run_until_complete(self.fleet.close_async())
        finally:
            if self.recycle_gate is not None:
                self.recycle_gate.set()
            if self.recycle_task is not None:
                self.recycle_task.cancel()
                if not self.loop.is_closed():
                    self.loop.run_until_complete(
                        asyncio.gather(self.recycle_task, return_exceptions=True)
                    )
            self.client.delete_error = None
            self.driver.raise_on_release = None
            self.driver.release_gate = None
            if not self.loop.is_closed():
                self.loop.run_until_complete(self.fleet.close_async())
                self.loop.close()


# ---------------------------------------------------------------------------
# FL-102.2: Probe deadlines, UNIMPLEMENTED suppression, and fill-probe lifecycle
# ---------------------------------------------------------------------------


def _fill_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    non_reachable = st.builds(
        ProbeResult,
        status=st.sampled_from((EnvironmentStatus.SUSPENDED, EnvironmentStatus.RUNNING)),
        crash_reason=st.just(""),
        guest=st.sampled_from(
            (GuestProbe.NOT_PROBED, GuestProbe.UNREACHABLE, GuestProbe.UNSPECIFIED)
        ),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.just(""),
    ).map(lambda r: ("result", r))
    mismatch_or_empty_reachable = st.builds(
        ProbeResult,
        status=st.just(EnvironmentStatus.RUNNING),
        crash_reason=st.just(""),
        guest=st.just(GuestProbe.REACHABLE),
        uid=st.sampled_from(("u2", "")),
        guest_boot_id=st.sampled_from(("b2", "")),
    ).map(lambda r: ("result", r))
    older_guest_reachable = st.builds(
        ProbeResult,
        status=st.just(EnvironmentStatus.RUNNING),
        crash_reason=st.just(""),
        guest=st.just(GuestProbe.REACHABLE),
        uid=st.sampled_from(("u1", "")),
        guest_boot_id=st.just(""),
    ).map(lambda r: ("result", r))
    err_part = st.sampled_from(_INTERNAL_PROBE_ERRORS).map(lambda p: ("err", p))
    return st.one_of(
        non_reachable,
        non_reachable,
        mismatch_or_empty_reachable,
        older_guest_reachable,
        _reachable_probe_strategy().map(lambda r: ("result", r)),
        err_part,
        err_part,
        st.just(("err", _INTERNAL_PROBE_ERRORS[1])),  # UNIMPLEMENTED
    )


class _FillProbeAndSuppressionMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.client, self.runner, self.driver, self.fleet, _, _ = _make_fleet(self.loop)
        self._seq = itertools.count()
        self.handle: SandboxHandle | None = None
        self.runtime: SubstrateEnvClientRuntime | None = None
        self.env: _ScriptedEnv | None = None
        self.model: _HandleModel | None = None
        self.waiters: list[tuple[str, asyncio.Task[Any]]] = []
        self.fill_gate: asyncio.Event | None = None
        self.fill_probe_call: _ProbeCall | None = None
        self.fill_outcome: ProbeResult | Exception | None = None

    def _setup_handle(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        outcome = _materialize_probe(init_probe)
        self.client.probe_queue.append((outcome, None))
        probes_before = len(self.client.probe_calls)
        if seed_uid:
            env_id = f"seeded-{next(self._seq)}"
            env = _ScriptedEnv(self.client, env_id, "ate-env")
            env._uid = "u1"
            runtime = SubstrateEnvClientRuntime(
                env_id=env_id, env=env, loop_runner=self.runner  # type: ignore[arg-type]
            )
            handle = SandboxHandle(
                sandbox_id=env_id,
                endpoint="localhost:7777",
                task=Task(id=f"ts-{env_id}", image="img", template="tmpl"),
                run_id="r",
                backend=self.driver,
                runtime=runtime,
            )
            self.loop.run_until_complete(runtime._probe_initial_async())
            m = _HandleModel(env_id=env_id, uid="u1")
        else:
            task = Task(id=f"tf-{next(self._seq)}", image="img", template="tmpl")
            handle = self.loop.run_until_complete(self.fleet.acquire(task))
            assert isinstance(handle.runtime, SubstrateEnvClientRuntime)
            runtime = handle.runtime
            env = runtime.env  # type: ignore[assignment]
            m = _HandleModel(env_id=handle.sandbox_id)

        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        uid_before = m.uid
        _model_apply_initial_or_fill(m, outcome)
        # Documented current behavior: _probe_initial_async sets runtime._guest_reached
        # even when env._uid is latched and the probe's uid does not match (or is empty).
        if (
            isinstance(outcome, ProbeResult)
            and outcome.guest == GuestProbe.REACHABLE
            and uid_before
            and outcome.uid != uid_before
        ):
            assert env._guest_reached is False
            assert env._guest_boot_id == ""
            assert runtime._guest_reached is True

        self.handle = handle
        self.runtime = runtime
        self.env = env
        self.model = m

    @initialize(
        seed_uid=st.booleans(),
        init_probe=_internal_probe_outcome_strategy(bias_suspended=True),
    )
    def init_state(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        self._setup_handle(seed_uid, init_probe)

    @precondition(lambda self: not self.waiters)
    @rule(
        seed_uid=st.booleans(),
        init_probe=_internal_probe_outcome_strategy(bias_suspended=True),
    )
    def reset_handle(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        if self.runtime is not None and not self.runtime._closed:
            self.loop.run_until_complete(self.runtime.close_async())
        self._setup_handle(seed_uid, init_probe)

    @precondition(lambda self: self.model is not None and not self.model.closed and len(self.waiters) < 4)
    @rule(
        op=st.sampled_from(("exec_str", "exec_list", "write", "read")),
        probe_spec=_fill_outcome_strategy(),
    )
    def start_fill_waiter(self, op: str, probe_spec: tuple[str, Any]) -> None:
        assert self.handle is not None and self.runtime is not None
        assert self.env is not None and self.model is not None
        m = self.model
        if op in ("exec_str", "exec_list"):
            self.env.guest_queue.append((0, False))
        elif op == "write":
            self.env.guest_queue.append(None)
        else:
            self.env.guest_queue.append(b"ok")

        async def _call() -> Any:
            assert self.handle is not None
            if op == "exec_str":
                return await self.handle.exec_async("echo ok")
            if op == "exec_list":
                return await self.handle.exec_async(["echo", "ok"])
            if op == "write":
                return await self.handle.write_file_async("/tmp/w", b"x")
            return await self.handle.read_file_bytes_async("/tmp/r")

        probes_before = len(self.client.probe_calls)
        if self.fill_gate is not None:
            # Coalesce onto the single in-flight fill probe.
            task = self.loop.create_task(_call())
            self.loop.run_until_complete(_spin())
            assert not task.done()
            assert self.client.probe_calls[probes_before:] == []
            self.waiters.append((op, task))
            state = self.runtime._fill_probes[self.loop]
            assert state.waiters == len(self.waiters)
            return

        if m.has_guest_reached() or m.probe_unimplemented:
            res = self.loop.run_until_complete(_call())
            assert self.client.probe_calls[probes_before:] == []
            self._check_waiter_result(op, res)
            return

        gate = asyncio.Event()
        outcome = _materialize_probe(probe_spec)
        self.client.probe_queue.append((outcome, gate))
        task = self.loop.create_task(_call())
        self.loop.run_until_complete(_spin())
        assert not task.done()
        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        call = self.client.active_probes[-1]
        assert not call.completed and not call.cancelled
        self.fill_gate = gate
        self.fill_probe_call = call
        self.fill_outcome = outcome
        self.waiters.append((op, task))
        assert self.runtime._fill_probes[self.loop].waiters == 1

    @staticmethod
    def _check_waiter_result(op: str, res: Any) -> None:
        if op in ("exec_str", "exec_list"):
            assert isinstance(res, ExecResult) and res.exit_code == 0 and res.timed_out is False
        elif op == "write":
            assert res is None
        else:
            assert res == b"ok"

    @precondition(lambda self: len(self.waiters) >= 1)
    @rule(idx=st.integers(min_value=0, max_value=7))
    def cancel_one_waiter(self, idx: int) -> None:
        assert self.runtime is not None and self.fill_probe_call is not None
        pos = idx % len(self.waiters)
        _, task = self.waiters.pop(pos)
        task.cancel()
        self.loop.run_until_complete(asyncio.gather(task, return_exceptions=True))
        self.loop.run_until_complete(_spin())
        assert task.cancelled()
        if self.waiters:
            assert not self.fill_probe_call.cancelled
            assert not self.fill_probe_call.completed
            assert self.loop in self.runtime._fill_probes
            assert self.runtime._fill_probes[self.loop].waiters == len(self.waiters)
            assert all(not t.done() for _, t in self.waiters)
        else:
            assert self.fill_probe_call.cancelled is True
            assert not self.fill_probe_call.completed
            assert self.loop not in self.runtime._fill_probes
            self.fill_gate = None
            self.fill_probe_call = None
            self.fill_outcome = None

    @precondition(lambda self: self.fill_gate is not None)
    @rule()
    def complete_fill_probe(self) -> None:
        assert self.runtime is not None and self.env is not None and self.model is not None
        assert self.fill_gate is not None and self.fill_probe_call is not None
        assert self.fill_outcome is not None
        m = self.model
        uid_before = m.uid
        boot_before = m.boot_id
        lost_before = self.handle._sandbox_lost  # type: ignore[union-attr]
        self.fill_gate.set()
        results = self.loop.run_until_complete(asyncio.gather(*(t for _, t in self.waiters)))
        for (op, _), res in zip(self.waiters, results):
            self._check_waiter_result(op, res)
        assert self.fill_probe_call.completed is True
        assert not self.fill_probe_call.cancelled
        assert self.loop not in self.runtime._fill_probes
        outcome = self.fill_outcome
        _model_apply_initial_or_fill(m, outcome)
        if (
            isinstance(outcome, ProbeResult)
            and outcome.guest == GuestProbe.REACHABLE
            and uid_before
            and outcome.uid != uid_before
        ):
            assert self.env._guest_reached is False
            if not boot_before:
                assert self.env._guest_boot_id == ""
            assert self.runtime._guest_reached is True
        assert self.handle._sandbox_lost is lost_before  # type: ignore[union-attr]
        self.waiters.clear()
        self.fill_gate = None
        self.fill_probe_call = None
        self.fill_outcome = None

    @precondition(lambda self: self.model is not None and not self.model.closed)
    @rule(
        kind=st.sampled_from(
            ("exec_str_nz", "exec_list_nz", "exec_str_to", "exec_list_to", "egress_ok", "init_none")
        )
    )
    def non_eligible_call(self, kind: str) -> None:
        assert self.handle is not None and self.env is not None
        probes_before = len(self.client.probe_calls)
        if kind == "init_none":
            res = self.handle.initialize(None)
            assert res.exit_code == 0
            assert self.client.probe_calls[probes_before:] == []
            return
        if kind == "egress_ok":
            self.env.guest_queue.append(None)
            self.loop.run_until_complete(self.handle.check_egress_async(["example.com"]))
        elif kind == "exec_str_nz":
            self.env.guest_queue.append((1, False))
            res = self.loop.run_until_complete(self.handle.exec_async("false", check=False))
            assert res.exit_code == 1
        elif kind == "exec_list_nz":
            self.env.guest_queue.append((2, False))
            res = self.loop.run_until_complete(self.handle.exec_async(["false"], check=False))
            assert res.exit_code == 2
        elif kind == "exec_str_to":
            self.env.guest_queue.append((137, True))
            res = self.loop.run_until_complete(self.handle.exec_async("sleep 9", check=False))
            assert res.timed_out is True
        else:
            self.env.guest_queue.append((137, True))
            res = self.loop.run_until_complete(self.handle.exec_async(["sleep", "9"], check=False))
            assert res.timed_out is True
        assert self.client.probe_calls[probes_before:] == []

    @precondition(lambda self: self.model is not None and not self.model.closed and not self.waiters)
    @rule(exit_zero=st.booleans(), probe_spec=_fill_outcome_strategy())
    def sync_initialize_with_script(
        self, exit_zero: bool, probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        self.env.guest_queue.append((0 if exit_zero else 1, False))
        probes_before = len(self.client.probe_calls)
        runs_before = self.runner.run_calls
        fill_expected = exit_zero and not m.has_guest_reached() and not m.probe_unimplemented
        outcome = _materialize_probe(probe_spec) if fill_expected else None
        if outcome is not None:
            self.client.probe_queue.append((outcome, None))
        res = self.handle.initialize("echo init")
        assert self.runner.run_calls == runs_before + 1
        assert res.exit_code == (0 if exit_zero else 1)
        if fill_expected:
            assert self.client.probe_calls[probes_before:] == [
                (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
            ]
            assert outcome is not None
            _model_apply_initial_or_fill(m, outcome)
        else:
            assert self.client.probe_calls[probes_before:] == []

    @precondition(lambda self: self.model is not None and not self.model.closed and not self.waiters)
    @rule(
        site=st.sampled_from(("loss_unavail", "loss_proc_lost", "crash_start")),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def trigger_loss_or_crash_probe(self, site: str, probe_spec: tuple[str, Any]) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        if site == "loss_unavail":
            case = _ErrCase(
                "u", lambda: SandboxUnavailableError("down", status="grpc UNAVAILABLE"), is_unavailable=True
            )
        elif site == "loss_proc_lost":
            case = _ErrCase("p", lambda: ProcessLostError("lost"), is_process_lost=True)
        else:
            case = _ErrCase(
                "c",
                lambda: SandboxStartError("crashed", status="grpc FAILED_PRECONDITION", reason="crashed"),
                is_start_error=True,
                start_reason="crashed",
            )
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probes_before = len(self.client.probe_calls)
        probe_outcome = None
        if not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.exec_async("echo x"))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "exec", case, orig, orig_sandbox_id, raised, m, self.client, probes_before, probe_outcome
        )

    @precondition(lambda self: self.model is not None and not self.waiters)
    @rule(probe_spec=_internal_probe_outcome_strategy())
    def probe_initial_direct(self, probe_spec: tuple[str, Any]) -> None:
        assert self.runtime is not None and self.model is not None
        m = self.model
        probes_before = len(self.client.probe_calls)
        if m.closed or m.probe_unimplemented:
            self.loop.run_until_complete(self.runtime._probe_initial_async())
            assert self.client.probe_calls[probes_before:] == []
            return
        outcome = _materialize_probe(probe_spec)
        self.client.probe_queue.append((outcome, None))
        self.loop.run_until_complete(self.runtime._probe_initial_async())
        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        _model_apply_initial_or_fill(m, outcome)

    @precondition(lambda self: self.model is not None and not self.model.closed and not self.waiters)
    @rule(
        timeout=st.sampled_from(_VALID_TIMEOUTS),
        probe_spec=st.one_of(
            _reachable_probe_strategy().map(lambda r: ("result", r)),
            _probe_result_strategy().map(lambda r: ("result", r)),
            st.just(("unimpl", None)),
            st.just(("nf", None)),
        ),
    )
    def explicit_is_alive(
        self, timeout: float | timedelta | None, probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        probes_before = len(self.client.probe_calls)
        kind, payload = probe_spec
        if kind == "unimpl":
            orig = RpcError("unimpl", grpc.StatusCode.UNIMPLEMENTED)
            self.client.probe_queue.append((orig, None))
            raised: BaseException | None = None
            try:
                self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            except BaseException as exc:
                raised = exc
            assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
            assert type(raised) is SandboxProtocolError
            assert raised.__cause__ is orig
            # Explicit is_alive_async never sets _probe_unimplemented or sandbox_lost.
            return
        if kind == "nf":
            self.client.probe_queue.append((NotFoundError("gone"), None))
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
            m.mark_lost()
            return
        res: ProbeResult = payload
        self.client.probe_queue.append((res, None))
        alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
        assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
        uid_mismatch, boot_mismatch = _model_record_identity(m, res)
        want_alive = not (
            uid_mismatch
            or boot_mismatch
            or res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
            or res.guest == GuestProbe.UNREACHABLE
        )
        assert alive is want_alive
        if not want_alive:
            m.mark_lost()

    @precondition(lambda self: self.model is not None and not self.model.closed and not self.waiters)
    @rule(bad=st.sampled_from(_INVALID_TIMEOUTS))
    def close_runtime_and_check_probes(self, bad: tuple[Any, type[Exception]]) -> None:
        assert self.runtime is not None and self.model is not None
        self.loop.run_until_complete(self.runtime.close_async())
        self.model.closed = True
        probes_before = len(self.client.probe_calls)
        assert self.loop.run_until_complete(self.runtime.is_alive_async(timeout=bad[0])) is False
        self.loop.run_until_complete(self.runtime._probe_initial_async())
        self.loop.run_until_complete(self.runtime._maybe_fill_boot_id_async())
        assert (
            self.loop.run_until_complete(
                self.runtime._probe_lost_async(SandboxUnavailableError("down"))
            )
            is None
        )
        crashed = self.loop.run_until_complete(
            self.runtime._crashed_lost_error_async(SandboxStartError("c", reason="crashed"))
        )
        assert crashed.reason == "crashed" and crashed.crash_reason == ""
        assert self.client.probe_calls[probes_before:] == []

    @invariant()
    def state_matches_model(self) -> None:
        assert not self.client.probe_queue
        if self.runtime is None or self.env is None or self.model is None or self.handle is None:
            return
        m = self.model
        assert self.runtime._closed is m.closed
        assert self.runtime._probe_unimplemented is m.probe_unimplemented
        assert self.handle._sandbox_lost is m.sandbox_lost
        assert self.env._uid == m.uid
        assert self.env._guest_boot_id == m.boot_id
        assert self.env._guest_reached is m.env_guest_reached
        assert (self.runtime._guest_reached or self.env._guest_reached) is m.has_guest_reached()
        assert not self.env.guest_queue

    def teardown(self) -> None:
        try:
            if self.fill_gate is not None:
                self.fill_gate.set()
            if self.waiters:
                for _, t in self.waiters:
                    t.cancel()
                if not self.loop.is_closed():
                    self.loop.run_until_complete(
                        asyncio.gather(*(t for _, t in self.waiters), return_exceptions=True)
                    )
                self.waiters.clear()
        finally:
            if not self.loop.is_closed():
                self.loop.run_until_complete(self.fleet.close_async())
                self.loop.close()


def test_fl102_prop_handle_liveness_and_recycle() -> None:
    """FL-102.1: error conversion, is_alive_async, and sticky delete-vs-recycle."""
    before = set(threading.enumerate())
    run_state_machine_as_test(
        _HandleLivenessMachine,
        settings=settings(max_examples=250, stateful_step_count=18, deadline=None),
    )
    leaked = [t.name for t in threading.enumerate() if t not in before]
    assert not leaked, f"leaked threads: {leaked}"


def test_fl102_prop_fill_probe_and_suppression() -> None:
    """FL-102.2: 10 s internal probe deadlines, UNIMPLEMENTED suppression, and fill probes."""
    before = set(threading.enumerate())
    run_state_machine_as_test(
        _FillProbeAndSuppressionMachine,
        settings=settings(max_examples=250, stateful_step_count=18, deadline=None),
    )
    leaked = [t.name for t in threading.enumerate() if t not in before]
    assert not leaked, f"leaked threads: {leaked}"
