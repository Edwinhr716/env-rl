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

"""Tests for ProbeEnvironment, Env.is_alive, SandboxLostError, and lost_sandbox_error.

Covers AE-28, AE-29, AE-33 (function behavior), and FL-88.
"""

from __future__ import annotations

import asyncio
import pickle
from datetime import timedelta

import grpc
import pytest

import ate_env_rl
from ate_env_rl import (
    EnvironmentStatus,
    FailedPreconditionError,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProbeResult,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl import errors as errors_mod
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.runtime.substrate_env_client import lost_sandbox_error

# ---------------------------------------------------------------------------
# AE-28: Client.probe and Env.probe
# ---------------------------------------------------------------------------


async def test_ae28_probe_result(fake_stack):
    """AE-28: Client.probe and Env.probe return status, crash_reason, guest, uid, and guest_boot_id."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("p1")
    key = ("ate-env", "p1")
    want_uid = server.env_uids[key]
    want_boot = server.guest_boot_ids[key]

    res_client = await client.probe("p1")
    res_env = await env.probe()
    assert res_client == res_env
    assert res_env == ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.REACHABLE,
        uid=want_uid,
        guest_boot_id=want_boot,
    )
    assert isinstance(hash(res_env), int)

    # Crashed environment returns crash_reason and NOT_PROBED with empty guest_boot_id.
    server.crash("p1", "restore failed: oom")
    crashed = await env.probe()
    assert crashed == ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="restore failed: oom",
        guest=GuestProbe.NOT_PROBED,
        uid=want_uid,
        guest_boot_id="",
    )

    # Explicit atespace targets that atespace.
    env_other = await client.create("p1", atespace="team-a")
    other_key = ("team-a", "p1")
    other_res = await env_other.probe()
    assert other_res.uid == server.env_uids[other_key]
    assert other_res.uid != want_uid
    assert await client.probe("p1", atespace="team-a") == other_res

    # Missing environment raises NotFoundError; missing id raises InvalidArgumentError.
    with pytest.raises(NotFoundError):
        await client.probe("absent")
    with pytest.raises(InvalidArgumentError):
        await client.probe("")


async def test_ae28_probe_timeout(fake_stack):
    """AE-28: probe accepts optional timeout (seconds or timedelta) checked like check_egress (EG-46)."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("p-timeout")

    await client.probe("p-timeout")
    await env.probe(timeout=20)
    await env.probe(15)
    await client.probe("p-timeout", timeout=timedelta(seconds=30))
    await env.probe(timeout=timedelta(seconds=12))

    none_dl, s20, s15, td30, td12 = server.probe_deadlines
    assert none_dl is None
    assert 15 < s20 < 21
    assert 10 < s15 < 16
    assert 25 < td30 < 31
    assert 7 < td12 < 13

    bad_values = [
        ("5", TypeError),
        (True, TypeError),
        (-1, ValueError),
        (float("nan"), ValueError),
        (timedelta(seconds=-1), ValueError),
    ]
    calls_before = server.probe_calls
    for bad, exc_type in bad_values:
        with pytest.raises(exc_type, match="timeout"):
            await client.probe("p-timeout", timeout=bad)
        with pytest.raises(exc_type, match="timeout"):
            await env.probe(timeout=bad)
    assert server.probe_calls == calls_before


async def test_ae28_probe_unimplemented(fake_stack):
    """AE-28: a server without ProbeEnvironment raises RpcError with code UNIMPLEMENTED."""
    client, fakes = fake_stack
    fakes.environments.probe_unimplemented = True
    env = client.env("p-old")

    with pytest.raises(RpcError) as excinfo:
        await client.probe("p-old")
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED

    with pytest.raises(RpcError) as excinfo:
        await env.probe()
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED


# ---------------------------------------------------------------------------
# AE-29: Env identity tracking and Env.is_alive
# ---------------------------------------------------------------------------


async def test_ae29_is_alive_states(fake_stack):
    """AE-29: is_alive answers False for CRASHED, DELETING, NotFound, UNREACHABLE; True otherwise."""
    client, fakes = fake_stack
    server = fakes.environments

    alive_cases = [
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_REACHABLE),
        (env_pb2.ENVIRONMENT_STATUS_RESUMING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_SUSPENDING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_SUSPENDED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_PAUSED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_UNSPECIFIED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_UNSPECIFIED),
    ]
    for i, (st, guest) in enumerate(alive_cases):
        env = await client.create(f"alive-{i}")
        key = ("ate-env", f"alive-{i}")
        server.environments[key].status = st
        server.probe_guest[key] = guest
        assert await env.is_alive() is True

    dead_cases = [
        (env_pb2.ENVIRONMENT_STATUS_CRASHED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_DELETING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_UNREACHABLE),
    ]
    for i, (st, guest) in enumerate(dead_cases):
        env = await client.create(f"dead-{i}")
        key = ("ate-env", f"dead-{i}")
        server.environments[key].status = st
        server.probe_guest[key] = guest
        assert await env.is_alive() is False

    # NotFound answers False.
    missing = client.env("does-not-exist")
    assert await missing.is_alive() is False

    # Valid explicit timeout (seconds or timedelta) reaches the gRPC deadline.
    env_dl = await client.create("alive-deadline")
    server.probe_deadlines.clear()
    assert await env_dl.is_alive(timeout=22.0) is True
    assert await env_dl.is_alive(timedelta(seconds=33)) is True
    dl_sec, dl_td = server.probe_deadlines
    assert 17 < dl_sec < 23
    assert 28 < dl_td < 34


async def test_ae29_is_alive_identity(fake_stack):
    """AE-29: is_alive tracks first non-empty uid and guest_boot_id, ignores empty, and is concurrency-safe."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ident-1")
    key = ("ate-env", "ident-1")

    # Initial probe while suspended records uid only (guest_boot_id is empty).
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await env.is_alive() is True

    # Empty uid on a RUNNING probe while uid is kept must NOT latch guest_boot_id (AE-29).
    saved_uid = server.env_uids[key]
    saved_boot = server.guest_boot_ids[key]
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    server.env_uids[key] = ""
    server.guest_boot_ids[key] = "cccccccccccccccccccccccccccccccc"
    assert await env.is_alive() is True

    # Running probe with matching uid now latches saved_boot (not "cccc...").
    server.env_uids[key] = saved_uid
    server.guest_boot_ids[key] = saved_boot
    assert await env.is_alive() is True
    server.guest_boot_ids[key] = "cccccccccccccccccccccccccccccccc"
    assert await env.is_alive() is False
    server.guest_boot_ids[key] = saved_boot

    # Empty uid or empty guest_boot_id on either side is not compared.
    server.env_uids[key] = ""
    assert await env.is_alive() is True
    server.env_uids[key] = saved_uid
    server.guest_boot_ids[key] = ""
    assert await env.is_alive() is True
    server.guest_boot_ids[key] = saved_boot

    # Concurrent calls on one Env stay consistent (both seeded and cold-start).
    results = await asyncio.gather(*(env.is_alive() for _ in range(10)))
    assert all(results)

    cold_env = await client.create("ident-cold-concurrent")
    cold_results = await asyncio.gather(
        cold_env.probe(),
        *(cold_env.is_alive() for _ in range(8)),
    )
    assert cold_results[0].uid == server.env_uids[("ate-env", "ident-cold-concurrent")]
    assert all(cold_results[1:])

    # Cold boot changes guest_boot_id -> is_alive is False.
    server.guest_boot_ids[key] = "ffffffffffffffffffffffffffffffff"
    assert await env.is_alive() is False

    # Restoring boot ID but changing UID (delete + recreate) -> is_alive is False.
    server.guest_boot_ids[key] = saved_boot
    await client.delete("ident-1")
    await client.create("ident-1")
    server.guest_boot_ids[key] = saved_boot
    assert server.env_uids[key] != saved_uid
    assert await env.is_alive() is False

    # Replacement after SUSPENDED: initial SUSPENDED probe records uid only
    # (empty guest_boot_id); a RUNNING probe on a replacement sandbox returns
    # False and must NOT record the replacement's guest_boot_id.
    env_susp = await client.create("ident-repl-after-suspend")
    susp_key = ("ate-env", "ident-repl-after-suspend")
    orig_susp_uid = server.env_uids[susp_key]
    orig_susp_boot = server.guest_boot_ids[susp_key]
    server.environments[susp_key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await env_susp.is_alive() is True

    await client.delete("ident-repl-after-suspend")
    await client.create("ident-repl-after-suspend")
    repl_boot = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    server.guest_boot_ids[susp_key] = repl_boot
    assert server.env_uids[susp_key] != orig_susp_uid
    assert await env_susp.is_alive() is False

    # Original uid with orig_susp_boot still succeeds (repl_boot was not recorded),
    # and now records orig_susp_boot so repl_boot mismatches afterward.
    server.env_uids[susp_key] = orig_susp_uid
    server.guest_boot_ids[susp_key] = orig_susp_boot
    assert await env_susp.is_alive() is True
    server.guest_boot_ids[susp_key] = repl_boot
    assert await env_susp.is_alive() is False


async def test_ae29_probe_records_identity(fake_stack):
    """AE-29: Env.probe records the first non-empty uid and guest_boot_id for subsequent is_alive."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("probe-rec")
    key = ("ate-env", "probe-rec")

    # Empty initial identity leaves both unset.
    orig_uid = server.env_uids[key]
    orig_boot = server.guest_boot_ids[key]
    server.env_uids[key] = ""
    server.guest_boot_ids[key] = ""
    await env.probe()

    # First non-empty uid and boot ID are recorded by probe().
    server.env_uids[key] = orig_uid
    server.guest_boot_ids[key] = orig_boot
    first = await env.probe()
    assert first.uid == orig_uid and first.guest_boot_id == orig_boot

    # Later probe with a different boot ID does NOT overwrite the kept boot ID.
    server.guest_boot_ids[key] = "99999999999999999999999999999999"
    second = await env.probe()
    assert second.guest_boot_id == "99999999999999999999999999999999"
    assert await env.is_alive() is False

    # Same for uid: once kept, a different uid fails is_alive even if probe() saw it first.
    env2 = await client.create("probe-rec-uid")
    key2 = ("ate-env", "probe-rec-uid")
    await env2.probe()
    server.env_uids[key2] = "uid-replaced"
    await env2.probe()
    assert await env2.is_alive() is False


async def test_ae29_is_alive_probe_error_raises(fake_stack):
    """AE-29: probe failures other than NotFound are raised by is_alive and never answered as False."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("err-env")

    for code, exc_type in (
        (grpc.StatusCode.UNAVAILABLE, RpcError),
        (grpc.StatusCode.DEADLINE_EXCEEDED, RpcError),
        (grpc.StatusCode.UNIMPLEMENTED, RpcError),
        (grpc.StatusCode.INTERNAL, RpcError),
        (grpc.StatusCode.PERMISSION_DENIED, PermissionDeniedError),
        (grpc.StatusCode.INVALID_ARGUMENT, InvalidArgumentError),
    ):
        server.probe_fail = (code, f"injected {code.name}")
        with pytest.raises(exc_type):
            await env.is_alive()

    server.probe_fail = None
    with pytest.raises(ValueError, match="timeout"):
        await env.is_alive(timeout=-1)
    with pytest.raises(TypeError, match="timeout"):
        await env.is_alive(timeout="bad")


# ---------------------------------------------------------------------------
# FL-88: SandboxLostError
# ---------------------------------------------------------------------------


def test_fl88_sandbox_lost_error_fields():
    """FL-88: SandboxLostError subclasses SandboxUnavailableError with retryable=True, reason, crash_reason, status."""
    assert issubclass(SandboxLostError, SandboxUnavailableError)
    assert issubclass(SandboxLostError, InfrastructureError)

    for reason in ("crashed", "deleted", "unreachable", "replaced", "restarted"):
        err = SandboxLostError(
            f"sandbox lost: {reason}",
            sandbox_id="sb-1",
            status="grpc UNAVAILABLE",
            reason=reason,
            crash_reason="oom" if reason == "crashed" else "",
        )
        assert err.retryable is True
        assert err.sandbox_id == "sb-1"
        assert err.status == "grpc UNAVAILABLE"
        assert err.reason == reason
        assert err.crash_reason == ("oom" if reason == "crashed" else "")
        assert str(err) == f"sandbox lost: {reason}"

    minimal = SandboxLostError("lost", reason="deleted")
    assert minimal.retryable is True
    assert minimal.status is None
    assert minimal.sandbox_id is None
    assert minimal.crash_reason == ""


def test_fl88_sandbox_lost_error_pickles():
    """FL-88: SandboxLostError survives a pickle round trip with all fields."""
    err = SandboxLostError(
        "sandbox sb-9 crashed: oom",
        sandbox_id="sb-9",
        status="grpc UNAVAILABLE",
        retryable=False,
        reason="crashed",
        crash_reason="oom",
    )
    for proto in range(pickle.HIGHEST_PROTOCOL + 1):
        roundtripped = pickle.loads(pickle.dumps(err, protocol=proto))
        assert type(roundtripped) is SandboxLostError
        assert str(roundtripped) == str(err)
        assert roundtripped.sandbox_id == "sb-9"
        assert roundtripped.status == "grpc UNAVAILABLE"
        assert roundtripped.retryable is False
        assert roundtripped.reason == "crashed"
        assert roundtripped.crash_reason == "oom"


def test_fl88_sandbox_lost_error_exports():
    """FL-88: ate_env_rl and ate_env_rl.errors export SandboxLostError."""
    assert "SandboxLostError" in ate_env_rl.__all__
    assert "SandboxLostError" in errors_mod.__all__
    assert ate_env_rl.SandboxLostError is SandboxLostError
    assert errors_mod.SandboxLostError is SandboxLostError


# ---------------------------------------------------------------------------
# AE-33: async lost_sandbox_error(env, cause=None, timeout=10.0)
# ---------------------------------------------------------------------------


async def test_ae33_lost_sandbox_error_by_reason(fake_stack):
    """AE-33: lost_sandbox_error returns SandboxLostError for each FL-92 reason."""
    client, fakes = fake_stack
    server = fakes.environments

    # crashed (with crash_reason)
    env_crashed = await client.create("ae33-crashed")
    server.crash("ae33-crashed", "exit code 137")
    err = await lost_sandbox_error(env_crashed)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-crashed"
    assert err.reason == "crashed"
    assert err.crash_reason == "exit code 137"
    assert err.status is None
    assert err.retryable is True

    # deleted via DELETING status
    env_deleting = await client.create("ae33-deleting")
    server.environments[("ate-env", "ae33-deleting")].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    err = await lost_sandbox_error(env_deleting)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-deleting"
    assert err.reason == "deleted"
    assert err.crash_reason == ""

    # deleted via NotFound
    env_gone = client.env("ae33-gone")
    err = await lost_sandbox_error(env_gone)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-gone"
    assert err.reason == "deleted"
    assert err.crash_reason == ""

    # unreachable (RUNNING + GUEST_PROBE_UNREACHABLE)
    env_unreach = await client.create("ae33-unreach")
    server.probe_guest[("ate-env", "ae33-unreach")] = env_pb2.GUEST_PROBE_UNREACHABLE
    err = await lost_sandbox_error(env_unreach)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-unreach"
    assert err.reason == "unreachable"
    assert err.crash_reason == ""

    # replaced (uid changed from kept identity), including when the replacement
    # actor is CRASHED or DELETING: reports "replaced" with empty crash_reason.
    env_rep = await client.create("ae33-replaced")
    await env_rep.probe()
    await client.delete("ae33-replaced")
    await client.create("ae33-replaced")
    err = await lost_sandbox_error(env_rep)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-replaced"
    assert err.reason == "replaced"
    assert err.crash_reason == ""

    server.crash("ae33-replaced", "replacement actor crashed")
    err_rep_crashed = await lost_sandbox_error(env_rep)
    assert isinstance(err_rep_crashed, SandboxLostError)
    assert err_rep_crashed.reason == "replaced"
    assert err_rep_crashed.crash_reason == ""

    server.environments[("ate-env", "ae33-replaced")].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    err_rep_deleting = await lost_sandbox_error(env_rep)
    assert isinstance(err_rep_deleting, SandboxLostError)
    assert err_rep_deleting.reason == "replaced"
    assert err_rep_deleting.crash_reason == ""

    # restarted (guest_boot_id changed from kept identity, same uid)
    env_rst = await client.create("ae33-restarted")
    await env_rst.probe()
    server.guest_boot_ids[("ate-env", "ae33-restarted")] = "deadbeefdeadbeefdeadbeefdeadbeef"
    err = await lost_sandbox_error(env_rst)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-restarted"
    assert err.reason == "restarted"
    assert err.crash_reason == ""

    # Precedence pairs from FL-92: CRASHED over restarted, DELETING over restarted,
    # and restarted over unreachable.
    env_prio = await client.create("ae33-prio")
    prio_key = ("ate-env", "ae33-prio")
    first_prio = await env_prio.probe()
    new_boot = "11112222333344445555666677778888"

    async def _probe_with(
        status: EnvironmentStatus,
        guest: GuestProbe,
        *,
        crash_reason: str = "",
        boot_id: str = new_boot,
    ) -> ProbeResult:
        return ProbeResult(
            status=status,
            crash_reason=crash_reason,
            guest=guest,
            uid=first_prio.uid,
            guest_boot_id=boot_id,
        )

    orig_probe = env_prio.probe
    try:
        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.CRASHED,
            GuestProbe.NOT_PROBED,
            crash_reason="oom killed",
        )
        err_crashed_over_rst = await lost_sandbox_error(env_prio)
        assert isinstance(err_crashed_over_rst, SandboxLostError)
        assert err_crashed_over_rst.reason == "crashed"
        assert err_crashed_over_rst.crash_reason == "oom killed"

        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.DELETING,
            GuestProbe.NOT_PROBED,
        )
        err_del_over_rst = await lost_sandbox_error(env_prio)
        assert isinstance(err_del_over_rst, SandboxLostError)
        assert err_del_over_rst.reason == "deleted"
        assert err_del_over_rst.crash_reason == ""

        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.RUNNING,
            GuestProbe.UNREACHABLE,
        )
        err_rst_over_unreach = await lost_sandbox_error(env_prio)
        assert isinstance(err_rst_over_unreach, SandboxLostError)
        assert err_rst_over_unreach.reason == "restarted"
        assert err_rst_over_unreach.crash_reason == ""
    finally:
        env_prio.probe = orig_probe  # type: ignore[method-assign]
        assert server.env_uids[prio_key] == first_prio.uid

    # Default timeout is 10.0 s, and explicit non-default timeout is forwarded.
    assert any(dl is not None and 5 < dl <= 10.5 for dl in server.probe_deadlines)
    server.probe_deadlines.clear()
    await lost_sandbox_error(env_rst, timeout=25.0)
    await lost_sandbox_error(env_rst, timeout=timedelta(seconds=35))
    dl_sec, dl_td = server.probe_deadlines
    assert 20 < dl_sec < 26
    assert 30 < dl_td < 36


async def test_ae33_returns_none_when_alive_or_probe_fails(fake_stack):
    """AE-33: lost_sandbox_error returns None when the sandbox is alive or when the probe fails."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ae33-alive")
    assert await lost_sandbox_error(env) is None

    # Suspended and paused are alive.
    key = ("ate-env", "ae33-alive")
    for st in (
        env_pb2.ENVIRONMENT_STATUS_SUSPENDED,
        env_pb2.ENVIRONMENT_STATUS_PAUSED,
        env_pb2.ENVIRONMENT_STATUS_RESUMING,
        env_pb2.ENVIRONMENT_STATUS_SUSPENDING,
        env_pb2.ENVIRONMENT_STATUS_UNSPECIFIED,
    ):
        server.environments[key].status = st
        assert await lost_sandbox_error(env) is None

    # Transient probe failures return None (AE-33).
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    for code in (
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INTERNAL,
    ):
        server.probe_fail = (code, f"fail {code.name}")
        assert await lost_sandbox_error(env) is None
    server.probe_fail = None

    # Local TimeoutError and asyncio.TimeoutError also return None (AE-33).
    orig_probe = env.probe

    for exc in (TimeoutError("local probe timeout"), asyncio.TimeoutError("async probe timeout")):

        async def _raise_timeout(timeout=None, _exc=exc):
            raise _exc

        env.probe = _raise_timeout  # type: ignore[method-assign]
        try:
            assert await lost_sandbox_error(env) is None
        finally:
            env.probe = orig_probe  # type: ignore[method-assign]


async def test_ae33_permanent_probe_error_is_raised(fake_stack):
    """AE-33: permanent client errors from the probe are raised unchanged."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("ae33-perm-err")

    cases = [
        (grpc.StatusCode.PERMISSION_DENIED, PermissionDeniedError),
        (grpc.StatusCode.FAILED_PRECONDITION, FailedPreconditionError),
        (grpc.StatusCode.INVALID_ARGUMENT, InvalidArgumentError),
    ]
    for code, exc_type in cases:
        server.probe_fail = (code, f"permanent {code.name}")
        with pytest.raises(exc_type):
            await lost_sandbox_error(env)

    server.probe_fail = (grpc.StatusCode.UNAUTHENTICATED, "bad token")
    with pytest.raises(RpcError) as excinfo:
        await lost_sandbox_error(env)
    assert excinfo.value.code == grpc.StatusCode.UNAUTHENTICATED
    server.probe_fail = None


async def test_ae33_unimplemented_and_cancel_are_raised(fake_stack):
    """AE-33: UNIMPLEMENTED, task cancellation, and bad timeout values are raised."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("ae33-raise")

    # Bad timeout is raised before any RPC.
    calls_before = server.probe_calls
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=-1.0)
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=float("nan"))
    with pytest.raises(TypeError, match="timeout"):
        await lost_sandbox_error(env, timeout="10")
    assert server.probe_calls == calls_before

    # UNIMPLEMENTED raises client's RpcError.
    server.probe_unimplemented = True
    with pytest.raises(RpcError) as excinfo:
        await lost_sandbox_error(env)
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED
    server.probe_unimplemented = False

    # Task cancellation raises asyncio.CancelledError.
    server.probe_delay_s = 5.0
    task = asyncio.create_task(lost_sandbox_error(env, timeout=10.0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    server.probe_delay_s = 0.0


async def test_ae33_copies_status_of_cause(fake_stack):
    """AE-33: lost_sandbox_error copies cause.status when cause is an InfrastructureError."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ae33-cause")
    server.crash("ae33-cause", "oom")

    infra = SandboxUnavailableError("conn reset", sandbox_id="ae33-cause", status="grpc UNAVAILABLE")
    err = await lost_sandbox_error(env, cause=infra)
    assert isinstance(err, SandboxLostError)
    assert err.status == "grpc UNAVAILABLE"
    assert err.reason == "crashed"
    assert err.crash_reason == "oom"

    start_err = SandboxStartError(
        "crashed while waking",
        sandbox_id="ae33-cause",
        status="grpc FAILED_PRECONDITION",
        reason="crashed",
    )
    err2 = await lost_sandbox_error(env, cause=start_err)
    assert isinstance(err2, SandboxLostError)
    assert err2.status == "grpc FAILED_PRECONDITION"

    # Non-InfrastructureError cause leaves status as None.
    err3 = await lost_sandbox_error(env, cause=RuntimeError("other"))
    assert isinstance(err3, SandboxLostError)
    assert err3.status is None

    # Also copies status on NotFound -> deleted.
    missing = client.env("ae33-cause-gone")
    err4 = await lost_sandbox_error(missing, cause=infra)
    assert isinstance(err4, SandboxLostError)
    assert err4.reason == "deleted"
    assert err4.status == "grpc UNAVAILABLE"
