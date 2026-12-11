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

"""Fleet environment time-to-live tests (FL-36 through FL-48)."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import pathlib
import random
import subprocess
import sys
import textwrap
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc
import grpc.aio
import pytest

import ate_env_rl.backend._ttl as _ttl_mod
from ate_env_rl import FleetConfig, SandboxFleet, Task
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import (
    RENEWAL_CALL_TIMEOUT_S,
    RENEWAL_MAX_BACKOFF_S,
    SubstrateBackendDriver,
)
from ate_env_rl.client import DEFAULT_ATESPACE, Client
from ate_env_rl.config import MIN_TIME_TO_LIVE_S, ValidationError
from ate_env_rl.errors import (
    FailedPreconditionError,
    InfrastructureError,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxStartError,
)
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    EnvironmentInfo,
    EnvironmentStatus,
    HttpsRule,
    PlacementDomain,
    RawSandboxInstance,
    ServerInfo,
    Template,
)

from .fakes import FakeEnvironmentService

IMG = "docker.io/library/python@sha256:" + "d" * 64
IMG2 = "docker.io/library/python@sha256:" + "e" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
DENY_ALL = EgressPolicy()


class _FakeClock:
    """Thread-safe controllable monotonic clock for deterministic renewal tests."""

    def __init__(self, initial: float = 1000.0) -> None:
        self._lock = threading.Lock()
        self._now = initial
        self._targets: list[Any] = []

    def attach(self, target: Any) -> Any:
        ttl = getattr(target, "_ttl", target)
        with self._lock:
            self._targets.append(ttl)
        return target

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, delta: float) -> float:
        with self._lock:
            self._now += delta
            targets = list(self._targets)
            val = self._now
        for ttl in targets:
            ttl.wake_nowait()
        return val

    def set(self, value: float) -> None:
        with self._lock:
            self._now = value
            targets = list(self._targets)
        for ttl in targets:
            ttl.wake_nowait()


class _FakeEnvHandle:
    def __init__(self, env_id: str, client: _FakeTtlClient) -> None:
        self.id = env_id
        self._client = client

    async def info(self) -> EnvironmentInfo:
        return await self._client.get(self.id)

    async def wait_for_ready(self, timeout: float = 180.0) -> None:
        return None


class _FakeTtlClient:
    """Deterministic in-memory Client double for renewal/error/concurrency tests."""

    def __init__(
        self,
        *,
        environment_store: bool = True,
        unimplemented_server_info: bool = False,
        clock: _FakeClock | None = None,
    ) -> None:
        self.endpoint = "127.0.0.1:7777"
        self.environment_store = environment_store
        self.unimplemented_server_info = unimplemented_server_info
        self.clock = clock or _FakeClock()
        self.server_info_calls = 0
        self.preflight_fail = False
        self.created: list[dict[str, Any]] = []
        self.environments: dict[str, EnvironmentInfo] = {}
        self.ttl_calls: list[tuple[str, float, float]] = []
        self.ttl_attempt_count = 0
        self.active_ttl_calls = 0
        self.max_active_ttl_calls = 0
        self.ttl_gate: asyncio.Event | None = None
        self.ttl_gate_ids: set[str] = set()
        self.ttl_started: asyncio.Event | None = None
        self.ttl_hang_ids: set[str] = set()
        self.ttl_fail_queue: dict[str, list[Exception]] = {}
        self.ttl_always_fail: dict[str, Exception] = {}
        self.create_fail_precondition: str | None = None
        self.suspend_gate: asyncio.Event | None = None
        self.suspend_entered: asyncio.Event | None = None
        self.suspend_fail_ids: set[str] = set()
        self.delete_fail_ids: set[str] = set()
        self.delete_gate: asyncio.Event | None = None
        self.delete_entered: asyncio.Event | None = None
        self.get_fail: Exception | None = None
        self.closed = False

    async def server_info(self) -> ServerInfo:
        self.server_info_calls += 1
        if self.unimplemented_server_info:
            raise RpcError("GetServerInfo unimplemented", grpc.StatusCode.UNIMPLEMENTED)
        features = ("time_to_live", "labels") if self.environment_store else ()
        return ServerInfo(
            server="sandboxenv-rl",
            version="fake",
            substrate_version="fake",
            features=features,
        )

    def env(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> _FakeEnvHandle:
        return _FakeEnvHandle(id, self)

    async def list_placement_domains(self, *args: Any, **kwargs: Any) -> list[Any]:
        return [PlacementDomain(name="default", nodes=1, workers=1)]

    async def get(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> EnvironmentInfo:
        if id.startswith("preflight-probe-"):
            if self.preflight_fail:
                raise RuntimeError("connectivity probe failed")
            raise NotFoundError(f"{id} not found")
        if self.get_fail is not None:
            raise self.get_fail
        info = self.environments.get(id)
        if info is None:
            raise NotFoundError(f"environment {id!r} not found")
        return info

    async def create(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        template_name: str | None = None,
        template_atespace: str | None = None,
        rootfs_image: str | None = None,
        worker_selector: Any = None,
        time_to_live: float | timedelta | None = None,
        egress_policy: Any = None,
        labels: Any = None,
    ) -> _FakeEnvHandle:
        if self.create_fail_precondition is not None:
            raise FailedPreconditionError(self.create_fail_precondition)
        if time_to_live is not None and not self.environment_store:
            raise FailedPreconditionError("time_to_live needs the environment store")
        self.created.append(
            {
                "id": id,
                "atespace": atespace,
                "template_name": template_name,
                "rootfs_image": rootfs_image,
                "time_to_live": time_to_live,
                "egress_policy": egress_policy,
            }
        )
        now = datetime.now(timezone.utc)
        tmpl = Template(name=template_name or "default", atespace=atespace)
        info = EnvironmentInfo(
            id=id,
            atespace=atespace,
            template=tmpl,
            status=EnvironmentStatus.RUNNING,
            create_time=now,
            expire_time=(
                now + timedelta(seconds=float(time_to_live))
                if time_to_live is not None
                else None
            ),
        )
        self.environments[id] = info
        return _FakeEnvHandle(id, self)

    async def suspend(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> None:
        if self.suspend_entered is not None:
            self.suspend_entered.set()
        if self.suspend_gate is not None:
            await self.suspend_gate.wait()
        if id in self.suspend_fail_ids:
            raise RuntimeError(f"suspend failed for {id}")
        info = self.environments.get(id)
        if info is None:
            raise NotFoundError(f"environment {id!r} not found")

    async def delete(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> None:
        if self.delete_entered is not None:
            self.delete_entered.set()
        if self.delete_gate is not None:
            await self.delete_gate.wait()
        if id in self.delete_fail_ids:
            raise RuntimeError(f"delete failed for {id}")
        if self.environments.pop(id, None) is None:
            raise NotFoundError(f"environment {id!r} not found")

    async def set_time_to_live(
        self,
        id: str,
        time_to_live: float | timedelta | None,
        *,
        atespace: str = DEFAULT_ATESPACE,
    ) -> EnvironmentInfo:
        self.ttl_attempt_count += 1
        self.active_ttl_calls += 1
        self.max_active_ttl_calls = max(self.max_active_ttl_calls, self.active_ttl_calls)
        try:
            if self.ttl_started is not None:
                self.ttl_started.set()
            if id in self.ttl_hang_ids:
                await asyncio.Event().wait()
            if self.ttl_gate is not None and (not self.ttl_gate_ids or id in self.ttl_gate_ids):
                await self.ttl_gate.wait()
            queue = self.ttl_fail_queue.get(id)
            if queue:
                raise queue.pop(0)
            if id in self.ttl_always_fail:
                raise self.ttl_always_fail[id]
            info = self.environments.get(id)
            if info is None:
                raise NotFoundError(f"environment {id!r} not found")
            ttl_s = float(time_to_live.total_seconds() if isinstance(time_to_live, timedelta) else time_to_live)
            self.ttl_calls.append((id, ttl_s, self.clock.now()))
            return info
        finally:
            self.active_ttl_calls -= 1

    async def close(self) -> None:
        self.closed = True


class _FakeEnvServiceWithTtlTracking(FakeEnvironmentService):
    """FakeEnvironmentService extension tracking SetEnvironmentTimeToLive calls."""

    def __init__(self, *, environment_store: bool = False) -> None:
        super().__init__()
        self.environment_store = environment_store
        self.unimplemented_server_info = False
        self.create_requests: list[env_pb2.CreateEnvironmentRequest] = []
        self.ttl_requests: list[tuple[str, float]] = []

    async def GetServerInfo(self, request, context):
        if self.unimplemented_server_info:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "GetServerInfo unimplemented")
        return await super().GetServerInfo(request, context)

    async def CreateEnvironment(self, request, context):
        req_copy = env_pb2.CreateEnvironmentRequest()
        req_copy.CopyFrom(request)
        self.create_requests.append(req_copy)
        return await super().CreateEnvironment(request, context)

    async def SetEnvironmentTimeToLive(self, request, context):
        resp = await super().SetEnvironmentTimeToLive(request, context)
        self.ttl_requests.append((request.id, request.time_to_live.ToTimedelta().total_seconds()))
        return resp


class _GrpcServerThread:
    """Runs an in-process grpc.aio fake server on a background thread."""

    def __init__(self, *, environment_store: bool = False) -> None:
        self.service = _FakeEnvServiceWithTtlTracking(environment_store=environment_store)
        self.endpoint = ""
        self._ready = threading.Event()
        self._stop_loop: asyncio.AbstractEventLoop | None = None
        self._stop_event: asyncio.Event | None = None
        self._thread = threading.Thread(target=self._run, name="fake-grpc-server", daemon=True)

    def _run(self) -> None:
        async def _serve() -> None:
            self._stop_loop = asyncio.get_running_loop()
            self._stop_event = asyncio.Event()
            server = grpc.aio.server()
            env_pb2_grpc.add_EnvironmentServiceServicer_to_server(self.service, server)
            port = server.add_insecure_port("127.0.0.1:0")
            await server.start()
            self.endpoint = f"127.0.0.1:{port}"
            self._ready.set()
            await self._stop_event.wait()
            await server.stop(None)

        asyncio.run(_serve())

    def __enter__(self) -> _GrpcServerThread:
        self._thread.start()
        assert self._ready.wait(timeout=10.0)
        return self

    def __exit__(self, *args: Any) -> None:
        if self._stop_loop is not None and self._stop_event is not None:
            try:
                self._stop_loop.call_soon_threadsafe(self._stop_event.set)
            except RuntimeError:
                pass
        self._thread.join(timeout=5.0)


def _prom_sample(metric: str, **labels: str) -> float | None:
    try:
        from prometheus_client import REGISTRY
    except ImportError:
        return None
    return REGISTRY.get_sample_value(metric, labels) or 0.0


def _ttl_thread_names() -> list[str]:
    return [t.name for t in threading.enumerate() if t.name == "ate-substrate-driver-ttl"]


async def _wait_until(pred, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        await asyncio.sleep(0.005)


def _wait_until_sync(pred, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        time.sleep(0.005)


# ---------------------------------------------------------------------------
# FL-36: FleetConfig.time_to_live_s validation and opt-in behavior
# ---------------------------------------------------------------------------


def test_fl36_config_validates_time_to_live_s() -> None:
    """FL-36: time_to_live_s defaults to None, round-trips, and rejects invalid values."""
    assert MIN_TIME_TO_LIVE_S == 90.0
    assert FleetConfig().time_to_live_s is None

    for val in (90, 90.0, 180.5):
        cfg = FleetConfig(time_to_live_s=val)
        assert isinstance(cfg.time_to_live_s, float)
        assert cfg.time_to_live_s == float(val)
        d = cfg.to_dict()
        assert json.loads(json.dumps(d))["time_to_live_s"] == float(val)
        assert FleetConfig.from_dict(d).time_to_live_s == float(val)

    d_none = FleetConfig().to_dict()
    assert json.loads(json.dumps(d_none))["time_to_live_s"] is None
    assert FleetConfig.from_dict(d_none).time_to_live_s is None

    for bad in (
        True,
        False,
        "90",
        float("nan"),
        float("inf"),
        float("-inf"),
        -1,
        0,
        89.9,
        10**400,
    ):
        with pytest.raises(ValidationError):
            FleetConfig(time_to_live_s=bad)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        FleetConfig.from_dict({"time_to_live_s": 89.9})


def test_fl36_unset_time_to_live_sends_nothing_and_skips_renewal() -> None:
    """FL-36: unset time_to_live_s skips GetServerInfo, sends no field, spawns no renewal."""
    with _GrpcServerThread(environment_store=False) as srv:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, preflight=False, max_warmpool_replicas=1)
        )
        try:
            fleet.preflight()
            report = fleet.preflight_report()
            assert all(c.name != "time_to_live" for c in report.checks)
            fleet.setup([Task(id="t1", image=IMG)])
            h = fleet.acquire(Task(id="t1", image=IMG))
            fleet.warm_image(IMG2, replicas=1)
            fleet.release(h)
            fleet.teardown()
            assert srv.service.server_info_calls == 0
            assert srv.service.ttl_requests == []
            assert len(srv.service.create_requests) >= 2
            for req in srv.service.create_requests:
                assert not req.HasField("time_to_live")
            assert _ttl_thread_names() == []
            assert fleet.backend._ttl._task is None
        finally:
            fleet.close()


# ---------------------------------------------------------------------------
# FL-37: Cold and warm creates send time_to_live; store-off error attribution
# ---------------------------------------------------------------------------


def test_fl37_cold_create_sends_time_to_live() -> None:
    """FL-37: cold create sends time_to_live and server sets expire_time."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False)
        )
        try:
            h = fleet.acquire(Task(id="cold", image=IMG))
            req = srv.service.create_requests[-1]
            assert req.id == h.sandbox_id
            assert req.time_to_live.ToTimedelta() == timedelta(seconds=120)
            env = srv.service.environments[("ate-env", h.sandbox_id)]
            assert env.expire_time.ToDatetime() == env.create_time.ToDatetime() + timedelta(seconds=120)
        finally:
            fleet.teardown()
            fleet.close()


def test_fl37_warm_pool_create_sends_time_to_live() -> None:
    """FL-37: setup, warm_images, warm_image, set_pool_replicas send time_to_live across egress policies."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate",
                endpoint=srv.endpoint,
                time_to_live_s=150.0,
                preflight=False,
                max_warmpool_replicas=1,
            )
        )
        try:
            fleet.setup([
                Task(id="t-none", image=IMG),
                Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
                Task(id="t-pypi", image=IMG, egress_policy=PYPI),
            ])
            fleet.warm_images([IMG2], replicas=1, egress_policy=PYPI)
            fleet.warm_image(IMG2, replicas=1, egress_policy=DENY_ALL)
            fleet.set_pool_replicas(IMG2, 2, egress_policy=None)
            assert len(srv.service.create_requests) == 7
            for req in srv.service.create_requests:
                assert req.time_to_live.ToTimedelta() == timedelta(seconds=150)
        finally:
            fleet.teardown()
            fleet.close()


def test_fl37_mock_driver_records_time_to_live() -> None:
    """FL-37: MockBackendDriver records TTL on warm pools and acquired metadata."""
    fleet = SandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0, max_warmpool_replicas=1)
    )
    try:
        driver: MockBackendDriver = fleet.backend  # type: ignore[assignment]
        fleet.setup([
            Task(id="t-none", image=IMG),
            Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
            Task(id="t-pypi", image=IMG, egress_policy=PYPI),
        ])
        assert len(driver.warm_pool_ttls) == 3
        assert all(v == 120.0 for v in driver.warm_pool_ttls.values())

        h = fleet.acquire(Task(id="t-cold", image=IMG2, egress_policy=PYPI))
        assert driver.instances[h.sandbox_id].metadata["time_to_live_s"] == 120.0

        fleet.warm_image(IMG2, replicas=1, egress_policy=DENY_ALL)
        fleet.set_pool_replicas(IMG2, 2, egress_policy=PYPI)
        assert all(v == 120.0 for v in driver.warm_pool_ttls.values())

        fleet.unwarm_image(IMG2, egress_policy=DENY_ALL)
        fleet.release(h)
    finally:
        fleet.teardown()
        fleet.close()


def test_fl37_create_store_off_error_does_not_blame_template() -> None:
    """FL-37: store/TTL FailedPreconditionError on create keeps store context, not ActorTemplate."""
    client = _FakeTtlClient(environment_store=True)
    driver = SubstrateBackendDriver(client=client)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    try:
        fleet.preflight()
        client.environment_store = False

        with pytest.raises(SandboxStartError) as exc_cold:
            fleet.acquire(Task(id="cold", image=IMG))
        assert "ActorTemplate" not in str(exc_cold.value)
        assert "environment store" in str(exc_cold.value).lower() or "time_to_live" in str(exc_cold.value).lower()

        with pytest.raises(SandboxStartError) as exc_warm:
            fleet.warm_image(IMG, replicas=1)
        assert "ActorTemplate" not in str(exc_warm.value)
        assert "environment store" in str(exc_warm.value).lower() or "time_to_live" in str(exc_warm.value).lower()

        # Non-store FailedPreconditionError still names ActorTemplate.
        client.environment_store = True
        client.create_fail_precondition = "template missing or invalid"
        with pytest.raises(SandboxStartError) as exc_tmpl:
            fleet.acquire(Task(id="tmpl-err", image=IMG))
        assert "ActorTemplate" in str(exc_tmpl.value)

        # Store-off FailedPreconditionError when ttl is None stays neutral (never formats None).
        client_no_ttl = _FakeTtlClient(environment_store=True)
        client_no_ttl.create_fail_precondition = (
            "CreateEnvironment needs the environment store, and this server runs without it"
        )
        fleet_no_ttl = SandboxFleet(
            FleetConfig(backend="substrate", time_to_live_s=None, preflight=False),
            driver=SubstrateBackendDriver(client=client_no_ttl),
        )
        try:
            with pytest.raises(SandboxStartError) as exc_cold_no_ttl:
                fleet_no_ttl.acquire(Task(id="cold-no-ttl", image=IMG))
            msg_cold = str(exc_cold_no_ttl.value)
            assert "ActorTemplate" not in msg_cold
            assert "time_to_live=None" not in msg_cold
            assert "environment store" in msg_cold.lower()

            with pytest.raises(SandboxStartError) as exc_warm_no_ttl:
                fleet_no_ttl.warm_image(IMG, replicas=1)
            msg_warm = str(exc_warm_no_ttl.value)
            assert "ActorTemplate" not in msg_warm
            assert "time_to_live=None" not in msg_warm
            assert "environment store" in msg_warm.lower()
        finally:
            fleet_no_ttl.teardown()
            fleet_no_ttl.close()
    finally:
        fleet.teardown()
        fleet.close()


# ---------------------------------------------------------------------------
# FL-38: Init makes no RPC; preflight/setup require GetServerInfo time_to_live
# ---------------------------------------------------------------------------


def test_fl38_init_makes_no_rpc() -> None:
    """FL-38: SandboxFleet.__init__ with time_to_live_s makes no RPCs."""
    client = _FakeTtlClient(environment_store=False)
    driver = SubstrateBackendDriver(client=client)
    f1 = SandboxFleet(FleetConfig(backend="substrate", time_to_live_s=120.0), driver=driver)
    assert client.server_info_calls == 0
    assert client.created == []
    f1.close()

    # Unreachable endpoint still constructs cleanly without network calls.
    f2 = SandboxFleet(
        FleetConfig(backend="substrate", endpoint="127.0.0.1:1", time_to_live_s=120.0)
    )
    f2.close()


def test_fl38_preflight_and_setup_fail_without_feature() -> None:
    """FL-38: preflight and setup fail with PreflightError naming --environment-store=configmaps."""
    client = _FakeTtlClient(environment_store=False)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client),
    )
    try:
        with pytest.raises(PreflightError) as err1:
            fleet.preflight()
        assert "--environment-store=configmaps" in str(err1.value)

        with pytest.raises(PreflightError) as err2:
            fleet.setup([Task(id="t1", image=IMG)])
        assert "--environment-store=configmaps" in str(err2.value)
        assert client.created == []
    finally:
        fleet.close()


def test_fl38_unimplemented_server_info_fails() -> None:
    """FL-38: UNIMPLEMENTED GetServerInfo raises PreflightError naming --environment-store=configmaps."""
    with _GrpcServerThread(environment_store=False) as srv:
        srv.service.unimplemented_server_info = True
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False)
        )
        try:
            with pytest.raises(PreflightError) as err1:
                fleet.preflight()
            assert "--environment-store=configmaps" in str(err1.value)

            with pytest.raises(PreflightError) as err2:
                fleet.setup([Task(id="t1", image=IMG)])
            assert "--environment-store=configmaps" in str(err2.value)
            assert srv.service.create_requests == []
        finally:
            fleet.close()


# ---------------------------------------------------------------------------
# FL-39: Lazy check when preflight skipped, check caching, and preflight_report
# ---------------------------------------------------------------------------


def test_fl39_first_create_or_warm_checks_when_preflight_skipped() -> None:
    """FL-39: acquire, warm_image, warm_images, set_pool_replicas each fail lazily before create."""
    for op in ("acquire", "warm_image", "warm_images", "set_pool_replicas"):
        client = _FakeTtlClient(environment_store=False)
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
            driver=SubstrateBackendDriver(client=client),
        )
        try:
            with pytest.raises(PreflightError) as err:
                if op == "acquire":
                    fleet.acquire(Task(id="t", image=IMG))
                elif op == "warm_image":
                    fleet.warm_image(IMG, replicas=1)
                elif op == "warm_images":
                    fleet.warm_images([IMG], replicas=1)
                else:
                    fleet.set_pool_replicas(IMG, 1)
            assert "--environment-store=configmaps" in str(err.value)
            assert client.created == []
            assert client.server_info_calls == 1
        finally:
            fleet.close()


def test_fl39_passed_check_is_reused() -> None:
    """FL-39: GetServerInfo runs once across subsequent creates and warms."""
    client = _FakeTtlClient(environment_store=True)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client),
    )
    try:
        h1 = fleet.acquire(Task(id="t1", image=IMG))
        fleet.warm_image(IMG, replicas=1)
        fleet.warm_images([IMG2], replicas=1)
        fleet.set_pool_replicas(IMG2, 2)
        h2 = fleet.acquire(Task(id="t2", image=IMG2))
        assert client.server_info_calls == 1
        fleet.release(h1)
        fleet.release(h2)
    finally:
        fleet.teardown()
        fleet.close()


def test_fl39_preflight_report_reports_time_to_live_check() -> None:
    """FL-39: preflight_report reports ok, failed (never skipped) on off or UNIMPLEMENTED."""
    for store_on, unimpl, expected_status in (
        (True, False, "ok"),
        (False, False, "failed"),
        (False, True, "failed"),
    ):
        client = _FakeTtlClient(
            environment_store=store_on, unimplemented_server_info=unimpl
        )
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", time_to_live_s=120.0),
            driver=SubstrateBackendDriver(client=client),
        )
        try:
            rep = fleet.preflight_report()
            ttl_checks = [c for c in rep.checks if c.name == "time_to_live"]
            assert len(ttl_checks) == 1
            assert ttl_checks[0].status == expected_status
            if expected_status == "ok":
                strict_rep = fleet.preflight_report(strict=True)
                assert strict_rep.ok
            else:
                with pytest.raises(PreflightError) as err:
                    fleet.preflight_report(strict=True)
                assert "time_to_live" in str(err.value)
        finally:
            fleet.close()


def test_fl39_preflight_report_skips_on_connectivity_failure_without_mutating() -> None:
    """FL-39: skips on connectivity failure; read-only check never calls configure_time_to_live."""
    client_fail = _FakeTtlClient(environment_store=True)
    client_fail.preflight_fail = True
    fleet_fail = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=client_fail),
    )
    try:
        rep = fleet_fail.preflight_report()
        by_name = {c.name: c for c in rep.checks}
        assert by_name["connectivity"].status == "failed"
        assert by_name["time_to_live"].status == "skipped"
        assert client_fail.server_info_calls == 0
    finally:
        fleet_fail.close()

    client_ok = _FakeTtlClient(environment_store=True)
    driver = SubstrateBackendDriver(client=client_ok)
    configured_calls: list[float] = []
    real_configure = driver.configure_time_to_live

    def _spy_configure(val: float) -> None:
        configured_calls.append(val)
        real_configure(val)

    driver.configure_time_to_live = _spy_configure  # type: ignore[method-assign]
    fleet_ok = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0), driver=driver
    )
    try:
        rep = fleet_ok.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "ok" for c in rep.checks)
        assert configured_calls == []
        assert driver.time_to_live_s is None
        assert fleet_ok._ttl_ready is False
    finally:
        fleet_ok.close()


# ---------------------------------------------------------------------------
# FL-40: Custom / duck-typed drivers and driver-level configuration
# ---------------------------------------------------------------------------


def test_fl40_custom_backend_driver_works_without_ttl_and_fails_with_ttl() -> None:
    """FL-40: BackendDriver subclass without TTL methods works unset, raises PreflightError when set."""

    class CustomDriver(BackendDriver):
        backend_name = "mock"

        def preflight(self) -> None:
            pass

        def ensure_template(self, image: str) -> str:
            return f"tmpl-{image}"

        def warm_pool(self, template_id: str, replicas: int, wait: bool = True, run_id: str | None = None, rootfs_image: str | None = None) -> None:
            pass

        def unwarm_pool(self, template_id: str, rootfs_image: str | None = None) -> None:
            pass

        def acquire(self, template_id: str, run_id: str, timeout_s: float = 180.0, rootfs_image: str | None = None) -> RawSandboxInstance:
            return RawSandboxInstance("custom-1", template_id, "localhost", run_id)

        def release(self, instance_id: str, recycle: bool = False) -> None:
            pass

        def reap(self, run_id: str) -> int:
            return 0

        def build_runtime(
            self, instance: RawSandboxInstance, data_plane: str = "ate_env"
        ) -> tuple[Any, None]:
            return MockRuntimeHook(), None

    d = CustomDriver()
    with pytest.raises(NotImplementedError):
        d.check_time_to_live()
    with pytest.raises(NotImplementedError):
        d.configure_time_to_live(120.0)

    f_unset = SandboxFleet(FleetConfig(backend="mock"), driver=CustomDriver())
    f_unset.preflight()
    h = f_unset.acquire(Task(id="t1", image=IMG))
    f_unset.release(h)
    f_unset.teardown()

    f_set = SandboxFleet(FleetConfig(backend="mock", time_to_live_s=120.0), driver=CustomDriver())
    with pytest.raises(PreflightError):
        f_set.preflight()
    with pytest.raises(PreflightError):
        f_set.acquire(Task(id="t1", image=IMG))
    with pytest.raises(PreflightError):
        f_set.warm_image(IMG, replicas=1)
    rep = f_set.preflight_report()
    assert any(c.name == "time_to_live" and c.status == "failed" for c in rep.checks)


def test_fl40_duck_typed_driver_without_methods_fails_with_preflight_error() -> None:
    """FL-40: duck-typed driver without TTL methods works unset and raises PreflightError when set."""

    class DuckDriver:
        backend_name = "mock"

        def preflight(self) -> None:
            pass

        def ensure_template(self, image: str) -> str:
            return "tmpl"

        def warm_pool(self, template_id: str, replicas: int, wait: bool = True, run_id: str | None = None, rootfs_image: str | None = None) -> None:
            pass

        def unwarm_pool(self, template_id: str, rootfs_image: str | None = None) -> None:
            pass

        def acquire(self, template_id: str, run_id: str, timeout_s: float = 180.0, rootfs_image: str | None = None) -> RawSandboxInstance:
            return RawSandboxInstance("duck-1", template_id, "localhost", run_id)

        def release(self, instance_id: str, recycle: bool = False) -> None:
            pass

        def reap(self, run_id: str) -> int:
            return 0

    f_unset = SandboxFleet(FleetConfig(backend="mock"), driver=DuckDriver())
    f_unset.preflight()
    f_unset.release(f_unset.acquire(Task(id="t1", image=IMG)))
    f_unset.teardown()

    f_set = SandboxFleet(FleetConfig(backend="mock", time_to_live_s=120.0), driver=DuckDriver())
    with pytest.raises(PreflightError):
        f_set.preflight()
    with pytest.raises(PreflightError):
        f_set.acquire(Task(id="t1", image=IMG))
    with pytest.raises(PreflightError):
        f_set.warm_image(IMG, replicas=1)
    rep = f_set.preflight_report()
    assert any(c.name == "time_to_live" and c.status == "failed" for c in rep.checks)


def test_fl40_driver_validates_and_configure_overrides_init() -> None:
    """FL-40: driver validates TTL in init/configure; direct driver TTL keeps value and lazy-checks."""
    for bad in (True, float("nan"), 89.9):
        with pytest.raises(ValidationError):
            SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=bad)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            MockBackendDriver(time_to_live_s=bad)  # type: ignore[arg-type]

    for drv in (
        SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=120.0),
        MockBackendDriver(time_to_live_s=120.0),
    ):
        assert drv.time_to_live_s == 120.0
        for bad in (None, 89.9, True):
            with pytest.raises(ValidationError):
                drv.configure_time_to_live(bad)  # type: ignore[arg-type]
        drv.configure_time_to_live(180.0)
        assert drv.time_to_live_s == 180.0
        if hasattr(drv, "close"):
            drv.close()

    # Driver constructed with time_to_live_s passed to FleetConfig(time_to_live_s=None):
    client = _FakeTtlClient(environment_store=True)
    drv2 = SubstrateBackendDriver(client=client, time_to_live_s=120.0)
    fleet = SandboxFleet(FleetConfig(backend="substrate", time_to_live_s=None), driver=drv2)
    try:
        h = fleet.acquire(Task(id="t1", image=IMG))
        assert drv2.time_to_live_s == 120.0
        assert client.server_info_calls == 1
        assert client.created[0]["time_to_live"] == 120.0
        fleet.release(h)
    finally:
        fleet.teardown()
        fleet.close()

    # Negative: direct-TTL driver fails lazily with PreflightError when store is off.
    client_off = _FakeTtlClient(environment_store=False)
    drv_off = SubstrateBackendDriver(client=client_off, time_to_live_s=120.0)
    fleet_off = SandboxFleet(FleetConfig(backend="substrate", time_to_live_s=None), driver=drv_off)
    try:
        with pytest.raises(PreflightError) as err:
            fleet_off.acquire(Task(id="t1", image=IMG))
        assert "--environment-store=configmaps" in str(err.value)
        assert client_off.server_info_calls == 1
        assert client_off.created == []
    finally:
        fleet_off.close()

    # FleetConfig.time_to_live_s overrides driver-init time_to_live_s.
    client3 = _FakeTtlClient(environment_store=True)
    drv3 = SubstrateBackendDriver(client=client3, time_to_live_s=120.0)
    fleet3 = SandboxFleet(FleetConfig(backend="substrate", time_to_live_s=180.0), driver=drv3)
    try:
        fleet3.preflight()
        h3 = fleet3.acquire(Task(id="t1", image=IMG))
        assert drv3.time_to_live_s == 180.0
        assert client3.created[0]["time_to_live"] == 180.0
        fleet3.release(h3)
    finally:
        fleet3.teardown()
        fleet3.close()


# ---------------------------------------------------------------------------
# FL-41: Active, pooled, suspending, and recycled environment renewals
# ---------------------------------------------------------------------------


async def test_fl41_renews_active_environment() -> None:
    """FL-41: active environment is renewed at initial stagger and then steady T/3."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        inst = await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)  # Past [15, 30) initial stagger
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        assert [c[0] for c in client.ttl_calls] == [inst.instance_id, inst.instance_id]
        assert all(c[1] == 90.0 for c in client.ttl_calls)
        await driver.release_async(inst.instance_id)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


def test_fl41_owned_runner_tracks_before_loop_starts_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-41: owned LoopRunner queues track_async before run_forever() begins."""
    from ate_env_rl.loop_runner import LoopRunner

    entered_run_loop = threading.Event()
    allow_run_forever = threading.Event()
    enqueued = threading.Event()
    orig_run_loop = LoopRunner._run_loop

    def gated_run_loop(self: LoopRunner) -> None:
        if self._thread.name == "ate-substrate-driver-ttl":
            entered_run_loop.set()
            allow_run_forever.wait(timeout=5.0)
        orig_run_loop(self)

    orig_ensure = _ttl_mod._TtlRenewalController._ensure_owned_runner

    def wrapped_ensure(ctrl_self: _ttl_mod._TtlRenewalController) -> LoopRunner | None:
        first_init = ctrl_self._runner is None
        runner = orig_ensure(ctrl_self)
        if first_init and runner is not None:
            orig_call_soon = runner.loop.call_soon_threadsafe

            def _tracked_call_soon(callback: Any, *args: Any, **kwargs: Any) -> Any:
                handle = orig_call_soon(callback, *args, **kwargs)
                enqueued.set()
                return handle

            runner.loop.call_soon_threadsafe = _tracked_call_soon  # type: ignore[method-assign]
        return runner

    monkeypatch.setattr(LoopRunner, "_run_loop", gated_run_loop)
    monkeypatch.setattr(_ttl_mod._TtlRenewalController, "_ensure_owned_runner", wrapped_ensure)

    clock = _FakeClock(1000.0)
    with _GrpcServerThread(environment_store=True) as grpc_srv:
        driver = clock.attach(
            SubstrateBackendDriver(
                api_endpoint=grpc_srv.endpoint,
                clock=clock.now,
                rng=random.Random(0),
                time_to_live_s=90.0,
            )
        )
        try:
            acquire_done = threading.Event()
            acquired: list[str] = []
            errors: list[BaseException] = []

            def _do_acquire() -> None:
                try:
                    inst = driver.acquire("default-template", "run-1")
                    acquired.append(inst.instance_id)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                finally:
                    acquire_done.set()

            worker = threading.Thread(target=_do_acquire)
            worker.start()
            assert entered_run_loop.wait(timeout=5.0)
            assert enqueued.wait(timeout=5.0)
            ttl_runner = driver._ttl._runner
            assert ttl_runner is not None
            assert not ttl_runner.loop.is_running()
            allow_run_forever.set()
            assert acquire_done.wait(timeout=5.0)
            worker.join(timeout=2.0)
            assert not errors
            aid = acquired[0]
            assert aid in driver._ttl._entries
            clock.advance(30.0)
            deadline = time.monotonic() + 2.0
            while not grpc_srv.service.ttl_requests and time.monotonic() < deadline:
                time.sleep(0.005)
            assert [r[0] for r in grpc_srv.service.ttl_requests] == [aid]
        finally:
            allow_run_forever.set()
            driver.reap("run-1")
            driver.close()


async def test_fl41_late_configured_ttl_stamps_existing_warm_and_recycled_actors() -> None:
    """FL-41: claiming/recycling pre-TTL actors after configure_time_to_live stamps and tracks them."""
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.observability import Observer

    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(client=client, clock=clock.now, rng=random.Random(0))
    )
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    driver.observer = obs
    try:
        # Acquire 2 active actors first, THEN warm 2 pre-TTL actors so the pool holds 2 actors.
        held_ok = await driver.acquire_async("default-template", "run-held-ok")
        held_fail = await driver.acquire_async("default-template", "run-held-fail")
        await driver.warm_pool_async("default-template", 2, wait=True, run_id="pre-ttl")
        assert driver.pool_size("default-template") == 2
        assert client.ttl_calls == []
        assert driver._ttl._entries == {}
        warm_ids = list(driver._warm_paused_pool[("default-template", None, None)])

        # Now configure TTL late on the shared driver.
        driver.configure_time_to_live(90.0)

        # (a) Claiming a pre-TTL warm actor stamps TTL=90s and tracks/renews it as held.
        claimed = await driver.acquire_async("default-template", "run-claim")
        assert claimed.metadata["claim_source"] == "warm_pool"
        assert any(c[0] == claimed.instance_id and c[1] == 90.0 for c in client.ttl_calls)
        assert claimed.instance_id in driver._ttl._entries
        assert driver._ttl._entries[claimed.instance_id].state == "held"

        # (b) NotFoundError during late-TTL stamp on untracked warm actor drops without ttl_lost.
        other_warm = [wid for wid in warm_ids if wid != claimed.instance_id][0]
        client.ttl_fail_queue[other_warm] = [NotFoundError("gone during stamp")]
        with obs.run("none", backend="substrate") as report:
            claimed2 = await driver.acquire_async("default-template", "run-claim")
        assert claimed2.metadata["claim_source"] == "cold_create"
        assert report.ttl_lost_pooled == 0

        # (c) Recycling the pre-TTL held actor stamps TTL=90s and tracks/renews it in pool.
        client.ttl_calls.clear()
        await driver.release_async(held_ok.instance_id, recycle=True)
        assert any(c[0] == held_ok.instance_id and c[1] == 90.0 for c in client.ttl_calls)
        assert held_ok.instance_id in driver._ttl._entries
        assert driver._ttl._entries[held_ok.instance_id].state == "pooled"
        assert driver.pool_size("default-template") == 1

        # (d) If set_time_to_live fails during recycle, delete instead of pooling.
        client.ttl_always_fail[held_fail.instance_id] = RuntimeError("ttl stamp denied")
        await driver.release_async(held_fail.instance_id, recycle=True)
        assert held_fail.instance_id not in client.environments
        assert held_fail.instance_id not in driver._ttl._entries
        assert driver.pool_size("default-template") == 1

        # Advance T/3 and confirm tracked actors renew.
        client.ttl_calls.clear()
        clock.advance(30.0)
        await _wait_until(
            lambda: {c[0] for c in client.ttl_calls}
            >= {claimed.instance_id, claimed2.instance_id, held_ok.instance_id}
        )
    finally:
        await driver.reap_async("run-claim")
        await driver.reap_async("pre-ttl")
        await driver.close_async()


async def test_fl41_warm_claim_ttl_cancel_restores_pool_or_deletes_on_teardown() -> None:
    """FL-41: cancelling acquire_async during warm-claim TTL stamp puts back or deletes on teardown."""
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.observability import Observer

    # (a) Cancelled with no teardown -> actor returns to warm pool and warm_add restores gauge.
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(client=client, clock=clock.now, rng=random.Random(0))
    )
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    driver.observer = obs
    try:
        with obs.run("none", backend="substrate") as rep_a:
            await driver.warm_pool_async("default-template", 1, wait=True, run_id="pre-ttl")
            driver.configure_time_to_live(90.0)
            client.ttl_gate = asyncio.Event()
            client.ttl_started = asyncio.Event()

            acq_task = asyncio.create_task(driver.acquire_async("default-template", "run-a"))
            await asyncio.wait_for(client.ttl_started.wait(), timeout=2.0)
            assert driver.pool_size("default-template") == 0
            acq_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await acq_task
            assert driver.pool_size("default-template") == 1
            assert rep_a.warm_total == 2  # initial warm_add + put-back warm_add
            assert rep_a.claims == 0

            # Subsequent acquire succeeds once gate opens.
            client.ttl_gate.set()
            inst = await driver.acquire_async("default-template", "run-a")
            assert inst.metadata["claim_source"] == "warm_pool"
    finally:
        await driver.reap_async("run-a")
        await driver.reap_async("pre-ttl")
        await driver.close_async()

    # (b) Cancelled after concurrent teardown -> not pooled, spawns background delete.
    clock2 = _FakeClock(1000.0)
    client2 = _FakeTtlClient(environment_store=True, clock=clock2)
    driver2 = clock2.attach(
        SubstrateBackendDriver(client=client2, clock=clock2.now, rng=random.Random(0))
    )
    try:
        await driver2.warm_pool_async("default-template", 1, wait=True, run_id="pre-ttl")
        warm_id = next(iter(client2.environments))
        driver2.configure_time_to_live(90.0)
        client2.ttl_gate = asyncio.Event()
        client2.ttl_started = asyncio.Event()

        acq_task2 = asyncio.create_task(driver2.acquire_async("default-template", "run-b"))
        await asyncio.wait_for(client2.ttl_started.wait(), timeout=2.0)
        # Another run's reap clears the pool while acquire_async is gated in set_time_to_live.
        await driver2.reap_async("run-other")
        acq_task2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await acq_task2
        assert driver2.pool_size("default-template") == 0
        await _wait_until(lambda: warm_id not in client2.environments)
        assert warm_id not in driver2._ttl._entries
    finally:
        await driver2.reap_async("run-b")
        await driver2.close_async()


async def test_fl41_renews_pooled_and_recycled_environments() -> None:
    """FL-41: renews during warm suspend (wait=True & wait=False), idle pool, claim, and recycle."""
    for wait_flag in (True, False):
        clock = _FakeClock(1000.0)
        client = _FakeTtlClient(environment_store=True, clock=clock)
        client.suspend_gate = asyncio.Event()
        client.suspend_entered = asyncio.Event()
        driver = clock.attach(
            SubstrateBackendDriver(
                client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
            )
        )
        try:
            warm_task = asyncio.create_task(
                driver.warm_pool_async("default-template", 1, wait=wait_flag, run_id="run-w")
            )
            await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
            # Tracked BEFORE suspend() finishes: advance past initial stagger.
            clock.advance(30.0)
            await _wait_until(lambda: len(client.ttl_calls) >= 1)
            aid = client.ttl_calls[0][0]

            client.suspend_gate.set()
            await warm_task
            await _wait_until(lambda: driver.pool_size("default-template") == 1)

            # Idle in _warm_paused_pool.
            before_idle = len(client.ttl_calls)
            clock.advance(30.0)
            await _wait_until(lambda: len(client.ttl_calls) > before_idle)

            # Claimed (state -> held).
            inst = await driver.acquire_async("default-template", "run-1")
            assert inst.instance_id == aid
            assert driver._ttl._entries[aid].state == "held"
            before_held = len(client.ttl_calls)
            clock.advance(30.0)
            await _wait_until(lambda: len(client.ttl_calls) > before_held)

            # Recycle suspend() blocked -> still renews DURING recycle suspend().
            client.suspend_gate = asyncio.Event()
            client.suspend_entered = asyncio.Event()
            rec_task = asyncio.create_task(driver.release_async(aid, recycle=True))
            await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
            before_rec = len(client.ttl_calls)
            clock.advance(30.0)
            await _wait_until(lambda: len(client.ttl_calls) > before_rec)

            client.suspend_gate.set()
            await rec_task
            assert driver._ttl._entries[aid].state == "pooled"
            before_repool = len(client.ttl_calls)
            clock.advance(30.0)
            await _wait_until(lambda: len(client.ttl_calls) > before_repool)
        finally:
            await driver.reap_async("run-1")
            await driver.close_async()


# ---------------------------------------------------------------------------
# FL-42: Pre-delete removal, failed-delete immediate restore, vanished warm actor
# ---------------------------------------------------------------------------


async def test_fl42_stops_renewing_before_mid_run_delete() -> None:
    """FL-42: id leaves renewal set BEFORE DeleteEnvironment completes across all delete paths."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        # 1. release(recycle=False)
        inst = await driver.acquire_async("default-template", "run-1")
        aid1 = inst.instance_id
        assert aid1 in driver._ttl._entries
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        rel_task = asyncio.create_task(driver.release_async(aid1, recycle=False))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid1 not in driver._ttl._entries
        client.delete_gate.set()
        await rel_task

        # 2. unwarm_pool
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        aid2 = next(iter(driver._ttl._entries))
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        unw_task = asyncio.create_task(driver.unwarm_pool_async("default-template"))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid2 not in driver._ttl._entries
        client.delete_gate.set()
        await unw_task

        # 3. resize_pool shrink
        await driver.warm_pool_async("default-template", 2, wait=True, run_id="run-1")
        assert len(driver._ttl._entries) == 2
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        res_task = asyncio.create_task(driver.resize_pool_async("default-template", 1))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert len(driver._ttl._entries) == 1
        client.delete_gate.set()
        await res_task

        # 4. failed warm suspend
        await driver.unwarm_pool_async("default-template")
        original_create = client.create

        async def _create_and_fail_suspend(aid: str, **kw: Any) -> Any:
            client.suspend_fail_ids.add(aid)
            return await original_create(aid, **kw)

        client.create = _create_and_fail_suspend  # type: ignore[method-assign]
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        warm_fail_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert driver._ttl._entries == {}
        client.delete_gate.set()
        await warm_fail_task
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl42_restores_id_and_renews_immediately_when_mid_run_delete_fails() -> None:
    """FL-42: failed mid-run delete restores id and triggers immediate renewal without waiting T/3."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        # 1. Failed release(recycle=False) -> swallowed by release_async, actor kept & TTL restored.
        inst = await driver.acquire_async("default-template", "run-1")
        aid1 = inst.instance_id
        client.delete_fail_ids.add(aid1)
        await driver.release_async(aid1, recycle=False)
        assert aid1 in driver._ttl._entries
        # Without advancing clock by T/3, renewal fires immediately!
        await _wait_until(lambda: any(c[0] == aid1 for c in client.ttl_calls))

        # 2. Failed unwarm_pool
        client.delete_fail_ids.clear()
        await driver.release_async(aid1, recycle=False)
        client.ttl_calls.clear()
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        aid2 = next(iter(driver._ttl._entries))
        client.delete_fail_ids.add(aid2)
        await driver.unwarm_pool_async("default-template")
        assert aid2 in driver._ttl._entries
        await _wait_until(lambda: any(c[0] == aid2 for c in client.ttl_calls))
    finally:
        client.delete_fail_ids.clear()
        await driver.reap_async("run-1")
        await driver.close_async()


def test_fl42_warm_claim_not_found_removes_id_and_counts_pooled_loss() -> None:
    """FL-42: vanished warm actor dropped on claim counts once in pooled metric and RunReport."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        base_pooled = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
        )
        # Case A: vanished before renewal loop noticed -> claim detects NotFoundError.
        fleet.warm_image(IMG, replicas=1)
        warm_id = next(iter(driver._ttl._entries))
        client.environments.pop(warm_id)
        with fleet.observer.run("none", backend="substrate") as rep1:
            h1 = fleet.acquire(Task(id="t1", image=IMG))
        assert warm_id not in driver._ttl._entries
        assert h1.sandbox_id != warm_id
        assert rep1.ttl_lost_pooled == 1
        if base_pooled is not None:
            assert _prom_sample(
                "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
            ) == base_pooled + 1
        fleet.release(h1)

        # Case B: renewal loop sees NotFoundError first -> warm claim must NOT double-count.
        fleet.warm_image(IMG, replicas=1)
        warm_id2 = next(iter(driver._ttl._entries))
        client.environments.pop(warm_id2)
        with fleet.observer.run("none", backend="substrate") as rep2:
            clock.advance(35.0)
            _wait_until_sync(lambda: warm_id2 not in driver._ttl._entries)
            h2 = fleet.acquire(Task(id="t2", image=IMG))
        assert rep2.ttl_lost_pooled == 1
        if base_pooled is not None:
            assert _prom_sample(
                "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
            ) == base_pooled + 2
        fleet.release(h2)
    finally:
        fleet.teardown()
        fleet.close()


# ---------------------------------------------------------------------------
# FL-43: Staggering, bounded call timeout, concurrency cap, earliest deadline
# ---------------------------------------------------------------------------


async def test_fl43_renewals_are_staggered_per_environment() -> None:
    """FL-43: initial renewals stagger across [T/6, T/3) and steady state runs at T/3."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(42), time_to_live_s=90.0
        )
    )
    try:
        ids = []
        for i in range(10):
            inst = await driver.acquire_async("default-template", "run-1")
            ids.append(inst.instance_id)

        first_dues = [driver._ttl._entries[aid].next_due_at for aid in ids]
        assert all(1015.0 <= due < 1030.0 for due in first_dues)
        assert len(set(round(d, 4) for d in first_dues)) > 1

        # Advance past first window; record each env's completion and verify next_due_at = completion + 30s.
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 10)
        for aid in ids:
            entry = driver._ttl._entries[aid]
            assert entry.next_due_at == pytest.approx(entry.last_renewed_at + 30.0)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl43_slow_retried_create_anchors_ttl_to_create_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-43: slow/retried create anchors last_renewed_at to pre-create timestamp."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    attempts = 0
    orig_create = client.create

    async def slow_retried_create(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            clock.advance(10.0)
            await orig_create(*args, **kwargs)
            raise RuntimeError("transient connection reset after server created actor")
        clock.advance(10.0)
        raise RuntimeError("AlreadyExists: environment already exists")

    monkeypatch.setattr(client, "create", slow_retried_create)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        inst = await driver.acquire_async("default-template", "run-1")
        entry = driver._ttl._entries[inst.instance_id]
        # Anchored to pre-create 1000.0 even though create finished at 1020.0.
        assert entry.last_renewed_at == pytest.approx(1000.0)
        assert entry.next_due_at >= 1020.0
        # Advancing just 10 s reaches 1030.0 (= 1000.0 + 30.0), triggering first renewal.
        clock.advance(10.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl43_renewal_call_uses_bounded_wait_for_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """FL-43: renewal wraps Client.set_time_to_live in asyncio.wait_for with timeout=10s."""
    assert RENEWAL_CALL_TIMEOUT_S == 10.0
    assert RENEWAL_CALL_TIMEOUT_S < MIN_TIME_TO_LIVE_S / 3.0
    assert "timeout" not in inspect.signature(Client.set_time_to_live).parameters

    seen_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def _spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        return await real_wait_for(aw, timeout=timeout)

    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        # 1. Confirm default RENEWAL_CALL_TIMEOUT_S=10.0 passed to wait_for.
        inst = await driver.acquire_async("default-template", "run-1")
        monkeypatch.setattr(_ttl_mod.asyncio, "wait_for", _spy_wait_for)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert any(t == 10.0 for t in seen_timeouts)

        # 2. Hanging call hits timeout, triggers retry, and succeeds once unstuck.
        monkeypatch.setattr(_ttl_mod, "RENEWAL_CALL_TIMEOUT_S", 0.02)
        client.ttl_hang_ids.add(inst.instance_id)
        clock.advance(30.0)
        await _wait_until(lambda: driver._ttl._entries[inst.instance_id].consecutive_failures >= 1)
        client.ttl_hang_ids.clear()
        clock.advance(1.5)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl43_inflight_renewals_are_capped() -> None:
    """FL-43: default concurrency cap of 16 bounds concurrent SetEnvironmentTimeToLive RPCs."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    client.ttl_gate = asyncio.Event()
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        for _ in range(24):
            await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: client.active_ttl_calls == 16)
        await asyncio.sleep(0.02)
        assert client.max_active_ttl_calls == 16
        client.ttl_gate.set()
        await _wait_until(lambda: len(client.ttl_calls) == 24)
        assert client.max_active_ttl_calls == 16
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl43_late_renewals_order_by_earliest_deadline() -> None:
    """FL-43: capped dispatch prioritizes overdue entries by earliest expiration deadline."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(0),
            time_to_live_s=90.0,
            renewal_concurrency=1,
        )
    )
    try:
        e_ok = await driver.acquire_async("default-template", "run-1")
        e_mid = await driver.acquire_async("default-template", "run-1")
        e_late = await driver.acquire_async("default-template", "run-1")

        # Adjust deadlines on the loop: earliest expiration (last_renewed_at + ttl_s) first.
        entries = driver._ttl._entries
        entries[e_ok.instance_id].last_renewed_at = 960.0
        entries[e_ok.instance_id].next_due_at = 990.0
        entries[e_mid.instance_id].last_renewed_at = 940.0
        entries[e_mid.instance_id].next_due_at = 990.0
        entries[e_late.instance_id].last_renewed_at = 920.0
        entries[e_late.instance_id].next_due_at = 990.0

        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 3)
        assert [c[0] for c in client.ttl_calls] == [
            e_late.instance_id,
            e_mid.instance_id,
            e_ok.instance_id,
        ]
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


# ---------------------------------------------------------------------------
# FL-44: Backoff, log rate-limiting, recovery log, and late renewal accounting
# ---------------------------------------------------------------------------


async def test_fl44_failed_renewal_retries_with_jittered_backoff_until_success() -> None:
    """FL-44: failed renewals retry with jittered exponential backoff capped at 5s."""
    assert RENEWAL_MAX_BACKOFF_S == 5.0
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(7), time_to_live_s=90.0
        )
    )
    try:
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        client.ttl_fail_queue[aid] = [RuntimeError(f"err-{i}") for i in range(5)]

        expected_bounds = [(0.5, 1.0), (1.0, 2.0), (2.0, 4.0), (2.5, 5.0), (2.5, 5.0)]
        clock.advance(30.0)
        for attempt, (lo, hi) in enumerate(expected_bounds, start=1):
            await _wait_until(lambda a=attempt: driver._ttl._entries[aid].consecutive_failures == a)
            entry = driver._ttl._entries[aid]
            delta = entry.next_due_at - clock.now()
            assert lo <= delta <= hi
            clock.set(entry.next_due_at)

        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert driver._ttl._entries[aid].consecutive_failures == 0

        # M1: very high consecutive failure count never raises OverflowError.
        entry = driver._ttl._entries[aid]
        entry.consecutive_failures = 2000
        client.ttl_fail_queue[aid] = [RuntimeError("late-err")]
        clock.advance(30.0)
        await _wait_until(lambda: entry.consecutive_failures == 2001)
        assert 2.5 <= entry.next_due_at - clock.now() <= 5.0
        clock.set(entry.next_due_at)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl44_repeated_renewal_failures_rate_limit_logs(caplog: pytest.LogCaptureFixture) -> None:
    """FL-44: first warning immediate, per-env debug, summary once per T/3, info recovery."""
    caplog.set_level(logging.DEBUG, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=180.0
        )
    )
    try:
        e1 = (await driver.acquire_async("default-template", "run-1")).instance_id
        e2 = (await driver.acquire_async("default-template", "run-1")).instance_id
        err = RuntimeError("apiserver busy")
        client.ttl_always_fail[e1] = err
        client.ttl_always_fail[e2] = err

        # Initial failure emits immediate WARNING (T=180 -> T/3=60, 2T/3=120).
        clock.advance(60.0)
        await _wait_until(
            lambda: sum(
                1
                for r in caplog.records
                if r.levelno == logging.WARNING and "apiserver busy" in r.message
            )
            == 1
            and client.ttl_attempt_count >= 2
        )
        # Several failures inside T/3 (60s) do NOT emit extra WARNINGs (only DEBUG).
        for _ in range(3):
            before_attempts = client.ttl_attempt_count
            clock.advance(5.0)
            await _wait_until(lambda b=before_attempts: client.ttl_attempt_count >= b + 2)
        warns = [
            r
            for r in caplog.records
            if r.levelno == logging.WARNING and "apiserver busy" in r.message
        ]
        debugs = [r for r in caplog.records if r.levelno == logging.DEBUG]
        assert len(warns) == 1
        assert len(debugs) >= 2
        attempts_before_summary = client.ttl_attempt_count - 1

        # Once >= T/3 (60s) has elapsed, one fleet summary WARNING emits.
        clock.advance(45.0)
        await _wait_until(
            lambda: sum(
                1
                for r in caplog.records
                if r.levelno == logging.WARNING and "apiserver busy" in r.message
            )
            == 2
            and client.ttl_attempt_count >= attempts_before_summary + 2
        )
        summary_msg = [
            r.message
            for r in caplog.records
            if r.levelno == logging.WARNING and "apiserver busy" in r.message
        ][-1]
        assert "2 environment(s)" in summary_msg
        assert "failed attempts" in summary_msg
        assert "RuntimeError: apiserver busy" in summary_msg

        # A failure immediately following the summary warning is suppressed.
        before_suppressed = client.ttl_attempt_count
        clock.advance(5.0)
        await _wait_until(lambda: client.ttl_attempt_count >= before_suppressed + 2)
        assert (
            sum(
                1
                for r in caplog.records
                if r.levelno == logging.WARNING and "apiserver busy" in r.message
            )
            == 2
        )

        # Recovery logs one INFO line.
        client.ttl_always_fail.clear()
        clock.advance(6.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        infos = [
            r
            for r in caplog.records
            if r.levelno == logging.INFO and "recovered" in r.message.lower()
        ]
        assert len(infos) == 1
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


def test_fl44_late_renewal_warns_and_counts(caplog: pytest.LogCaptureFixture) -> None:
    """FL-44: renewal > 2T/3 logs WARNING, increments Prometheus counter and RunReport."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        base_late = _prom_sample("ate_env_fleet_ttl_late_renewals_total", backend="substrate")
        with fleet.observer.run("none", backend="substrate") as report:
            h = fleet.acquire(Task(id="t1", image=IMG))
            # Jump past 2*T/3 = 60.0s before renewal fires.
            clock.advance(65.0)
            _wait_until_sync(lambda: len(client.ttl_calls) == 1)
            fleet.release(h)
        assert any("2T/3" in r.message for r in caplog.records if r.levelno == logging.WARNING)
        if base_late is not None:
            assert (
                _prom_sample("ate_env_fleet_ttl_late_renewals_total", backend="substrate")
                == base_late + 1
            )
        assert report.ttl_late_renewals == 1
        assert report.to_dict()["ttl"]["late_renewals"] == 1
        assert "ttl:" in report.summary()
    finally:
        fleet.teardown()
        fleet.close()


# ---------------------------------------------------------------------------
# FL-45: NotFound handling and silent removal races
# ---------------------------------------------------------------------------


def test_fl45_not_found_stops_renewing_warns_with_state_and_counts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-45: NotFound removes id, logs distinct held/pooled warnings, increments counters and report."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        base_held = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
        )
        base_pooled = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
        )
        with fleet.observer.run("none", backend="substrate") as report:
            fleet.warm_image(IMG, replicas=1)
            pooled_id = next(iter(driver._ttl._entries))
            h_held = fleet.acquire(Task(id="held", image=IMG2))
            held_id = h_held.sandbox_id

            client.environments.pop(pooled_id)
            client.environments.pop(held_id)
            clock.advance(35.0)
            _wait_until_sync(lambda: driver._ttl._entries == {})

            # Further advances trigger no renewals.
            before_calls = len(client.ttl_calls)
            clock.advance(100.0)
            time.sleep(0.02)
            assert len(client.ttl_calls) == before_calls

        msgs = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("active rollout" in m and held_id in m for m in msgs)
        assert any("warm-pool" in m.lower() and pooled_id in m for m in msgs)
        if base_held is not None:
            assert _prom_sample(
                "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
            ) == base_held + 1
        if base_pooled is not None:
            assert _prom_sample(
                "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
            ) == base_pooled + 1
        assert report.ttl_lost_held == 1
        assert report.ttl_lost_pooled == 1
        assert report.to_dict()["ttl"] == {
            "late_renewals": 0,
            "lost_held": 1,
            "lost_pooled": 1,
        }
    finally:
        fleet.teardown()
        fleet.close()


async def test_fl45_not_found_for_removed_id_is_silent(caplog: pytest.LogCaptureFixture) -> None:
    """FL-45: in-flight renewal returning NotFound after delete/teardown logs nothing and counts 0."""
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.observability import Observer

    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    client.ttl_gate = asyncio.Event()
    client.ttl_started = asyncio.Event()
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    reg = None
    try:
        from prometheus_client import CollectorRegistry

        reg = CollectorRegistry()
    except ImportError:
        pass
    obs = Observer(ObservabilityConfig(enable_metrics=(reg is not None)), registry=reg)
    driver.observer = obs
    try:
        with obs.run("none", backend="substrate") as report:
            inst = await driver.acquire_async("default-template", "run-1")
            aid = inst.instance_id
            clock.advance(30.0)
            await asyncio.wait_for(client.ttl_started.wait(), timeout=2.0)

            # Delete pops environment (so set_time_to_live will raise NotFoundError) AND removes from _ttl.
            await driver.release_async(aid, recycle=False)
            client.ttl_gate.set()
            await asyncio.sleep(0.02)

        assert [r for r in caplog.records if r.levelno == logging.WARNING] == []
        assert report.ttl_lost_held == 0
        assert report.ttl_lost_pooled == 0
        if reg is not None:
            assert (
                reg.get_sample_value(
                    "ate_env_fleet_ttl_lost_environments_total",
                    {"backend": "substrate", "state": "held"},
                )
                or 0.0
            ) == 0.0
            assert (
                reg.get_sample_value(
                    "ate_env_fleet_ttl_lost_environments_total",
                    {"backend": "substrate", "state": "pooled"},
                )
                or 0.0
            ) == 0.0
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


# ---------------------------------------------------------------------------
# FL-46: Exception isolation and done-callback automatic restart
# ---------------------------------------------------------------------------


async def test_fl46_renewal_exception_does_not_stop_other_ids() -> None:
    """FL-46: unexpected exception on one id leaves other ids renewing."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        bad = (await driver.acquire_async("default-template", "run-1")).instance_id
        good = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.ttl_always_fail[bad] = RuntimeError("unexpected boom")

        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == good for c in client.ttl_calls))
        clock.advance(30.0)
        await _wait_until(lambda: sum(1 for c in client.ttl_calls if c[0] == good) >= 2)
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


async def test_fl46_done_callback_logs_error_and_restarts_immediately(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46: unexpected task cancellation or failure logs ERROR and restarts renewal task."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        first_task = driver._ttl._task
        assert first_task is not None

        # 1. External unexpected cancel triggers done callback restart without new fleet call.
        first_task.cancel()
        await _wait_until(
            lambda: driver._ttl._task is not None and driver._ttl._task is not first_task
        )
        second_task = driver._ttl._task
        assert any(r.levelno == logging.ERROR for r in caplog.records)

        # 2. Unhandled exception inside _run_loop triggers done callback restart too.
        caplog.clear()
        orig_clock = driver._ttl._clock
        boom = {"raised": False}

        def _flaky_clock() -> float:
            if not boom["raised"]:
                boom["raised"] = True
                raise RuntimeError("loop crash")
            return orig_clock()

        driver._ttl._clock = _flaky_clock
        assert driver._ttl._wake is not None
        driver._ttl._wake.set()
        await _wait_until(
            lambda: driver._ttl._task is not None and driver._ttl._task is not second_task
        )
        assert any(r.levelno == logging.ERROR for r in caplog.records)

        # Recovered task renews aid on schedule.
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()


# ---------------------------------------------------------------------------
# FL-47: Capacity warning on setup() and run()
# ---------------------------------------------------------------------------


def test_fl47_setup_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-47: setup logs one WARNING when 3*N/T > 25, mentioning single default ate-env-api replica."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")

    # 3 * 1000 / 90 = 33.33 writes/s > 25 -> warns once.
    f_high = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=1000,
            max_warmpool_replicas=0,
        )
    )
    try:
        caplog.clear()
        f_high.setup([Task(id="t1", image="repo-img")])
        warns = [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]
        assert len(warns) == 1
        assert "ate-env-api" in warns[0].message
        assert "50 QPS" in warns[0].message
    finally:
        f_high.teardown()
        f_high.close()

    # 3 * 10 / 90 = 0.33 writes/s <= 25 -> no warning.
    f_low = SandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=90.0, max_concurrent=10, max_warmpool_replicas=2)
    )
    try:
        caplog.clear()
        f_low.setup([Task(id="t1", image="repo-img")])
        assert [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message] == []
    finally:
        f_low.teardown()
        f_low.close()

    # Anti-double-count: max_concurrent=500 + warm_replicas=500 -> max(500, 500) -> 16.7/s <= 25 -> no warning.
    f_no_double = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=500,
            max_warmpool_replicas=500,
            warm_per_task=True,
        )
    )
    try:
        caplog.clear()
        f_no_double.setup([Task(id=f"t-{i}", image="repo-img") for i in range(500)])
        assert [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message] == []
    finally:
        f_no_double.teardown()
        f_no_double.close()

    # warm_replicas > concurrency: max_concurrent=10, warm_replicas=800 -> 26.7/s > 25 -> warns once.
    f_warm_high = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=10,
            max_warmpool_replicas=800,
            warm_per_task=True,
        )
    )
    try:
        caplog.clear()
        f_warm_high.setup([Task(id=f"t-{i}", image="repo-img") for i in range(800)])
        warns = [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]
        assert len(warns) == 1
    finally:
        f_warm_high.teardown()
        f_warm_high.close()


def test_fl47_run_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-47: sliding, pipelined, none, and naive strategies each warn once (no double count)."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    for strat in ("sliding", "pipelined", "none", "naive"):
        fleet = SandboxFleet(
            FleetConfig(
                backend="mock",
                strategy=strat,
                time_to_live_s=90.0,
                max_concurrent=1000,
                max_warmpool_replicas=0,
            )
        )
        try:
            fleet.load_tasks([Task(id="t1", image="repo-img")])
            caplog.clear()
            fleet.run(lambda _task, _h: "ok", concurrency=800)
            warns = [
                r
                for r in caplog.records
                if r.levelno == logging.WARNING and "writes/s" in r.message
            ]
            assert len(warns) == 1, strat
        finally:
            fleet.teardown()
            fleet.close()

    # Anti-double-count in run() for strategy="none" (500 concurrent + 500 warm -> no warn).
    f_none_nodouble = SandboxFleet(
        FleetConfig(backend="mock", strategy="none", time_to_live_s=90.0, max_concurrent=500)
    )
    try:
        f_none_nodouble.warm_image("repo-img", replicas=500)
        f_none_nodouble.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        f_none_nodouble.run(lambda _t, _h: "ok", concurrency=500)
        assert [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message] == []
    finally:
        f_none_nodouble.teardown()
        f_none_nodouble.close()

    # warm_replicas > concurrency in run() ("none"): concurrency=10, warm=800 -> warns once.
    f_none_warm = SandboxFleet(
        FleetConfig(backend="mock", strategy="none", time_to_live_s=90.0, max_concurrent=10)
    )
    try:
        f_none_warm.warm_image("repo-img", replicas=800)
        f_none_warm.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        f_none_warm.run(lambda _t, _h: "ok", concurrency=10)
        assert len([r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]) == 1
    finally:
        f_none_warm.teardown()
        f_none_warm.close()

    # L4: run_naive warns when setup() was below threshold (max_concurrent=10) and concurrency=800 > 25/s.
    f_naive_conc = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="naive",
            time_to_live_s=90.0,
            max_concurrent=10,
            max_warmpool_replicas=0,
        )
    )
    try:
        f_naive_conc.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        f_naive_conc.run(lambda _t, _h: "ok", concurrency=800)
        assert len([r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]) == 1
    finally:
        f_naive_conc.teardown()
        f_naive_conc.close()


# ---------------------------------------------------------------------------
# FL-48: Teardown/close lifecycle, shared driver, signal hooks, and reuse
# ---------------------------------------------------------------------------


def test_fl48_teardown_and_close_cancel_renewal_and_stop_thread() -> None:
    """FL-48: dedicated renewal thread starts on create, teardown cancels task, close stops thread/client."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False)
        )
        try:
            assert _ttl_thread_names() == []
            fleet.acquire(Task(id="t1", image=IMG))
            assert len(_ttl_thread_names()) == 1
            assert fleet.backend._ttl._task is not None
            _wait_until_sync(lambda: fleet.backend._ttl._client is not None)

            fleet.teardown()
            assert fleet.backend._ttl._entries == {}
            assert fleet.backend._ttl._task is None

            fleet.close()
            assert _ttl_thread_names() == []
            assert fleet.backend._ttl._runner is None
            assert fleet.backend._ttl._client is None
        finally:
            fleet.close()


def test_fl48_failed_teardown_deletes_are_not_renewed() -> None:
    """FL-48: environments whose teardown delete failed are never renewed afterwards."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        h = fleet.acquire(Task(id="t1", image=IMG))
        client.delete_fail_ids.add(h.sandbox_id)
        with pytest.raises(InfrastructureError):
            fleet.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None
        before = len(client.ttl_calls)
        clock.advance(120.0)
        time.sleep(0.02)
        assert len(client.ttl_calls) == before
    finally:
        client.delete_fail_ids.clear()
        fleet.close()


def test_fl48_teardown_keeps_renewal_running_for_other_run_ids(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: run A teardown removes run A + pooled run B ids silently while keeping run B active."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet_a = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    fleet_b = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        ha = fleet_a.acquire(Task(id="a1", image=IMG))
        fleet_b.warm_image(IMG2, replicas=1)
        hb = fleet_b.acquire(Task(id="b1", image=IMG))
        assert len(driver._ttl._entries) == 3

        fleet_a.teardown()
        assert list(driver._ttl._entries) == [hb.sandbox_id]
        assert driver._ttl._task is not None
        assert [r for r in caplog.records if r.name == "ate_env_rl.backend.substrate.ttl"] == []

        client.ttl_calls.clear()
        clock.advance(30.0)
        _wait_until_sync(lambda: len(client.ttl_calls) == 1)
        assert [c[0] for c in client.ttl_calls] == [hb.sandbox_id]
        assert ha.sandbox_id not in client.environments

        fleet_b.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None
    finally:
        driver.close()


def test_fl48_caller_loop_runner_and_signal_handler_cancel() -> None:
    """FL-48: caller loop_runner stays open after teardown; SIGTERM while holding fleet._lock does not deadlock."""
    # Part A: caller-supplied loop_runner
    runner = LoopRunner("caller-loop")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, loop_runner=runner, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        fleet.acquire(Task(id="t1", image=IMG))
        assert driver._ttl._task is not None
        fleet.teardown()
        assert driver._ttl._task is None
        assert runner.run(asyncio.sleep(0, result="alive")) == "alive"
    finally:
        fleet.close()
        assert runner.run(asyncio.sleep(0, result="still-alive")) == "still-alive"
        runner.stop()

    # Part B: SIGTERM on owned-client fleet against _GrpcServerThread while holding fleet._lock
    script = textwrap.dedent("""
        import logging, os, signal, time
        from ate_env_rl import FleetConfig, SandboxFleet, Task
        from tests.test_fleet_time_to_live import _GrpcServerThread, IMG

        err_records = []

        class _ErrHandler(logging.Handler):
            def emit(self, record):
                if record.levelno >= logging.ERROR:
                    err_records.append(record.getMessage())

        logging.getLogger("ate_env_rl").addHandler(_ErrHandler())
        prior_calls = []

        def _prior_handler(signum, frame):
            prior_calls.append(signum)

        signal.signal(signal.SIGTERM, _prior_handler)
        with _GrpcServerThread(environment_store=True) as srv:
            fleet = SandboxFleet(
                FleetConfig(
                    backend="substrate",
                    endpoint=srv.endpoint,
                    time_to_live_s=90.0,
                    exit_hooks=True,
                    preflight=False,
                )
            )
            h = fleet.acquire(Task(id="t1", image=IMG))
            assert ("ate-env", h.sandbox_id) in srv.service.environments
            with fleet._lock:
                os.kill(os.getpid(), signal.SIGTERM)
                for _ in range(50):
                    time.sleep(0.002)
            assert prior_calls == [signal.SIGTERM], prior_calls
            assert srv.service.environments == {}, srv.service.environments
            assert fleet.backend._ttl._task is None
            assert err_records == [], err_records
            fleet.close()
        print("OK", flush=True)
    """)
    client_dir = pathlib.Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    parts = [str(client_dir), str(client_dir / "src")]
    if existing_pp:
        parts.append(existing_pp)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    res = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
        cwd=client_dir,
        env=env,
    )
    assert res.returncode == 0, res.stderr
    assert "OK" in res.stdout


async def test_fl48_interleaved_reap_on_other_run_keeps_new_held_create_tracked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: reap('run-A') between create() and track_async() on shared driver keeps run-B tracked."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    try:
        inst_a = await driver.acquire_async("default-template", "run-A")
        assert inst_a.instance_id in driver._ttl._entries

        reap_after_create = asyncio.Event()
        orig_track = driver._ttl.track_async

        async def _track_with_interleaved_reap(*args: Any, **kwargs: Any) -> None:
            if not reap_after_create.is_set():
                reap_after_create.set()
                await driver.reap_async("run-A")
            await orig_track(*args, **kwargs)

        monkeypatch.setattr(driver._ttl, "track_async", _track_with_interleaved_reap)

        inst_b = await driver.acquire_async("default-template", "run-B")
        assert reap_after_create.is_set()
        assert inst_b.instance_id in driver._ttl._entries
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == inst_b.instance_id for c in client.ttl_calls))
    finally:
        await driver.reap_async("run-A")
        await driver.reap_async("run-B")
        await driver.close_async()


async def test_fl48_call_on_loop_unblocks_when_runner_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: in-flight cross-thread _call_on_loop resolves cleanly when close_sync stops runner."""
    clock = _FakeClock(1000.0)
    with _GrpcServerThread(environment_store=True) as grpc_srv:
        driver = clock.attach(
            SubstrateBackendDriver(
                api_endpoint=grpc_srv.endpoint,
                clock=clock.now,
                rng=random.Random(0),
                time_to_live_s=90.0,
            )
        )
        try:
            runner = driver._ttl._ensure_owned_runner()
            assert runner is not None
            queued = threading.Event()
            orig_call_soon = runner.loop.call_soon_threadsafe
            dropped_once = False

            # Drop only the _call_on_loop callback so runner.stop() / shutdown
            # still execute normally and resolve _pending_calls.
            def _drop_first(cb: Any, *args: Any, **kwargs: Any) -> Any:
                nonlocal dropped_once
                if not dropped_once:
                    dropped_once = True
                    queued.set()
                    return None
                return orig_call_soon(cb, *args, **kwargs)

            monkeypatch.setattr(runner.loop, "call_soon_threadsafe", _drop_first)

            call_task = asyncio.create_task(
                driver._ttl._call_on_loop(lambda: "should-unblock-on-close")
            )
            assert await asyncio.to_thread(queued.wait, 5.0)
            assert bool(driver._ttl._pending_calls)

            await asyncio.to_thread(driver.close)
            result = await asyncio.wait_for(call_task, timeout=5.0)
            assert result is None
        finally:
            driver.close()


async def test_fl48_call_on_loop_cancel_before_invoke_has_no_invalid_state_error() -> None:
    """FL-48: cancelling _call_on_loop around _invoke never raises InvalidStateError on the loop."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    from ate_env_rl.loop_runner import LoopRunner

    runner = LoopRunner("ttl-cancel-race-test")
    loop_exceptions: list[dict[str, Any]] = []
    runner.loop.set_exception_handler(lambda _loop, ctx: loop_exceptions.append(ctx))
    driver._ttl._owns_client = True
    driver._ttl._runner = runner
    driver._ttl._loop = runner.loop
    try:
        for _ in range(25):
            gate_entered = threading.Event()
            release_gate = threading.Event()
            runner.loop.call_soon_threadsafe(
                lambda e=gate_entered, g=release_gate: (e.set(), g.wait(timeout=2.0))
            )
            assert gate_entered.wait(timeout=2.0)

            task = asyncio.create_task(driver._ttl._call_on_loop(lambda: True))
            await _wait_until(lambda: bool(driver._ttl._pending_calls))
            fut = next(iter(driver._ttl._pending_calls))
            fut.cancel()
            release_gate.set()
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.CancelledError:
                pass
            runner.run(asyncio.sleep(0))
        assert loop_exceptions == [], loop_exceptions
    finally:
        driver._ttl._owns_client = False
        driver._ttl._runner = None
        driver._ttl._loop = None
        runner.stop()
        await driver.close_async()


def test_fl48_reuse_after_teardown_renews_new_creates_only() -> None:
    """FL-48: reusing fleet after teardown restarts renewal lazily for new creates only."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        h1 = fleet.acquire(Task(id="t1", image=IMG))
        fleet.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None

        client.ttl_calls.clear()
        h2 = fleet.acquire(Task(id="t2", image=IMG))
        assert list(driver._ttl._entries) == [h2.sandbox_id]
        clock.advance(30.0)
        _wait_until_sync(lambda: len(client.ttl_calls) == 1)
        assert [c[0] for c in client.ttl_calls] == [h2.sandbox_id]
        assert h1.sandbox_id not in {c[0] for c in client.ttl_calls}
    finally:
        fleet.teardown()
        fleet.close()
