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
import contextlib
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
from collections.abc import AsyncIterator, Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc
import grpc.aio
import pytest

import ate_env_rl.backend._ttl as _ttl_mod
from ate_env_rl import FleetConfig, ObservabilityConfig, SandboxFleet, Task
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import (
    RENEWAL_CALL_TIMEOUT_S,
    RENEWAL_MAX_BACKOFF_S,
    SubstrateBackendDriver,
)
from ate_env_rl.client import DEFAULT_ATESPACE, Client
from ate_env_rl.config import MAX_TIME_TO_LIVE_S, MIN_TIME_TO_LIVE_S, ValidationError
from ate_env_rl.errors import (
    FailedPreconditionError,
    InfrastructureError,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxStartError,
)
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.observability import Observer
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
    """Deterministic in-memory Client double for fleet/driver TTL tests."""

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
        self.closed = False

    async def server_info(self) -> ServerInfo:
        self.server_info_calls += 1
        if self.unimplemented_server_info:
            raise RpcError("GetServerInfo unimplemented", grpc.StatusCode.UNIMPLEMENTED)
        features = ("time_to_live", "labels") if self.environment_store else ()
        return ServerInfo(
            server="sandboxenv-rl", version="fake", substrate_version="fake", features=features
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
            raise FailedPreconditionError(
                "time_to_live needs the environment store, and this server runs without it "
                '(ate-env-api --environment-store=configmaps; GetServerInfo lists "time_to_live" '
                "when it is on)"
            )
        self.created.append(
            {
                "id": id,
                "template_name": template_name,
                "time_to_live": time_to_live,
                "egress_policy": egress_policy,
            }
        )
        now = datetime.now(timezone.utc)
        exp = now + timedelta(seconds=float(time_to_live)) if time_to_live is not None else None
        self.environments[id] = EnvironmentInfo(
            id=id,
            atespace=atespace,
            template=Template(name=template_name or "default", atespace=atespace),
            status=EnvironmentStatus.RUNNING,
            create_time=now,
            expire_time=exp,
        )
        return _FakeEnvHandle(id, self)

    async def suspend(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> None:
        if self.suspend_entered is not None:
            self.suspend_entered.set()
        if self.suspend_gate is not None:
            await self.suspend_gate.wait()
        if id in self.suspend_fail_ids:
            raise RuntimeError(f"suspend failed for {id}")
        if id not in self.environments:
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
            if self.ttl_gate is not None:
                await self.ttl_gate.wait()
            queue = self.ttl_fail_queue.get(id)
            if queue:
                raise queue.pop(0)
            if id in self.ttl_always_fail:
                raise self.ttl_always_fail[id]
            info = self.environments.get(id)
            if info is None:
                raise NotFoundError(f"environment {id!r} not found")
            ttl_s = float(
                time_to_live.total_seconds()
                if isinstance(time_to_live, timedelta)
                else time_to_live
            )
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


@contextlib.asynccontextmanager
async def _ttl_driver(
    *,
    ttl: float | None = 90.0,
    environment_store: bool = True,
    renewal_concurrency: int = 16,
    seed: int = 0,
) -> AsyncIterator[tuple[SubstrateBackendDriver, _FakeTtlClient, _FakeClock]]:
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=environment_store, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(seed),
            time_to_live_s=ttl,
            renewal_concurrency=renewal_concurrency,
        )
    )
    try:
        yield driver, client, clock
    finally:
        client.delete_fail_ids.clear()
        await driver.reap_async("run-1")
        await driver.close_async()


@contextlib.contextmanager
def _ttl_fleet(
    *,
    ttl: float | None = 90.0,
    environment_store: bool = True,
    unimplemented_server_info: bool = False,
    preflight: bool = False,
    seed: int = 0,
    driver_ttl: float | None = None,
) -> Iterator[tuple[SandboxFleet, SubstrateBackendDriver, _FakeTtlClient, _FakeClock]]:
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(
        environment_store=environment_store,
        unimplemented_server_info=unimplemented_server_info,
        clock=clock,
    )
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(seed),
            time_to_live_s=driver_ttl if driver_ttl is not None else ttl,
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=ttl, preflight=preflight),
        driver=driver,
    )
    try:
        yield fleet, driver, client, clock
    finally:
        client.delete_fail_ids.clear()
        try:
            fleet.teardown()
        finally:
            fleet.close()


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
    assert MAX_TIME_TO_LIVE_S == 315_576_000_000.0
    assert FleetConfig().time_to_live_s is None

    for val in (90, 90.0, 180.5, MAX_TIME_TO_LIVE_S):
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
        MAX_TIME_TO_LIVE_S + 1.0,
        1e300,
        10**400,
    ):
        with pytest.raises(ValidationError) as exc:
            FleetConfig(time_to_live_s=bad)  # type: ignore[arg-type]
        assert str(int(MIN_TIME_TO_LIVE_S)) in str(exc.value)
        assert f"{MAX_TIME_TO_LIVE_S:g}" in str(exc.value)
    with pytest.raises(ValidationError):
        SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=1e300)
    with pytest.raises(ValidationError):
        FleetConfig.from_dict({"time_to_live_s": 89.9})


def test_fl36_unset_time_to_live_sends_nothing_and_skips_renewal() -> None:
    """FL-36: unset time_to_live_s skips GetServerInfo, sends no field, spawns no renewal."""
    with _GrpcServerThread(environment_store=False) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, preflight=False, max_warmpool_replicas=1
            )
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
            assert all(not req.HasField("time_to_live") for req in srv.service.create_requests)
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
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False
            )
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
            fleet.setup(
                [
                    Task(id="t-none", image=IMG),
                    Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
                    Task(id="t-pypi", image=IMG, egress_policy=PYPI),
                ]
            )
            fleet.warm_images([IMG2], replicas=1, egress_policy=PYPI)
            fleet.warm_image(IMG2, replicas=1, egress_policy=DENY_ALL)
            fleet.set_pool_replicas(IMG2, 2, egress_policy=None)
            assert len(srv.service.create_requests) == 7
            assert all(
                req.time_to_live.ToTimedelta() == timedelta(seconds=150)
                for req in srv.service.create_requests
            )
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
        fleet.setup(
            [
                Task(id="t-none", image=IMG),
                Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
                Task(id="t-pypi", image=IMG, egress_policy=PYPI),
            ]
        )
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
    """FL-37: store/TTL FailedPreconditionError keeps store context, never ActorTemplate."""
    with _ttl_fleet(ttl=120.0) as (fleet, _drv, client, _clk):
        fleet.preflight()
        client.environment_store = False

        for fn in (
            lambda: fleet.acquire(Task(id="cold", image=IMG)),
            lambda: fleet.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "ActorTemplate" not in msg
            assert "environment store" in msg.lower() or "time_to_live" in msg.lower()

        # Non-store FailedPreconditionError still names ActorTemplate.
        client.environment_store = True
        client.create_fail_precondition = "template missing or invalid"
        with pytest.raises(SandboxStartError) as exc_tmpl:
            fleet.acquire(Task(id="tmpl-err", image=IMG))
        assert "ActorTemplate" in str(exc_tmpl.value)

    # Store-off FailedPreconditionError when ttl is None stays neutral (never formats None).
    with _ttl_fleet(ttl=None) as (fleet_no_ttl, _drv2, client_no_ttl, _clk2):
        client_no_ttl.create_fail_precondition = (
            "labels needs the environment store, and this server runs without it "
            '(ate-env-api --environment-store=configmaps; GetServerInfo lists "labels" when it is on)'
        )
        for fn in (
            lambda: fleet_no_ttl.acquire(Task(id="cold-no-ttl", image=IMG)),
            lambda: fleet_no_ttl.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "ActorTemplate" not in msg
            assert "time_to_live=None" not in msg
            assert "needs the environment store, and this server runs without it" in msg


# ---------------------------------------------------------------------------
# FL-38: Init makes no RPC; preflight/setup require GetServerInfo time_to_live
# ---------------------------------------------------------------------------


def test_fl38_init_makes_no_rpc() -> None:
    """FL-38: SandboxFleet.__init__ with time_to_live_s makes no RPCs."""
    client = _FakeTtlClient(environment_store=False)
    f1 = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=client),
    )
    assert client.server_info_calls == 0
    assert client.created == []
    f1.close()

    f2 = SandboxFleet(
        FleetConfig(backend="substrate", endpoint="127.0.0.1:1", time_to_live_s=120.0)
    )
    f2.close()


def test_fl38_preflight_and_setup_fail_without_feature() -> None:
    """FL-38: preflight and setup fail with PreflightError naming --environment-store=configmaps."""
    with _ttl_fleet(ttl=120.0, environment_store=False) as (fleet, _drv, client, _clk):
        for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG)])):
            with pytest.raises(PreflightError) as err:
                fn()
            assert "--environment-store=configmaps" in str(err.value)
        assert client.created == []


def test_fl38_unimplemented_server_info_fails() -> None:
    """FL-38: UNIMPLEMENTED GetServerInfo raises PreflightError naming --environment-store=configmaps."""
    with _GrpcServerThread(environment_store=False) as srv:
        srv.service.unimplemented_server_info = True
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False
            )
        )
        try:
            for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG)])):
                with pytest.raises(PreflightError) as err:
                    fn()
                assert "--environment-store=configmaps" in str(err.value)
            assert srv.service.create_requests == []
        finally:
            fleet.close()


# ---------------------------------------------------------------------------
# FL-39: Lazy check when preflight skipped, check caching, and preflight_report
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "op",
    [
        lambda f: f.acquire(Task(id="t", image=IMG)),
        lambda f: f.warm_image(IMG, replicas=1),
        lambda f: f.warm_images([IMG], replicas=1),
        lambda f: f.set_pool_replicas(IMG, 1),
    ],
    ids=["acquire", "warm_image", "warm_images", "set_pool_replicas"],
)
def test_fl39_first_create_or_warm_checks_when_preflight_skipped(op: Any) -> None:
    """FL-39: acquire, warm_image, warm_images, set_pool_replicas each fail lazily before create."""
    with _ttl_fleet(ttl=120.0, environment_store=False) as (fleet, _drv, client, _clk):
        with pytest.raises(PreflightError) as err:
            op(fleet)
        assert "--environment-store=configmaps" in str(err.value)
        assert client.created == []
        assert client.server_info_calls == 1


def test_fl39_fleet_acquire_timeout_bounds_ttl_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: fleet.acquire(..., timeout_s=0.1) bounds a stalled GetServerInfo with PreflightError."""
    client = _FakeTtlClient(environment_store=True)

    async def _stalled_server_info() -> ServerInfo:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(client, "server_info", _stalled_server_info)
    driver = SubstrateBackendDriver(client=client)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    try:
        start = time.monotonic()
        with pytest.raises(PreflightError, match="Timed out checking environment TTL support"):
            fleet.acquire(Task(id="t1", image=IMG), timeout_s=0.1)
        assert time.monotonic() - start < 2.0
        assert client.created == []
    finally:
        fleet.close()


async def test_fl39_lazy_ttl_check_obeys_acquire_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: stalled GetServerInfo during lazy check respects acquire_async(timeout_s=...)."""
    client = _FakeTtlClient(environment_store=True)

    async def _stalled_server_info() -> ServerInfo:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(client, "server_info", _stalled_server_info)
    driver = SubstrateBackendDriver(client=client, time_to_live_s=120.0)
    try:
        with pytest.raises(SandboxStartError, match="Timed out acquiring"):
            await driver.acquire_async("default-template", "run-1", timeout_s=0.05)
        assert client.created == []
    finally:
        await driver.close_async()


def test_fl39_passed_check_is_reused() -> None:
    """FL-39: GetServerInfo runs once across subsequent creates and warms."""
    with _ttl_fleet(ttl=120.0) as (fleet, _drv, client, _clk):
        h1 = fleet.acquire(Task(id="t1", image=IMG))
        fleet.warm_image(IMG, replicas=1)
        fleet.warm_images([IMG2], replicas=1)
        fleet.set_pool_replicas(IMG2, 2)
        h2 = fleet.acquire(Task(id="t2", image=IMG2))
        assert client.server_info_calls == 1
        fleet.release(h1)
        fleet.release(h2)


def test_fl39_preflight_report_reports_time_to_live_check() -> None:
    """FL-39: preflight_report reports ok, failed (never skipped) on off or UNIMPLEMENTED."""
    for store_on, unimpl, expected_status in (
        (True, False, "ok"),
        (False, False, "failed"),
        (False, True, "failed"),
    ):
        with _ttl_fleet(
            ttl=120.0, environment_store=store_on, unimplemented_server_info=unimpl
        ) as (fleet, _drv, _client, _clk):
            rep = fleet.preflight_report()
            ttl_checks = [c for c in rep.checks if c.name == "time_to_live"]
            assert len(ttl_checks) == 1
            assert ttl_checks[0].status == expected_status
            if expected_status == "ok":
                assert fleet.preflight_report(strict=True).ok
            else:
                with pytest.raises(PreflightError) as err:
                    fleet.preflight_report(strict=True)
                assert "time_to_live" in str(err.value)


def test_fl39_preflight_report_skips_on_connectivity_failure_without_mutating() -> None:
    """FL-39: skips on connectivity failure; read-only check never calls configure_time_to_live."""
    with _ttl_fleet(ttl=120.0) as (fleet_fail, _drv, client_fail, _clk):
        client_fail.preflight_fail = True
        rep = fleet_fail.preflight_report()
        by_name = {c.name: c for c in rep.checks}
        assert by_name["connectivity"].status == "failed"
        assert by_name["time_to_live"].status == "skipped"
        assert client_fail.server_info_calls == 0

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


class _MinimalDuckDriver:
    backend_name = "mock"

    def preflight(self) -> None:
        pass

    def ensure_template(self, image: str) -> str:
        return f"tmpl-{image}"

    def warm_pool(self, *args: Any, **kwargs: Any) -> None:
        pass

    def unwarm_pool(self, *args: Any, **kwargs: Any) -> None:
        pass

    def acquire(
        self, template_id: str, run_id: str, timeout_s: float = 180.0, rootfs_image: str | None = None
    ) -> RawSandboxInstance:
        return RawSandboxInstance("custom-1", template_id, "localhost", run_id)

    def release(self, instance_id: str, recycle: bool = False) -> None:
        pass

    def reap(self, run_id: str) -> int:
        return 0


class _MinimalCustomDriver(_MinimalDuckDriver, BackendDriver):
    def build_runtime(
        self, instance: RawSandboxInstance, data_plane: str = "ate_env"
    ) -> tuple[Any, None]:
        return MockRuntimeHook(), None


def _assert_driver_without_ttl_support(driver_factory: Any) -> None:
    f_unset = SandboxFleet(FleetConfig(backend="mock"), driver=driver_factory())
    f_unset.preflight()
    f_unset.release(f_unset.acquire(Task(id="t1", image=IMG)))
    f_unset.teardown()

    f_set = SandboxFleet(FleetConfig(backend="mock", time_to_live_s=120.0), driver=driver_factory())
    for fn in (
        f_set.preflight,
        lambda: f_set.acquire(Task(id="t1", image=IMG)),
        lambda: f_set.warm_image(IMG, replicas=1),
    ):
        with pytest.raises(PreflightError):
            fn()
    rep = f_set.preflight_report()
    assert any(c.name == "time_to_live" and c.status == "failed" for c in rep.checks)


def test_fl40_custom_backend_driver_works_without_ttl_and_fails_with_ttl() -> None:
    """FL-40: BackendDriver subclass without TTL methods works unset, raises PreflightError when set."""
    d = _MinimalCustomDriver()
    with pytest.raises(NotImplementedError):
        d.check_time_to_live()
    with pytest.raises(NotImplementedError):
        d.configure_time_to_live(120.0)
    _assert_driver_without_ttl_support(_MinimalCustomDriver)


def test_fl40_duck_typed_driver_without_methods_fails_with_preflight_error() -> None:
    """FL-40: duck-typed driver without TTL methods works unset and raises PreflightError when set."""
    _assert_driver_without_ttl_support(_MinimalDuckDriver)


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

    # Driver-init time_to_live_s=120.0 kept when FleetConfig.time_to_live_s is None.
    with _ttl_fleet(ttl=None, driver_ttl=120.0) as (fleet, drv2, client, _clk):
        h = fleet.acquire(Task(id="t1", image=IMG))
        assert drv2.time_to_live_s == 120.0
        assert client.server_info_calls == 1
        assert client.created[0]["time_to_live"] == 120.0
        fleet.release(h)

    # Direct-TTL driver fails lazily with PreflightError when store is off.
    with _ttl_fleet(ttl=None, driver_ttl=120.0, environment_store=False) as (
        fleet_off,
        _drv_off,
        client_off,
        _clk,
    ):
        with pytest.raises(PreflightError) as err:
            fleet_off.acquire(Task(id="t1", image=IMG))
        assert "--environment-store=configmaps" in str(err.value)
        assert client_off.server_info_calls == 1
        assert client_off.created == []

    # FleetConfig.time_to_live_s overrides driver-init time_to_live_s.
    with _ttl_fleet(ttl=180.0, driver_ttl=120.0) as (fleet3, drv3, client3, _clk):
        fleet3.preflight()
        h3 = fleet3.acquire(Task(id="t1", image=IMG))
        assert drv3.time_to_live_s == 180.0
        assert client3.created[0]["time_to_live"] == 180.0
        fleet3.release(h3)


# ---------------------------------------------------------------------------
# FL-41: Active, pooled, suspending, and recycled environment renewals
# ---------------------------------------------------------------------------


async def test_fl41_renews_active_environment() -> None:
    """FL-41: active environment is renewed at initial stagger and then steady T/3."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        assert [c[0] for c in client.ttl_calls] == [inst.instance_id, inst.instance_id]
        assert all(c[1] == 90.0 for c in client.ttl_calls)
        await driver.release_async(inst.instance_id)


async def test_fl41_configure_time_to_live_rejects_existing_untracked_actors() -> None:
    """FL-41: configure_time_to_live fails fast if driver already owns non-TTL warm or held actors."""
    async with _ttl_driver(ttl=None) as (driver, _client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)
        await driver.release_async(inst.instance_id, recycle=False)

        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)

        await driver.reap_async("run-1")
        driver.configure_time_to_live(90.0)
        assert driver.time_to_live_s == 90.0


def test_fl41_shared_driver_conflicting_ttl_fails_and_matching_ttl_succeeds() -> None:
    """FL-41: shared driver with live actors rejects a different TTL and allows matching TTL."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(SubstrateBackendDriver(client=client, clock=clock.now))
    fleet1 = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    fleet_diff = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    fleet_same = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        h1 = fleet1.acquire(Task(id="t1", image=IMG))
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            fleet_diff.preflight()
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            fleet_diff.acquire(Task(id="t-diff", image=IMG))

        fleet_same.preflight()
        h2 = fleet_same.acquire(Task(id="t-same", image=IMG))
        assert h2.sandbox_id in driver._ttl._entries
        fleet1.release(h1)
        fleet_same.release(h2)
    finally:
        fleet_same.teardown()
        fleet1.teardown()
        driver.close()


async def test_fl41_shared_driver_rejects_inflight_create_and_post_preflight_conflict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-41: configure_time_to_live fails while non-TTL create is in flight, and after post-preflight drift."""
    # Part A: non-TTL cold create in flight blocks configure_time_to_live.
    async with _ttl_driver(ttl=None) as (driver, client, _clock):
        create_entered = asyncio.Event()
        create_release = asyncio.Event()
        orig_create = client.create

        async def _gated_create(*args: Any, **kwargs: Any) -> Any:
            create_entered.set()
            await create_release.wait()
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(client, "create", _gated_create)
        acq_task = asyncio.create_task(driver.acquire_async("default-template", "run-1"))
        try:
            await asyncio.wait_for(create_entered.wait(), timeout=2.0)
            with pytest.raises(PreflightError, match="already owns environments"):
                driver.configure_time_to_live(90.0)
        finally:
            create_release.set()
            await acq_task

    # Part B: Fleet A preflights (0 live actors), Fleet B switches TTL & acquires, Fleet A acquire fails.
    clock2 = _FakeClock(1000.0)
    client2 = _FakeTtlClient(environment_store=True, clock=clock2)
    driver2 = clock2.attach(SubstrateBackendDriver(client=client2, clock=clock2.now))
    fleet_a = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver2
    )
    fleet_b = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver2
    )
    try:
        await asyncio.to_thread(fleet_a.preflight)
        assert driver2.time_to_live_s == 90.0
        hb = await asyncio.to_thread(fleet_b.acquire, Task(id="tb", image=IMG))
        assert driver2.time_to_live_s == 120.0
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            await asyncio.to_thread(fleet_a.acquire, Task(id="ta", image=IMG))
        await asyncio.to_thread(fleet_b.release, hb)
    finally:
        await asyncio.to_thread(fleet_b.teardown)
        await asyncio.to_thread(fleet_a.teardown)
        await driver2.close_async()


@pytest.mark.parametrize("wait_flag", [True, False], ids=["wait", "nowait"])
async def test_fl41_renews_pooled_and_recycled_environments(wait_flag: bool) -> None:
    """FL-41: renews during warm suspend (wait=True & wait=False), idle pool, claim, and recycle."""
    async with _ttl_driver() as (driver, client, clock):
        client.suspend_gate = asyncio.Event()
        client.suspend_entered = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=wait_flag, run_id="run-w")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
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


# ---------------------------------------------------------------------------
# FL-42: Pre-delete removal, failed-delete immediate restore, vanished warm actor
# ---------------------------------------------------------------------------


async def test_fl42_stops_renewing_before_mid_run_delete() -> None:
    """FL-42: id leaves renewal set BEFORE DeleteEnvironment completes across all delete paths."""
    async with _ttl_driver() as (driver, client, _clock):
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


async def test_fl42_restores_id_and_renews_immediately_when_mid_run_delete_fails() -> None:
    """FL-42: failed mid-run delete restores id and triggers immediate renewal without waiting T/3."""
    async with _ttl_driver() as (driver, client, _clock):
        # 1. Failed release(recycle=False) -> swallowed, actor kept & immediate renewal fires.
        aid1 = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.delete_fail_ids.add(aid1)
        await driver.release_async(aid1, recycle=False)
        assert aid1 in driver._ttl._entries
        await _wait_until(lambda: any(c[0] == aid1 for c in client.ttl_calls))

        # 2. Failed unwarm_pool.
        client.delete_fail_ids.clear()
        await driver.release_async(aid1, recycle=False)
        client.ttl_calls.clear()
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        aid2 = next(iter(driver._ttl._entries))
        client.delete_fail_ids.add(aid2)
        await driver.unwarm_pool_async("default-template")
        assert aid2 in driver._ttl._entries
        await _wait_until(lambda: any(c[0] == aid2 for c in client.ttl_calls))


def test_fl42_warm_claim_not_found_removes_id_and_counts_pooled_loss() -> None:
    """FL-42: vanished warm actor dropped on claim counts once in pooled metric and RunReport."""
    with _ttl_fleet() as (fleet, driver, client, clock):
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
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 1
            )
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
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 2
            )
        fleet.release(h2)


# ---------------------------------------------------------------------------
# FL-43: Staggering, bounded call timeout, concurrency cap, earliest deadline
# ---------------------------------------------------------------------------


async def test_fl43_renewals_are_staggered_per_environment() -> None:
    """FL-43: initial renewals stagger across [T/6, T/3) and steady state runs at T/3."""
    async with _ttl_driver(seed=42) as (driver, client, clock):
        ids = [(await driver.acquire_async("default-template", "run-1")).instance_id for _ in range(10)]
        first_dues = [driver._ttl._entries[aid].next_due_at for aid in ids]
        assert all(1015.0 <= due < 1030.0 for due in first_dues)
        assert len({round(d, 4) for d in first_dues}) > 1

        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 10)
        for aid in ids:
            entry = driver._ttl._entries[aid]
            assert entry.next_due_at == pytest.approx(entry.last_renewed_at + 30.0)


async def test_fl43_slow_retried_create_anchors_ttl_to_create_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-43: slow/retried create anchors last_renewed_at to pre-create timestamp."""
    async with _ttl_driver() as (driver, client, clock):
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
        inst = await driver.acquire_async("default-template", "run-1")
        entry = driver._ttl._entries[inst.instance_id]
        assert entry.last_renewed_at == pytest.approx(1000.0)
        assert entry.next_due_at >= 1020.0
        clock.advance(10.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)


async def test_fl43_renewal_call_uses_bounded_wait_for_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-43: renewal wraps Client.set_time_to_live in asyncio.wait_for with timeout=10s."""
    assert RENEWAL_CALL_TIMEOUT_S == 10.0
    assert RENEWAL_CALL_TIMEOUT_S < MIN_TIME_TO_LIVE_S / 3.0
    assert "timeout" not in inspect.signature(Client.set_time_to_live).parameters

    seen_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def _spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        return await real_wait_for(aw, timeout=timeout)

    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        monkeypatch.setattr(_ttl_mod, "_wait_for", _spy_wait_for)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert any(t == 10.0 for t in seen_timeouts)

        monkeypatch.setattr(_ttl_mod, "RENEWAL_CALL_TIMEOUT_S", 0.02)
        client.ttl_hang_ids.add(inst.instance_id)
        clock.advance(30.0)
        await _wait_until(lambda: driver._ttl._entries[inst.instance_id].consecutive_failures >= 1)
        client.ttl_hang_ids.clear()
        clock.advance(1.5)
        await _wait_until(lambda: len(client.ttl_calls) == 2)


async def test_fl43_inflight_renewals_are_capped() -> None:
    """FL-43: default concurrency cap of 16 bounds concurrent SetEnvironmentTimeToLive RPCs."""
    async with _ttl_driver() as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        for _ in range(24):
            await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: client.active_ttl_calls == 16)
        await asyncio.sleep(0.02)
        assert client.max_active_ttl_calls == 16
        client.ttl_gate.set()
        await _wait_until(lambda: len(client.ttl_calls) == 24)
        assert client.max_active_ttl_calls == 16


@pytest.mark.parametrize("bad", [0, -1, True, 1.5, "4"])
def test_fl43_renewal_concurrency_validation(bad: Any) -> None:
    """FL-43: renewal_concurrency rejects non-positive, bool, and non-int values."""
    with pytest.raises(ValueError, match="renewal_concurrency"):
        SubstrateBackendDriver(client=_FakeTtlClient(), renewal_concurrency=bad)


async def test_fl43_custom_renewal_concurrency_bounds_inflight() -> None:
    """FL-43: custom renewal_concurrency=4 caps concurrent SetEnvironmentTimeToLive RPCs at 4."""
    async with _ttl_driver(renewal_concurrency=4) as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        for _ in range(10):
            await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: client.active_ttl_calls == 4)
        await asyncio.sleep(0.02)
        assert client.max_active_ttl_calls == 4
        client.ttl_gate.set()
        await _wait_until(lambda: len(client.ttl_calls) == 10)
        assert client.max_active_ttl_calls == 4


async def test_fl43_late_renewals_order_by_earliest_deadline() -> None:
    """FL-43: capped dispatch prioritizes overdue entries by earliest expiration deadline."""
    async with _ttl_driver(renewal_concurrency=1) as (driver, client, clock):
        e_ok = await driver.acquire_async("default-template", "run-1")
        e_mid = await driver.acquire_async("default-template", "run-1")
        e_late = await driver.acquire_async("default-template", "run-1")

        entries = driver._ttl._entries
        for inst, last_at in ((e_ok, 960.0), (e_mid, 940.0), (e_late, 920.0)):
            entries[inst.instance_id].last_renewed_at = last_at
            entries[inst.instance_id].next_due_at = 990.0
        driver._ttl._rebuild_heaps_on_loop()

        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 3)
        assert [c[0] for c in client.ttl_calls] == [
            e_late.instance_id,
            e_mid.instance_id,
            e_ok.instance_id,
        ]


# ---------------------------------------------------------------------------
# FL-44: Backoff, log rate-limiting, recovery log, and late renewal accounting
# ---------------------------------------------------------------------------


async def test_fl44_failed_renewal_retries_with_jittered_backoff_until_success() -> None:
    """FL-44: failed renewals retry with jittered exponential backoff capped at 5s."""
    assert RENEWAL_MAX_BACKOFF_S == 5.0
    async with _ttl_driver(seed=7) as (driver, client, clock):
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.ttl_fail_queue[aid] = [RuntimeError(f"err-{i}") for i in range(5)]

        expected_bounds = [(0.5, 1.0), (1.0, 2.0), (2.0, 4.0), (2.5, 5.0), (2.5, 5.0)]
        clock.advance(30.0)
        for attempt, (lo, hi) in enumerate(expected_bounds, start=1):
            await _wait_until(lambda a=attempt: driver._ttl._entries[aid].consecutive_failures == a)
            entry = driver._ttl._entries[aid]
            assert lo <= entry.next_due_at - clock.now() <= hi
            clock.set(entry.next_due_at)

        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert driver._ttl._entries[aid].consecutive_failures == 0


async def test_fl44_repeated_renewal_failures_rate_limit_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-44: first warning immediate, per-env debug, summary once per T/3, info recovery."""
    caplog.set_level(logging.DEBUG, logger="ate_env_rl.backend.substrate.ttl")
    async with _ttl_driver(ttl=180.0) as (driver, client, clock):
        e1 = (await driver.acquire_async("default-template", "run-1")).instance_id
        e2 = (await driver.acquire_async("default-template", "run-1")).instance_id
        err = RuntimeError("apiserver busy")
        client.ttl_always_fail[e1] = err
        client.ttl_always_fail[e2] = err

        def _warn_msgs() -> list[str]:
            return [
                r.message
                for r in caplog.records
                if r.levelno == logging.WARNING and "apiserver busy" in r.message
            ]

        clock.advance(60.0)
        await _wait_until(lambda: len(_warn_msgs()) == 1 and client.ttl_attempt_count >= 2)
        for _ in range(3):
            before = client.ttl_attempt_count
            clock.advance(5.0)
            await _wait_until(lambda b=before: client.ttl_attempt_count >= b + 2)
        assert len(_warn_msgs()) == 1
        assert len([r for r in caplog.records if r.levelno == logging.DEBUG]) >= 2

        attempts_before_summary = client.ttl_attempt_count - 1
        clock.advance(45.0)
        await _wait_until(
            lambda: len(_warn_msgs()) == 2 and client.ttl_attempt_count >= attempts_before_summary + 2
        )
        summary_msg = _warn_msgs()[-1]
        assert "2 environment(s)" in summary_msg
        assert "failed attempts" in summary_msg
        assert "RuntimeError: apiserver busy" in summary_msg

        before_suppressed = client.ttl_attempt_count
        clock.advance(5.0)
        await _wait_until(lambda: client.ttl_attempt_count >= before_suppressed + 2)
        assert len(_warn_msgs()) == 2

        client.ttl_always_fail.clear()
        clock.advance(6.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        assert (
            len(
                [
                    r
                    for r in caplog.records
                    if r.levelno == logging.INFO and "recovered" in r.message.lower()
                ]
            )
            == 1
        )


def test_fl44_late_renewal_warns_and_counts(caplog: pytest.LogCaptureFixture) -> None:
    """FL-44: renewal > 2T/3 logs WARNING, increments Prometheus counter and RunReport."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    with _ttl_fleet() as (fleet, _drv, client, clock):
        base_late = _prom_sample("ate_env_fleet_ttl_late_renewals_total", backend="substrate")
        with fleet.observer.run("none", backend="substrate") as report:
            h = fleet.acquire(Task(id="t1", image=IMG))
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


# ---------------------------------------------------------------------------
# FL-45: NotFound handling and silent removal races
# ---------------------------------------------------------------------------


def test_fl45_not_found_stops_renewing_warns_with_state_and_counts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-45: NotFound removes id, logs distinct held/pooled warnings, increments counters and report."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    with _ttl_fleet() as (fleet, driver, client, clock):
        base_held = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
        )
        base_pooled = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
        )
        with fleet.observer.run("none", backend="substrate") as report:
            fleet.warm_image(IMG, replicas=1)
            pooled_id = next(iter(driver._ttl._entries))
            held_id = fleet.acquire(Task(id="held", image=IMG2)).sandbox_id

            client.environments.pop(pooled_id)
            client.environments.pop(held_id)
            clock.advance(35.0)
            _wait_until_sync(lambda: driver._ttl._entries == {})

            before_calls = len(client.ttl_calls)
            clock.advance(100.0)
            time.sleep(0.02)
            assert len(client.ttl_calls) == before_calls

        msgs = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("active rollout" in m and held_id in m for m in msgs)
        assert any("warm-pool" in m.lower() and pooled_id in m for m in msgs)
        if base_held is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
                )
                == base_held + 1
            )
        if base_pooled is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 1
            )
        assert report.ttl_lost_held == 1
        assert report.ttl_lost_pooled == 1
        assert report.to_dict()["ttl"] == {"late_renewals": 0, "lost_held": 1, "lost_pooled": 1}


async def test_fl45_not_found_for_removed_id_is_silent(caplog: pytest.LogCaptureFixture) -> None:
    """FL-45: in-flight renewal returning NotFound after delete/teardown logs nothing and counts 0."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    reg = None
    try:
        from prometheus_client import CollectorRegistry

        reg = CollectorRegistry()
    except ImportError:
        pass
    obs = Observer(ObservabilityConfig(enable_metrics=(reg is not None)), registry=reg)
    async with _ttl_driver() as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        client.ttl_started = asyncio.Event()
        driver.observer = obs
        with obs.run("none", backend="substrate") as report:
            aid = (await driver.acquire_async("default-template", "run-1")).instance_id
            clock.advance(30.0)
            await asyncio.wait_for(client.ttl_started.wait(), timeout=2.0)
            await driver.release_async(aid, recycle=False)
            client.ttl_gate.set()
            await asyncio.sleep(0.02)

        assert [r for r in caplog.records if r.levelno == logging.WARNING] == []
        assert report.ttl_lost_held == 0
        assert report.ttl_lost_pooled == 0
        if reg is not None:
            for st in ("held", "pooled"):
                assert (
                    reg.get_sample_value(
                        "ate_env_fleet_ttl_lost_environments_total",
                        {"backend": "substrate", "state": st},
                    )
                    or 0.0
                ) == 0.0


# ---------------------------------------------------------------------------
# FL-46: Exception isolation and done-callback automatic restart
# ---------------------------------------------------------------------------


async def test_fl46_renewal_exception_does_not_stop_other_ids() -> None:
    """FL-46: unexpected exception on one id leaves other ids renewing."""
    async with _ttl_driver() as (driver, client, clock):
        bad = (await driver.acquire_async("default-template", "run-1")).instance_id
        good = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.ttl_always_fail[bad] = RuntimeError("unexpected boom")

        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == good for c in client.ttl_calls))
        clock.advance(30.0)
        await _wait_until(lambda: sum(1 for c in client.ttl_calls if c[0] == good) >= 2)


async def test_fl46_done_callback_logs_error_and_restarts_immediately(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46: unexpected task cancellation or failure logs ERROR and restarts renewal task."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    async with _ttl_driver() as (driver, client, clock):
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        first_task = driver._ttl._task
        assert first_task is not None

        first_task.cancel()
        await _wait_until(
            lambda: driver._ttl._task is not None and driver._ttl._task is not first_task
        )
        second_task = driver._ttl._task
        assert any(r.levelno == logging.ERROR for r in caplog.records)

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

        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))


# ---------------------------------------------------------------------------
# FL-47: Capacity warning on setup() and run()
# ---------------------------------------------------------------------------


def _ttl_warns(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]


def test_fl47_setup_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-47: setup logs one WARNING when 3*N/T > 25, mentioning single default ate-env-api replica."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")

    cases = [
        # (max_concurrent, max_warmpool_replicas, warm_per_task, num_tasks, expected_warns)
        (1000, 0, False, 1, 1),
        (10, 2, False, 1, 0),
        (500, 500, True, 500, 0),  # anti-double-count: max(500, 500) -> 16.7/s
        (10, 800, True, 800, 1),
    ]
    for max_c, max_w, per_task, n_tasks, expected in cases:
        fleet = SandboxFleet(
            FleetConfig(
                backend="mock",
                time_to_live_s=90.0,
                max_concurrent=max_c,
                max_warmpool_replicas=max_w,
                warm_per_task=per_task,
            )
        )
        try:
            caplog.clear()
            fleet.setup([Task(id=f"t-{i}", image="repo-img") for i in range(n_tasks)])
            warns = _ttl_warns(caplog)
            assert len(warns) == expected
            if expected:
                assert "ate-env-api" in warns[0].message
                assert "50 QPS" in warns[0].message
        finally:
            fleet.teardown()
            fleet.close()


@pytest.mark.parametrize(
    "strat,max_c,warm_r,run_c,expected",
    [
        ("sliding", 1000, 0, 800, 1),
        ("pipelined", 1000, 0, 800, 1),
        ("none", 1000, 0, 800, 1),
        ("naive", 1000, 0, 800, 1),
        ("none", 500, 500, 500, 0),
        ("none", 10, 800, 10, 1),
        ("naive", 10, 0, 800, 1),
    ],
    ids=[
        "sliding-high",
        "pipelined-high",
        "none-high",
        "naive-high",
        "none-no-double-count",
        "none-warm-high",
        "naive-conc-above-setup",
    ],
)
def test_fl47_run_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
    strat: str,
    max_c: int,
    warm_r: int,
    run_c: int,
    expected: int,
) -> None:
    """FL-47: sliding, pipelined, none, and naive strategies each warn once (no double count)."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy=strat,
            time_to_live_s=90.0,
            max_concurrent=max_c,
            max_warmpool_replicas=0,
        )
    )
    try:
        if warm_r:
            fleet.warm_image("repo-img", replicas=warm_r)
        fleet.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        fleet.run(lambda _t, _h: "ok", concurrency=run_c)
        assert len(_ttl_warns(caplog)) == expected, strat
    finally:
        fleet.teardown()
        fleet.close()


# ---------------------------------------------------------------------------
# FL-48: Teardown/close lifecycle, shared driver, signal hooks, and reuse
# ---------------------------------------------------------------------------


def test_fl48_teardown_and_close_cancel_renewal_and_stop_thread() -> None:
    """FL-48: dedicated renewal thread starts on create, teardown cancels task, close stops thread/client."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False
            )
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
    with _ttl_fleet() as (fleet, driver, client, clock):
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
    runner = LoopRunner("caller-loop")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            loop_runner=runner,
            clock=clock.now,
            rng=random.Random(0),
            time_to_live_s=90.0,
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
        signal.signal(signal.SIGTERM, lambda signum, _f: prior_calls.append(signum))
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
    async with _ttl_driver() as (driver, client, clock):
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

        try:
            inst_b = await driver.acquire_async("default-template", "run-B")
            assert reap_after_create.is_set()
            assert inst_b.instance_id in driver._ttl._entries
            clock.advance(30.0)
            await _wait_until(lambda: any(c[0] == inst_b.instance_id for c in client.ttl_calls))
        finally:
            await driver.reap_async("run-A")
            await driver.reap_async("run-B")


def test_fl48_reuse_after_teardown_renews_new_creates_only() -> None:
    """FL-48: reusing fleet after teardown restarts renewal lazily for new creates only."""
    with _ttl_fleet() as (fleet, driver, client, clock):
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


async def test_fl48_reap_cancel_during_ttl_removal_observes_warm_remove_and_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: cancelling reap during remove_for_teardown_async still deletes to_reap and updates warm_remove."""
    async with _ttl_driver() as (driver, client, _clock):
        obs = Observer(ObservabilityConfig(enable_metrics=False))
        driver.observer = obs
        release = asyncio.Event()
        try:
            with obs.run("none", backend="substrate"):
                inst = await driver.acquire_async("default-template", "run-1")
                await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
                assert len(client.environments) == 2
                assert obs._warm.get("substrate", 0) == 1

                entered = asyncio.Event()
                orig_remove = driver._ttl.remove_for_teardown_async
                gated_once = False

                async def _gated_remove(*args: Any, **kwargs: Any) -> None:
                    nonlocal gated_once
                    if not gated_once:
                        gated_once = True
                        entered.set()
                        try:
                            await release.wait()
                        except asyncio.CancelledError:
                            await orig_remove(*args, **kwargs)
                            raise
                    await orig_remove(*args, **kwargs)

                monkeypatch.setattr(driver._ttl, "remove_for_teardown_async", _gated_remove)

                reap_task = asyncio.create_task(driver.reap_async("run-1"))
                await asyncio.wait_for(entered.wait(), timeout=2.0)
                assert obs._warm.get("substrate", 0) == 0

                driver._closing = True
                reap_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reap_task

                assert inst.instance_id in driver._owned_actors or not client.environments
                await _wait_until(lambda: not client.environments)
                assert driver._ttl._entries == {}
        finally:
            driver._closing = False
            release.set()
