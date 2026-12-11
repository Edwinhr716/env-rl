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

import asyncio
import logging
import random
import time
from datetime import timedelta

import pytest

from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import FleetConfig
from ate_env_rl.errors import InvalidArgumentError, PreflightError, SandboxStartError
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
    PoolReadiness,
    Task,
    _egress_policy_key,
    _egress_policy_to_pb,
)

POL_IMG = "docker.io/library/python@sha256:" + "c" * 64
POL_IMG2 = "docker.io/library/python@sha256:" + "b" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))


@pytest.mark.asyncio
async def test_async_fleet_setup_and_acquire():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)

    tasks = [
        Task(id=f"task-{i}", image="repo-img-1") for i in range(4)
    ]
    fleet.load_tasks(tasks)

    # Async setup
    await fleet.setup()

    # Async acquire single
    handle = await fleet.acquire(tasks[0])
    assert handle.sandbox_id.startswith("mock-sb-")

    # Command execution
    res = handle.exec("echo hello")
    assert "echo hello" in res.stdout

    await fleet.release(handle)
    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_async_fleet_acquire_batch():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)

    tasks = [
        Task(id=f"task-batch-{i}", image=f"repo-img-{i % 2}") for i in range(4)
    ]
    fleet.load_tasks(tasks)
    await fleet.setup()

    # Async acquire batch concurrently
    handles = await fleet.acquire_batch(tasks)
    assert len(handles) == 4
    for h in handles:
        assert h.sandbox_id.startswith("mock-sb-")
        await fleet.release(h)

    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_async_context_manager():
    cfg = FleetConfig(backend="mock")
    async with AsyncSandboxFleet(cfg) as fleet:
        task = Task(id="task-ctx", image="repo-img-1")
        handle = await fleet.acquire(task)
        assert handle is not None

        # Handle async context manager
        async with handle:
            res = handle.exec("echo in-handle-ctx")
            assert "in-handle-ctx" in res.stdout


@pytest.mark.asyncio
async def test_async_context_manager_awaits_the_backends_close_async():
    # The exit awaits close_async, not the blocking close(): a Substrate
    # backend's close() joins the deletes a cancelled acquire started, which
    # a blocked event loop cannot serve.
    class ClosingBackend(MockBackendDriver):
        def __init__(self):
            super().__init__()
            self.calls: list[str] = []

        def reap(self, run_id):
            self.calls.append("reap")
            return super().reap(run_id)

        def close(self):
            self.calls.append("close")

        async def close_async(self):
            self.calls.append("close_async")

    backend = ClosingBackend()
    async with AsyncSandboxFleet(FleetConfig(backend="mock"), driver=backend) as fleet:
        pass
    assert backend.calls == ["reap", "close_async"]
    fleet.close()  # the sync close, as __del__ calls it, is still the backend's close()
    assert backend.calls == ["reap", "close_async", "close"]


@pytest.mark.asyncio
async def test_async_run_parallel():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(6)]
    fleet.load_tasks(tasks)
    await fleet.setup()

    async def async_worker(task, handle):
        await asyncio.sleep(0.01)
        return f"done-{task.id}-{handle.sandbox_id[:8]}"

    results = await fleet.run(async_worker, concurrency=3)
    assert len(results) == 6
    for i, r in enumerate(results):
        assert r.startswith(f"done-t-{i}")

    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_handle_exec_and_context_manager_release():
    cfg = FleetConfig(backend="mock")
    fleet = AsyncSandboxFleet(cfg)
    task = Task(id="test-rel", image="img-1")

    # 1. Async context manager defaults to release (not recycle)
    async with await fleet.acquire(task) as handle:
        res = await handle.exec_async("echo async test")
        assert res.ok
        assert res.exit_code == 0
        assert "async test" in res.stdout
        sb_id = handle.sandbox_id
        assert sb_id in fleet.backend.instances

    # Exiting context manager released (deleted) the instance
    assert sb_id not in fleet.backend.instances

    # 2. Sync context manager defaults to release
    sync_handle = fleet._fleet.acquire(task)
    with sync_handle as h:
        res = h.exec("echo sync test")
        assert res.ok
        assert res.exit_code == 0
        assert "sync test" in res.stdout
        sb_id2 = h.sandbox_id
        assert sb_id2 in fleet.backend.instances

    assert sb_id2 not in fleet.backend.instances


@pytest.mark.asyncio
async def test_async_fleet_step_timeout_applies_to_handle():
    cfg = FleetConfig(backend="mock", step_timeout_s=42.0)
    fleet = AsyncSandboxFleet(cfg)
    h = await fleet.acquire(Task(id="t1", image="img-1"))
    assert h.default_timeout_s == 42.0
    await fleet.release(h)
    fleet.close()


@pytest.mark.asyncio
async def test_acquire_batch_releases_acquired_handles_on_partial_failure():
    from ate_env_rl.errors import SandboxStartError

    cfg = FleetConfig(backend="mock")
    fleet = AsyncSandboxFleet(cfg)
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(3)]
    real_acquire = fleet.acquire

    async def flaky_acquire(task, timeout_s=None):
        if task.id == "t-1":
            raise SandboxStartError("boom")
        return await real_acquire(task, timeout_s=timeout_s)

    fleet.acquire = flaky_acquire  # type: ignore[method-assign]
    with pytest.raises(SandboxStartError):
        await fleet.acquire_batch(tasks)

    # The two sandboxes that were acquired must not leak.
    assert fleet.backend.instances == {}
    fleet.close()


@pytest.mark.asyncio
async def test_acquire_batch_partial_failure_releases_through_the_fleet():
    """The cleanup releases go through fleet.release, so the report and metrics see them."""
    from ate_env_rl.errors import SandboxStartError

    fleet = AsyncSandboxFleet(FleetConfig(backend="mock"))
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(3)]
    real_acquire, real_release = fleet.acquire, fleet.release
    released: list[str] = []

    async def flaky_acquire(task, timeout_s=None):
        if task.id == "t-1":
            raise SandboxStartError("boom")
        return await real_acquire(task, timeout_s=timeout_s)

    async def recording_release(handle):
        released.append(handle.task.id)
        await real_release(handle)

    fleet.acquire = flaky_acquire  # type: ignore[method-assign]
    fleet.release = recording_release  # type: ignore[method-assign]
    with fleet.observer.run("naive") as report:
        with pytest.raises(SandboxStartError):
            await fleet.acquire_batch(tasks)
    assert sorted(released) == ["t-0", "t-2"]
    assert report.phases["release"][0] == 2
    assert fleet.backend.instances == {}
    fleet.close()


async def test_fl35_async_cold_create_sends_task_policy(fake_stack):
    # FL-35 for FL-20: AsyncSandboxFleet.acquire and acquire_batch send the
    # task's policy on the create, cold-create such a task past a warm
    # sandbox of no policy, and send no policy for a task without one.
    client, fakes = fake_stack
    image = "docker.io/library/python@sha256:" + "f" * 64
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    fleet = AsyncSandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint))
    try:
        await fleet.warm_image(image, 1)
        h = await fleet.acquire(Task(id="t-pypi", image=image, egress_policy=pypi))
        req = fakes.environments.last_create_request
        assert req.id == h.sandbox_id
        assert req.egress_policy == _egress_policy_to_pb(pypi)
        assert fleet.pool_size(image) == 1

        batch = await fleet.acquire_batch(
            [Task(id="t-b1", image=image, egress_policy=pypi), Task(id="t-b2", image=image)]
        )
        stored = fakes.environments.egress_policies
        assert ("ate-env", batch[0].sandbox_id) in stored
        assert ("ate-env", batch[1].sandbox_id) not in stored
        # The task without a policy claimed the warm sandbox.
        assert fleet.pool_size(image) == 0
        # A recycle pools a sandbox created with a policy in its policy's pool.
        await fleet.recycle(h)
        assert fleet.pool_size(image) == 0
        assert fleet.pool_size(image, egress_policy=pypi) == 1
        for handle in batch:
            await fleet.release(handle)
    finally:
        await fleet.teardown()
        fleet.close()


async def test_fl35_async_policy_reaches_a_driver_without_acquire_async():
    # FL-35 for FL-20: the to_thread path of a driver without acquire_async
    # passes the policy, and passes no keyword for a task without one.
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    seen = []

    class Recording(MockBackendDriver):
        def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, **kw):
            seen.append(kw)
            return super().acquire(template_id, run_id, timeout_s, rootfs_image)

    fleet = AsyncSandboxFleet(driver=Recording())
    assert not hasattr(fleet.backend, "acquire_async")
    await fleet.release(await fleet.acquire(Task(id="t-pypi", image="img", egress_policy=pypi)))
    await fleet.release(await fleet.acquire(Task(id="t-none", image="img")))
    assert seen == [{"egress_policy": pypi}, {}]


def _async_fleet(client, **kw) -> AsyncSandboxFleet:
    return AsyncSandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint, **kw))


async def test_fl35_async_warm_fill_and_claim_per_policy(fake_stack):
    # FL-35 for FL-22 and FL-23: warm_image sends the policy on each create,
    # and acquire claims only from the pool of its task's policy.
    client, fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_image(POL_IMG, 2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        assert fleet.pool_size(POL_IMG) == 0
        for key, env in fakes.environments.environments.items():
            assert key in fakes.environments.egress_policies, env.id
        none = await fleet.acquire(Task(id="n", image=POL_IMG))
        gh = await fleet.acquire(Task(id="g", image=POL_IMG, egress_policy=GITHUB))
        assert none.claim_source == gh.claim_source == "cold_create"
        batch = await fleet.acquire_batch(
            [Task(id="p1", image=POL_IMG, egress_policy=PYPI),
             Task(id="p2", image=POL_IMG, egress_policy=PYPI)]
        )
        assert [h.claim_source for h in batch] == ["warm_pool", "warm_pool"]
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_plan_and_setup_per_policy(fake_stack):
    # FL-35 for FL-24: the async setup warms one pool per image and policy.
    client, _fakes = fake_stack
    fleet = _async_fleet(client, max_concurrent=4, warm_per_task=True)
    try:
        await fleet.setup([
            Task(id="n", image=POL_IMG),
            Task(id="p1", image=POL_IMG, egress_policy=PYPI),
            Task(id="p2", image=POL_IMG, egress_policy=PYPI),
        ])
        plan = await fleet.plan()
        assert {(e.image, e.egress_policy, e.tasks) for e in plan.entries} == {
            (POL_IMG, None, 1), (POL_IMG, PYPI, 2)
        }
        assert fleet.pool_size(POL_IMG) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_pool_calls_per_policy(fake_stack):
    # FL-35 for FL-25: warm_images, set_pool_replicas, unwarm_image,
    # pool_size and acquired_count act on one policy's pool.
    client, _fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_images([POL_IMG, POL_IMG2], replicas=1)
        await fleet.warm_images([POL_IMG, POL_IMG2], replicas=1, egress_policy=PYPI)
        await fleet.set_pool_replicas(POL_IMG, 2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        assert fleet.pool_size(POL_IMG) == 1
        # A shrink of the policy pool leaves the pool without a policy.
        await fleet.set_pool_replicas(POL_IMG, 3)
        await fleet.set_pool_replicas(POL_IMG, 1, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.pool_size(POL_IMG) == 3
        await fleet.set_pool_replicas(POL_IMG, 2, egress_policy=PYPI)
        await fleet.set_pool_replicas(POL_IMG, 0)
        assert fleet.pool_size(POL_IMG) == 0
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        await fleet.unwarm_image(POL_IMG2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 0
        assert fleet.pool_size(POL_IMG2) == 1
        await fleet.release(await fleet.acquire(Task(id="p", image=POL_IMG, egress_policy=PYPI)))
        assert fleet.acquired_count(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.acquired_count(POL_IMG) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_wait_pools_ready_per_policy():
    # FL-35 for FL-26: the async wait sums each pool capped at its target.
    ready: dict = {}

    class Driver(MockBackendDriver):
        def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None,
                      egress_policy=None):
            pass

        def pool_size(self, template_id, rootfs_image=None, egress_policy=None):
            return ready.get(_egress_policy_key(egress_policy), 0)

    fleet = AsyncSandboxFleet(driver=Driver())
    await fleet.warm_image("img", 1)
    await fleet.warm_image("img", 2, egress_policy=PYPI)
    ready.update({None: 3, _egress_policy_key(PYPI): 1})
    got = await fleet.wait_pools_ready(timeout_s=0.1, poll_s=0.02)
    assert got == {"img": PoolReadiness(ready=2, target=3)} and not got["img"].met
    ready[_egress_policy_key(PYPI)] = 2
    assert (await fleet.wait_pools_ready(timeout_s=5, poll_s=0.02))["img"].met


async def test_fl35_async_recycle_per_policy(fake_stack):
    # FL-35 for FL-27 and FL-28: AsyncSandboxFleet.recycle and
    # SandboxHandle.recycle_async pool in the pool of the sandbox's policy,
    # and delete after set_egress_policy_async.
    client, fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_image(POL_IMG, 1, egress_policy=PYPI)
        warm = await fleet.acquire(Task(id="w", image=POL_IMG, egress_policy=PYPI))
        cold = await fleet.acquire(Task(id="c", image=POL_IMG, egress_policy=GITHUB))
        changed = await fleet.acquire(Task(id="x", image=POL_IMG, egress_policy=PYPI))
        await fleet.recycle(warm)
        await cold.recycle_async()
        await changed.set_egress_policy_async(EgressPolicy())
        await changed.recycle_async()
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
        assert ("ate-env", changed.sandbox_id) not in fakes.environments.environments
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_refused_policy(fake_stack):
    # FL-35 for FL-29: a refused policy fails the async acquire after one
    # create, and the async warm fill.
    client, fakes = fake_stack
    refused = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("PyPI.org",))),))
    fleet = _async_fleet(client)
    try:
        with pytest.raises(SandboxStartError) as err:
            await fleet.acquire(Task(id="r", image=POL_IMG, egress_policy=refused))
        assert isinstance(err.value.__cause__, InvalidArgumentError)
        assert fakes.environments.call_log.count("create") == 1
        with pytest.raises(SandboxStartError):
            await fleet.warm_image(POL_IMG, 2, egress_policy=refused)
        assert fleet.pool_size(POL_IMG, egress_policy=refused) == 0
        assert fakes.environments.environments == {}
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_fleet_default(fake_stack):
    # FL-35 for FL-27 and FL-31: with FleetConfig.egress_policy, the async
    # setup, acquire, acquire_batch, pool calls and recycle treat a task
    # without a policy as a task of the fleet's policy.
    client, fakes = fake_stack
    stored = _egress_policy_to_pb(_egress_policy_key(PYPI))
    fleet = _async_fleet(client, egress_policy=PYPI, max_warmpool_replicas=1)
    try:
        await fleet.setup(
            [Task(id="n", image=POL_IMG), Task(id="g", image=POL_IMG, egress_policy=GITHUB)]
        )
        assert (await fleet.plan()).for_image(POL_IMG).tasks == 1
        assert fleet.pool_size(POL_IMG) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
        ready = await fleet.wait_pools_ready(timeout_s=5, poll_s=0.02)
        assert ready[POL_IMG] == PoolReadiness(ready=2, target=2)
        warm = await fleet.acquire(Task(id="n", image=POL_IMG))
        assert warm.claim_source == "warm_pool"
        [cold] = await fleet.acquire_batch([Task(id="b", image=POL_IMG)])
        assert cold.claim_source == "cold_create"
        assert fakes.environments.last_create_request.egress_policy == stored
        assert fleet.acquired_count(POL_IMG) == 2
        assert fleet.acquired_count(POL_IMG, egress_policy=PYPI) == 2
        await fleet.recycle(warm)
        await cold.recycle_async()
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        await fleet.set_pool_replicas(POL_IMG, 3)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 3
        await fleet.warm_images([POL_IMG2], replicas=1)
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 1
        gh = await fleet.acquire(Task(id="g-over", image=POL_IMG2, egress_policy=GITHUB))
        assert gh.claim_source == "cold_create"
        assert fakes.environments.last_create_request.egress_policy == _egress_policy_to_pb(GITHUB)
        deny = await fleet.acquire(
            Task(id="d-over", image=POL_IMG2, egress_policy=EgressPolicy())
        )
        assert deny.claim_source == "cold_create"
        req = fakes.environments.last_create_request
        assert req.HasField("egress_policy") and len(req.egress_policy.rules) == 0
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 1
        assert fleet.acquired_count(POL_IMG2) == 0
        assert fleet.acquired_count(POL_IMG2, egress_policy=GITHUB) == 1
        assert fleet.acquired_count(POL_IMG2, egress_policy=EgressPolicy()) == 1
        await fleet.release(gh)
        await fleet.release(deny)
        await fleet.unwarm_image(POL_IMG)
        assert fleet.pool_size(POL_IMG) == 0
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
    finally:
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-49: AsyncSandboxFleet TTL support
# ---------------------------------------------------------------------------


async def test_fl49_async_init_makes_no_rpc_and_checks_server(fake_stack):
    """FL-49: AsyncSandboxFleet init makes no RPCs; preflight_report is read-only; check reuses once."""
    unreach = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint="127.0.0.1:1", time_to_live_s=120.0)
    )
    await unreach.close_async()

    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.server_info_calls = 0
    f_ok = _async_fleet(client, time_to_live_s=120.0, preflight=False, max_warmpool_replicas=1)
    configured_calls: list[float] = []
    real_configure = f_ok.backend.configure_time_to_live

    def _spy_configure(val: float) -> None:
        configured_calls.append(val)
        real_configure(val)

    f_ok.backend.configure_time_to_live = _spy_configure  # type: ignore[method-assign]
    try:
        rep_ok = await f_ok.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "ok" for c in rep_ok.checks)
        assert configured_calls == []
        assert f_ok.backend._ttl_needs_lazy_check is True
        assert f_ok._fleet._ttl_ready is False

        fakes.environments.server_info_calls = 0
        await f_ok.setup([Task(id="t1", image=POL_IMG)])
        h = await f_ok.acquire(Task(id="t2", image=POL_IMG2))
        await f_ok.warm_image(POL_IMG2, replicas=1)
        assert fakes.environments.server_info_calls == 1
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        await f_ok.release(h)
    finally:
        await f_ok.teardown()
        await f_ok.close_async()


@pytest.mark.parametrize(
    "op",
    [
        "preflight",
        "setup",
        "acquire",
        "warm_image",
        "warm_images",
        "set_pool_replicas",
        "acquire_batch",
        "run",
    ],
)
async def test_fl49_async_store_off_fails_preflight_error(fake_stack, op: str):
    """FL-49: every TTL-enabled entry point fails with PreflightError when store is off."""
    client, fakes = fake_stack
    assert fakes.environments.environment_store is False
    fleet = _async_fleet(client, time_to_live_s=120.0, preflight=False)
    try:
        with pytest.raises(PreflightError) as err:
            if op == "preflight":
                await fleet.preflight()
            elif op == "setup":
                await fleet.setup([Task(id="t1", image=POL_IMG)])
            elif op == "acquire":
                await fleet.acquire(Task(id="t1", image=POL_IMG))
            elif op == "warm_image":
                await fleet.warm_image(POL_IMG, replicas=1)
            elif op == "warm_images":
                await fleet.warm_images([POL_IMG], replicas=1)
            elif op == "set_pool_replicas":
                await fleet.set_pool_replicas(POL_IMG, 1)
            elif op == "acquire_batch":
                await fleet.acquire_batch([Task(id="t1", image=POL_IMG)])
            else:
                fleet.load_tasks([Task(id="t1", image=POL_IMG)])
                await fleet.run(lambda _t, _h: "ok")
        assert "--environment-store=configmaps" in str(err.value)
        assert fakes.environments.environments == {}
    finally:
        await fleet.close_async()


async def test_fl49_async_preflight_report_off_unimplemented_and_skip(fake_stack):
    """FL-49: preflight_report reports failed on store-off/UNIMPLEMENTED and skipped on conn failure."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client, fakes = fake_stack
    assert fakes.environments.environment_store is False
    f_rep_off = _async_fleet(client, time_to_live_s=120.0)
    try:
        rep_off = await f_rep_off.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "failed" for c in rep_off.checks)
    finally:
        await f_rep_off.close_async()

    fake_unimpl = _FakeTtlClient(environment_store=False, unimplemented_server_info=True)
    f_unimpl = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=fake_unimpl),
    )
    try:
        with pytest.raises(PreflightError) as err_u1:
            await f_unimpl.preflight()
        assert "--environment-store=configmaps" in str(err_u1.value)
        with pytest.raises(PreflightError) as err_u2:
            await f_unimpl.setup([Task(id="t1", image=POL_IMG)])
        assert "--environment-store=configmaps" in str(err_u2.value)
        rep_u = await f_unimpl.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "failed" for c in rep_u.checks)
        with pytest.raises(PreflightError) as err_u3:
            await f_unimpl.preflight_report(strict=True)
        assert "time_to_live" in str(err_u3.value)
    finally:
        await f_unimpl.close_async()

    fake_conn_fail = _FakeTtlClient(environment_store=True)
    fake_conn_fail.preflight_fail = True
    f_conn = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=fake_conn_fail),
    )
    try:
        rep_skip = await f_conn.preflight_report()
        by_name = {c.name: c for c in rep_skip.checks}
        assert by_name["connectivity"].status == "failed"
        assert by_name["time_to_live"].status == "skipped"
    finally:
        await f_conn.close_async()


async def test_fl49_async_duck_driver_without_ttl_fails():
    """FL-49: duck-typed driver without TTL methods raises PreflightError on AsyncSandboxFleet."""

    class _DuckDriver:
        backend_name = "mock"

        def preflight(self) -> None:
            pass

        def ensure_template(self, image: str) -> str:
            return "tmpl"

    f_duck = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0), driver=_DuckDriver()
    )
    try:
        with pytest.raises(PreflightError):
            await f_duck.preflight()
        rep_duck = await f_duck.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "failed" for c in rep_duck.checks)
    finally:
        await f_duck.close_async()


async def test_fl49_async_concurrent_first_acquire_batch_checks_server_once(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-49: concurrent first acquire_batch deduplicates GetServerInfo to 1 call."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client = _FakeTtlClient(environment_store=True)
    orig_server_info = client.server_info
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _gated_server_info():
        entered.set()
        await release.wait()
        return await orig_server_info()

    monkeypatch.setattr(client, "server_info", _gated_server_info)
    driver = SubstrateBackendDriver(client=client)
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=driver,
    )
    try:
        assert fleet._fleet._ttl_ready is False
        batch_task = asyncio.create_task(
            fleet.acquire_batch([Task(id=f"b-{i}", image=POL_IMG) for i in range(4)])
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        release.set()
        handles = await batch_task
        assert len(handles) == 4
        assert client.server_info_calls == 1
        for h in handles:
            await fleet.release(h)
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl49_async_rechecks_configure_time_to_live_when_ttl_ready():
    """FL-49: async fast path still calls configure_time_to_live even when _ttl_ready is True."""
    from ate_env_rl.fleet import SandboxFleet

    from .test_fleet_time_to_live import _FakeTtlClient

    # Case A: sync_fleet has _ttl_ready=True but configure_time_to_live fails -> acquire raises PreflightError.
    client_a = _FakeTtlClient(environment_store=True)
    driver_a = SubstrateBackendDriver(client=client_a)
    sync_fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver_a
    )
    async_fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False),
        sync_fleet=sync_fleet,
    )

    def _boom_configure(_ttl: float) -> None:
        raise PreflightError("configure conflict")

    try:
        sync_fleet._ttl_ready = True
        driver_a.configure_time_to_live = _boom_configure  # type: ignore[method-assign]
        with pytest.raises(PreflightError, match="configure conflict"):
            await async_fleet.acquire(Task(id="t1", image=POL_IMG))
        assert client_a.created == []
    finally:
        await async_fleet.close_async()

    # Case B: shared driver with live actor at 90s rejects a second AsyncSandboxFleet at 120s.
    client_b = _FakeTtlClient(environment_store=True)
    driver_b = SubstrateBackendDriver(client=client_b)
    fleet_90 = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver_b
    )
    fleet_120 = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver_b
    )
    try:
        h = await fleet_90.acquire(Task(id="t90", image=POL_IMG))
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            await fleet_120.acquire(Task(id="t120", image=POL_IMG))
        await fleet_90.release(h)
    finally:
        await fleet_120.teardown()
        await fleet_90.teardown()
        await driver_b.close_async()


async def test_fl49_async_acquire_timeout_bounds_ttl_check(monkeypatch: pytest.MonkeyPatch):
    """FL-49: stalled GetServerInfo during concurrent async acquires obeys timeout_s without leaks."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client = _FakeTtlClient(environment_store=True)
    server_info_attempts = 0

    async def _stalled_server_info():
        nonlocal server_info_attempts
        server_info_attempts += 1
        await asyncio.Event().wait()

    monkeypatch.setattr(client, "server_info", _stalled_server_info)
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client),
    )
    try:
        results = await asyncio.wait_for(
            asyncio.gather(
                *[
                    fleet.acquire(Task(id=f"t-{i}", image=POL_IMG), timeout_s=0.1)
                    for i in range(5)
                ],
                return_exceptions=True,
            ),
            timeout=5.0,
        )
        assert len(results) == 5
        assert all(
            isinstance(r, PreflightError) and "Timed out checking environment TTL support" in str(r)
            for r in results
        )
        assert server_info_attempts == 1
        assert len(fleet._ttl_check_inflight) == 0
        assert client.created == []
    finally:
        await fleet.close_async()


async def test_fl49_async_owned_renewal_thread_survives_blocked_caller_loop():
    """FL-49: owned renewal LoopRunner thread renews over gRPC while caller loop is blocked."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _GrpcServerThread,
        _ttl_thread_names,
    )

    clock = _FakeClock(1000.0)
    with _GrpcServerThread(environment_store=True) as srv:
        driver = clock.attach(
            SubstrateBackendDriver(
                api_endpoint=srv.endpoint, clock=clock.now, rng=random.Random(0)
            )
        )
        fleet = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False),
            driver=driver,
        )
        try:
            h = await fleet.acquire(Task(id="t1", image=POL_IMG))
            assert len(_ttl_thread_names()) == 1
            clock.advance(35.0)
            # Synchronously block the caller event loop thread while owned thread renews.
            deadline = time.monotonic() + 2.0
            while (
                not any(eid == h.sandbox_id for eid, _ in srv.service.ttl_requests)
                and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            assert any(eid == h.sandbox_id for eid, _ in srv.service.ttl_requests)
            await fleet.release(h)
        finally:
            await fleet.teardown()
            await fleet.close_async()


def test_fl49_async_injected_client_runs_on_caller_loop_and_recovers_closed_loop(caplog):
    """FL-49: injected Client runs on caller loop (no extra thread) and recovers if loop closes."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _FakeTtlClient,
        _ttl_thread_names,
        _wait_until,
    )

    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(SubstrateBackendDriver(client=client, clock=clock.now, rng=random.Random(0)))
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False),
        driver=driver,
    )

    loop1 = asyncio.new_event_loop()
    try:
        h1 = loop1.run_until_complete(fleet.acquire(Task(id="t1", image=POL_IMG)))
        assert _ttl_thread_names() == []
        assert driver._ttl._loop is loop1
        clock.advance(30.0)
        loop1.run_until_complete(_wait_until(lambda: len(client.ttl_calls) == 1))
    finally:
        loop1.close()

    loop2 = asyncio.new_event_loop()
    try:
        try:
            h2 = loop2.run_until_complete(fleet.acquire(Task(id="t2", image=POL_IMG)))
            assert driver._ttl._loop is loop2
            assert any(
                r.levelno == logging.ERROR and "event loop closed" in r.message
                for r in caplog.records
            )
            client.ttl_calls.clear()
            clock.advance(30.0)
            loop2.run_until_complete(
                _wait_until(lambda: {c[0] for c in client.ttl_calls} >= {h1.sandbox_id, h2.sandbox_id})
            )
        finally:
            loop2.run_until_complete(fleet.teardown())
            loop2.run_until_complete(fleet.close_async())
    finally:
        loop2.close()


async def test_fl49_async_run_warns_when_planned_renewal_rate_exceeds_threshold(caplog):
    """FL-49: AsyncSandboxFleet setup() and run() warn once when 3*N/T > 25, not when empty/low."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=1000,
            max_warmpool_replicas=0,
        )
    )
    try:
        caplog.clear()
        await fleet.run(lambda _t, _h: "ok")
        assert [r for r in caplog.records if "writes/s" in r.message] == []

        fleet.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        await fleet.setup()
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1

        caplog.clear()
        await fleet.run(lambda _t, _h: "ok", concurrency=800)
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1
    finally:
        await fleet.teardown()
        fleet.close()

    f_nodouble = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=500,
            max_warmpool_replicas=500,
            warm_per_task=True,
        )
    )
    try:
        f_nodouble.load_tasks([Task(id=f"t-{i}", image="repo-img") for i in range(500)])
        caplog.clear()
        await f_nodouble.setup()
        await f_nodouble.run(lambda _t, _h: "ok", concurrency=500)
        assert [r for r in caplog.records if "writes/s" in r.message] == []
    finally:
        await f_nodouble.teardown()
        f_nodouble.close()

    f_warm_high = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=90.0, max_concurrent=10)
    )
    try:
        await f_warm_high.warm_image("repo-img", replicas=800)
        f_warm_high.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        await f_warm_high.run(lambda _t, _h: "ok", concurrency=10)
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1
    finally:
        await f_warm_high.teardown()
        f_warm_high.close()


async def test_fl49_async_teardown_and_close_cancel_renewal(caplog):
    """FL-49: async teardown removes run/pooled ids silently; close_async & close shut down cleanly."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _FakeTtlClient,
        _GrpcServerThread,
        _ttl_thread_names,
        _wait_until,
    )

    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    fake_client = _FakeTtlClient(environment_store=True, clock=clock)
    shared = clock.attach(
        SubstrateBackendDriver(
            client=fake_client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=shared
    )
    fleet_b = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=shared
    )
    try:
        await fleet_a.acquire(Task(id="a1", image=POL_IMG))
        await fleet_b.warm_image(POL_IMG2, replicas=1)
        hb = await fleet_b.acquire(Task(id="b1", image=POL_IMG))
        assert len(shared._ttl._entries) == 3

        await fleet_a.teardown()
        assert list(shared._ttl._entries) == [hb.sandbox_id]
        assert shared._ttl._task is not None
        assert [r for r in caplog.records if r.name == "ate_env_rl.backend.substrate.ttl"] == []

        fake_client.ttl_calls.clear()
        clock.advance(30.0)
        await _wait_until(lambda: [c[0] for c in fake_client.ttl_calls] == [hb.sandbox_id])

        await fleet_b.teardown()
        assert shared._ttl._entries == {}
        assert shared._ttl._task is None
    finally:
        await shared.close_async()

    with _GrpcServerThread(environment_store=True) as srv:
        f1 = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False)
        )
        try:
            await f1.acquire(Task(id="c1", image=POL_IMG))
            order1: list[str] = []
            orig_ttl_close_async = f1.backend._ttl.close_async
            orig_clients_close1 = f1.backend._close_clients

            async def _track_ttl_close_async():
                order1.append("ttl_close")
                await orig_ttl_close_async()

            async def _track_clients_close1(clients):
                order1.append("clients_close")
                await orig_clients_close1(clients)

            f1.backend._ttl.close_async = _track_ttl_close_async  # type: ignore[method-assign]
            f1.backend._close_clients = _track_clients_close1  # type: ignore[method-assign]
        finally:
            await f1.close_async()
        assert order1 == ["ttl_close", "clients_close"]
        assert f1.backend._ttl._entries == {}
        assert f1.backend._ttl._task is None
        assert f1.backend._ttl._client is None
        assert f1.backend._ttl._runner is None
        assert _ttl_thread_names() == []

        f2 = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False)
        )
        try:
            await f2.acquire(Task(id="c2", image=POL_IMG))
            order2: list[str] = []
            orig_ttl_close_sync = f2.backend._ttl.close_sync
            orig_clients_close2 = f2.backend._close_clients

            def _track_ttl_close_sync():
                order2.append("ttl_close")
                orig_ttl_close_sync()

            async def _track_clients_close2(clients):
                order2.append("clients_close")
                await orig_clients_close2(clients)

            f2.backend._ttl.close_sync = _track_ttl_close_sync  # type: ignore[method-assign]
            f2.backend._close_clients = _track_clients_close2  # type: ignore[method-assign]
        finally:
            await asyncio.to_thread(f2.close)
        assert order2 == ["ttl_close", "clients_close"]
        assert f2.backend._ttl._entries == {}
        assert f2.backend._ttl._task is None
        assert f2.backend._ttl._client is None
        assert f2.backend._ttl._runner is None
        assert _ttl_thread_names() == []
