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

"""Tests for EnvironmentInfo.crash_reason and the 32 MiB receive limit (AE-21)."""

from __future__ import annotations

import grpc.aio

from ate_env_rl import Client, EnvironmentInfo, EnvironmentStatus
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc

from .fakes import FakeEnvironmentService


async def test_ae21_crash_reason_get_and_list(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    await client.create("crashed-msg", labels={"team": "rl"})
    await client.create("crashed-empty")
    await client.create("running-env")

    want_reason = "restore failed: snapshot missing 🔥\nline 2"
    fakes.environments.crash("crashed-msg", want_reason)
    fakes.environments.crash("crashed-empty", "")

    info_msg = await client.get("crashed-msg")
    assert info_msg.status == EnvironmentStatus.CRASHED
    assert info_msg.crash_reason == want_reason
    assert isinstance(hash(info_msg), int)
    assert len({info_msg}) == 1

    env_handle = client.env("crashed-msg")
    assert (await env_handle.info()) == info_msg

    info_empty = await client.get("crashed-empty")
    assert info_empty.status == EnvironmentStatus.CRASHED
    assert info_empty.crash_reason == ""

    info_running = await client.get("running-env")
    assert info_running.status == EnvironmentStatus.RUNNING
    assert info_running.crash_reason == ""

    page = await client.list_environments()
    by_id = {e.id: e for e in page.environments}
    assert by_id["crashed-msg"] == info_msg
    assert by_id["crashed-empty"] == info_empty
    assert by_id["running-env"] == info_running

    # A server predating crash_reason omits field 10; the client exposes "".
    wire = env_pb2.Environment(
        id="old",
        atespace="ate-env",
        status=env_pb2.ENVIRONMENT_STATUS_RUNNING,
    ).SerializeToString()
    old_pb = env_pb2.Environment()
    old_pb.ParseFromString(wire)
    fakes.environments.environments[("ate-env", "old")] = old_pb

    old_info = await client.get("old")
    assert old_info.crash_reason == ""
    listed_old = {e.id: e for e in (await client.list_environments()).environments}["old"]
    assert listed_old.crash_reason == ""


async def test_ae21_crash_reason_parity(fake_stack):
    client, fakes = fake_stack
    reasons = {
        "env-0": "",
        "env-1": "line1\nline2\r\n日本語 🚀",
        "env-2": ("z" * 4090) + "-tail!",
        "env-3": "oom killed",
    }
    assert len(reasons["env-2"].encode("utf-8")) == 4096

    for env_id in sorted(reasons):
        await client.create(env_id)
    fakes.environments.crash("env-0", reasons["env-0"])
    fakes.environments.crash("env-1", reasons["env-1"])
    fakes.environments.crash("env-2", reasons["env-2"])
    # env-3 stays RUNNING so statuses=[CRASHED] filters it out.

    seen: list[EnvironmentInfo] = []
    token = ""
    while True:
        page = await client.list_environments(
            page_size=2,
            page_token=token,
            statuses=[EnvironmentStatus.CRASHED],
        )
        seen.extend(page.environments)
        token = page.next_page_token
        if not token:
            break

    assert [e.id for e in seen] == ["env-0", "env-1", "env-2"]
    for item in seen:
        got = await client.get(item.id)
        assert item == got
        assert item.status == EnvironmentStatus.CRASHED
        assert item.crash_reason == reasons[item.id]

    assert (await client.get("env-3")).crash_reason == ""

    default_info = EnvironmentInfo(
        id="local",
        atespace="ate-env",
        template=None,
        status=EnvironmentStatus.RUNNING,
    )
    assert default_info.crash_reason == ""
    assert hash(default_info) == hash(
        EnvironmentInfo(
            id="local",
            atespace="ate-env",
            template=None,
            status=EnvironmentStatus.RUNNING,
            crash_reason="",
        )
    )


async def test_ae21_list_full_page_crashed_environments():
    server = grpc.aio.server()
    service = FakeEnvironmentService()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()

    prefix = "r" * 4090
    for i in range(1000):
        env_id = f"c-{i:04d}"
        env = env_pb2.Environment(
            id=env_id,
            atespace="ate-env",
            status=env_pb2.ENVIRONMENT_STATUS_CRASHED,
            crash_reason=f"{prefix}{i:06d}",
        )
        service.environments[("ate-env", env_id)] = env

    client = Client(f"127.0.0.1:{port}")
    try:
        page = await client.list_environments(page_size=1000)
        assert len(page.environments) == 1000
        for i, item in enumerate(page.environments):
            assert item.status == EnvironmentStatus.CRASHED
            assert item.crash_reason == f"{prefix}{i:06d}"
    finally:
        await client.close()
        await server.stop(None)
