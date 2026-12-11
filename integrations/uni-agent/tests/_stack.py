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
"""Shared in-process gRPC fake stack helper for uni-agent provider tests."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass

import grpc.aio
from ate_env_rl import Client
from ate_env_rl._gen.ateenv.v1alpha import env_pb2_grpc, guest_pb2_grpc

from .fakes import FakeEnvironmentService, FakeFileSystemService, FakeProcessService


@dataclass
class Fakes:
    environments: FakeEnvironmentService
    processes: FakeProcessService
    filesystem: FakeFileSystemService


@contextlib.asynccontextmanager
async def serve_fakes(*, fs_servicer=None):
    """Run an in-process grpc.aio server with fake Substrate services and a bound Client."""
    server = grpc.aio.server()
    fakes = Fakes(
        FakeEnvironmentService(),
        FakeProcessService(),
        fs_servicer or FakeFileSystemService(),
    )
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes.environments, server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes.processes, server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes.filesystem, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client(f"127.0.0.1:{port}")
    try:
        yield client, fakes
    finally:
        await client.close()
        await server.stop(None)
