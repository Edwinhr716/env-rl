# Plan: Tunix integration

Status: draft, checked 2026-12-08 against `env-rl` `main` at `c454024` and `google/tunix` `main` at
`60bf6fc`. The criteria are in [acceptance-criteria.md](./acceptance-criteria.md); issue #146.

## 1. Goal

A [Tunix](https://github.com/google/tunix) training or evaluation run selects Agent Substrate as its
sandbox backend by config. Its harness, datasets and grading stay the same. The targets are the two
DeepSWE examples: the one on R2E-Gym, which the Tunix team wants to publish as a Tunix and TPU
recipe, and the distributed one on OpenHands, which the MLPerf recipe uses.

Tunix has no sandbox provider interface. Its sandbox code lives in the example itself, in two files:
the sandbox utilities, which own the fleet, and the environment class, which owns one episode. The
adapter code therefore lives in Tunix, and this repository owns the SDK surface that it calls. This
plan records that surface, so that a change here does not break Tunix without a failing criterion.

Currently, Tunix `main` supports agent-sandbox only. The Substrate backend is a pending change to
the DeepSWE example. Section 2 describes that change, and it is updated when the change merges.

## 2. Integration points

Tunix reaches this repository at four points. Each table lists what Tunix calls and what answers the
call here.

### 2.1 Sandbox utilities

The [sandbox utilities](https://github.com/google/tunix/blob/main/examples/deepswe/sandbox_utils.py)
hold one fleet per process. They build it, warm it, hand it to the environment class and tear it
down.

| What the utilities do      | On agent-sandbox                                                            | On Substrate                                                                                     |
| -------------------------- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Select the backend         | `use_agent_sandbox`                                                         | `sandbox_backend`, next to `use_agent_sandbox`. A false `use_agent_sandbox` keeps the fleet off. |
| Build the fleet            | A fleet from a cluster config and a pod template, in a Kubernetes namespace | `SandboxFleet` from `FleetConfig`, with the endpoint, the atespace and an optional base template |
| Name the task images       | An optional prefix rewrite of the image name                                | A tag-to-digest map, since an environment takes an image pinned by digest only                   |
| Warm before step 0         | Warm pools that the processes of a run share                                | `PreflightWarmer`, which puts each task image on the nodes. A pool lives in one process.         |
| Warm ahead of the rollouts | A lookahead over the dataset iterator that resizes the warm pools           | `LookaheadWarmer`, behind the same dataset iterator                                              |
| Patch R2E-Gym at start-up  | Routes R2E-Gym's sandbox backend to the fleet handle                        | A second patch, so that R2E-Gym runs without a Docker or a Kubernetes client                     |
| Tear down                  | The fleet teardown, and a reap by run id                                    | The fleet teardown at exit and on `SIGTERM`                                                      |

### 2.2 Environment class

The [environment class](https://github.com/google/tunix/blob/main/examples/deepswe/swe_env.py) runs
one episode: it acquires a sandbox, runs the agent's tool calls, grades and releases.

| What the class does                          | SDK call on Substrate                                                   |
| -------------------------------------------- | ----------------------------------------------------------------------- |
| Acquire a sandbox for the task, with retries | `SandboxFleet.acquire`                                                  |
| Build R2E-Gym's environment on the sandbox   | `make_fleet_repo_env` of the R2E-Gym adapter                            |
| Copy R2E-Gym's tool files into the sandbox   | `r2egym_command_files` of the R2E-Gym adapter                           |
| Run a tool call                              | The adapter's runtime, which runs each command through the fleet handle |
| Grade in the agent's sandbox                 | The adapter's runtime, with R2E-Gym's own grading                       |
| Grade in a clean sandbox (opt-in)            | `fresh_eval_env`, which holds a second environment for the grade        |
| Release the sandbox                          | `SandboxFleet.release`                                                  |

### 2.3 OpenHands workspace

The
[distributed DeepSWE example](https://github.com/google/tunix/tree/main/tunix/experimental/examples/deepswe_dist)
runs its agent through OpenHands. It has its own copy of the sandbox utilities, and the fleet side
is the same as in section 2.1. On Substrate, it builds the workspace of an episode on the fleet
handle, with [`integrations/openhands`](../../../integrations/openhands/README.md). The
[OpenHands plan](../openhands/README.md) owns the workspace, the layer and the template. This
section lists only what the example needs beyond sections 2.1 and 2.2.

| What the example needs                             | Where it comes from                                                                                                       |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| A workspace on the sandbox that the fleet acquired | `make_handle_workspace`. The workspace binds the sandbox, and the fleet still acquires and releases it.                   |
| The agent-server in every sandbox                  | A runtime layer, mounted next to the task image. The operator builds and pushes it, since the project publishes no image. |
| A base template that carries the layer             | Registered by the operator, with the agent-server as a sidecar and its session key. The example has to name it.           |
| A path from the rollout worker to the agent-server | The port proxy of `ate-env-api`. The workspace sends the session key of the template.                                     |
| Task images that can run the layer                 | Each task image needs glibc 2.31 or newer.                                                                                |
| A clean grade                                      | `fresh_eval_env` of the R2E-Gym adapter, as in section 2.2                                                                |

### 2.4 Harbor provider and tools

The Tunix team plans to run Harbor tasks. On Substrate, they would run through `AteEnvEnvironment`
of [`integrations/harbor`](../../../integrations/harbor/README.md). The
[Harbor plan](../harbor/README.md) owns the provider. This section lists only what a training run
needs from it.

| What a training run needs                          | What the provider does today                                                                                  |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| Tools on `PATH` in any task image                  | The `tool_paths` setting with a runtime layer (HB-18)                                                         |
| Tasks that forbid network access                   | Maps the task's network mode to an egress policy (HB-31 to HB-40)                                             |
| A lost sandbox reported as an infrastructure fault | Passes the client's transport error through unchanged (#139)                                                  |
| A timed-out command told apart from a killed one   | Returns exit code 137 at the deadline (HB-15)                                                                 |
| A bound on the output of one command               | Returns the whole output of a command, without a cap                                                          |
| Task images without a registry lookup per trial    | Uses a digest reference as is. Resolves a tag once per process, and needs `docker` for it (HB-9).             |
| No environment left after a cancelled start        | Deletes the environment when a start fails or is cancelled (HB-2). A second cancel can interrupt that delete. |

The first two rows are met, and the last one in part. Each of the others is a candidate for an issue
and an `HB-` row.

### 2.5 Configuration and recipe

The recipe lives in Tunix. It keeps the launchers and the config file of the DeepSWE example, and
adds the keys below.

```yaml
env_kwargs:
  use_agent_sandbox: true
  sandbox_backend: "substrate" # default: "agent-sandbox"
  # ...
substrate_config:
  endpoint: <host:port> # required
  atespace: "ate-env" # default
  base_template: <template> # optional on R2E-Gym, required on OpenHands
```

A run on Substrate takes three steps:

1. Resolve the task images to digests. A prepare script lists the images of the dataset, and the SDK
   resolves them into the tag-to-digest map.
2. Export the API token in the launching shell. The launcher forwards it to the orchestrator and the
   rollout workers only.
3. Launch as before. The orchestrator warms the nodes before step 0, and each rollout worker then
   acquires its environments on demand.

The cluster operator deploys `ate-env-api`, creates the atespace and the base template, sets the
default egress policy and generates the token. For the OpenHands example, the operator also builds
the agent-server layer and registers its base template.

## 3. What the integration depends on

Tunix needs the items below from this repository. Each one belongs to another plan, and this plan
only points at it.

| Tunix need                                       | Why                                                                                | Owner                                   |
| ------------------------------------------------ | ---------------------------------------------------------------------------------- | --------------------------------------- |
| A default egress policy                          | R2E-Gym installs a package in every sandbox, and its tasks declare no network mode | Egress plan, on `main` (EG-20 to EG-28) |
| A time to live that the fleet renews             | A hard-killed rollout worker leaves its environments behind                        | #132, fleet plan                        |
| Labels on an environment                         | A reap has to tell one run, and one worker, from another                           | #29, API plan                           |
| Reap and verify by label, from any process       | The launcher cleans up after a dead worker while the run continues                 | #137, fleet plan                        |
| The crash reason on an environment               | A lost rollout is classified by the reason                                         | #138, API plan                          |
| A lost sandbox raised as an infrastructure error | The R2E-Gym adapter and the OpenHands workspace return it as a failed result today | #139                                    |
| A liveness check                                 | An episode must not continue on a dead or replaced sandbox                         | #140, API and fleet plans               |
| Fault tiers in the run report                    | A run reports its infra fault rate apart from the agent's failures                 | #141, telemetry plan                    |

## 4. What it does not cover, and why

| Item                                                | Decision                                                                                                    |
| --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| An `integrations/tunix` package                     | Not planned. Tunix has no provider entry point, and the R2E-Gym adapter is already in the Python client.    |
| What Tunix does with a lost rollout                 | Left to Tunix. The SDK raises the error, and the recipe retries the rollout or leaves it out of the update. |
| The process that runs the reap after a worker dies  | Left to Tunix. The SDK gives the call and a command-line entry point (#137).                                |
| The provider behavior that Harbor tasks need        | Owned by the Harbor plan. This plan lists the asks in section 2.4.                                          |
| The OpenHands workspace, its layer and its template | Owned by the OpenHands plan. This plan lists what Tunix needs in section 2.3.                               |
| Task setup repeated in every rollout                | Not planned here. It needs a snapshot after task setup, which is on the roadmap.                            |
| Sandboxes on the TPU hosts                          | Not planned. The recipe runs its sandboxes on a CPU node pool.                                              |

## 5. Drift check for a new Tunix commit

Tunix pins this SDK at a commit, and patches the R2E-Gym version it pins. A change on either side
can break the example without a failing test here. Run this before each change to the SDK calls of
section 2, and before Tunix moves its pin.

1. Note the Tunix commit, the SDK commit that its image build installs, and its R2E-Gym pin.
2. Diff the files of section 2 against the last checked commit, in both examples. Look for a new SDK
   import, a new keyword argument on a fleet call, and a change to either R2E-Gym patch.
3. Run the SDK's R2E-Gym adapter tests with the R2E-Gym version that Tunix pins.
4. Run one DeepSWE episode on a cluster, without a training step, and compare the reward with the
   reference reward for the same instance and patch.
5. Record the result in the drift log below, and open an issue for each break.

| Date       | Tunix ref        | SDK pin in Tunix         | Result                                      | Action    |
| ---------- | ---------------- | ------------------------ | ------------------------------------------- | --------- |
| 2026-12-07 | `main` `60bf6fc` | none, agent-sandbox only | The Substrate backend is not on `main` yet. | This plan |

## 6. Order of the open work

1. The criteria of this plan, in their own pull request.
2. The time to live on the fleet (#132), then labels (#29) and the reap by label (#137).
3. The infrastructure error in the R2E-Gym adapter (#139), then the crash reason (#138) and the
   liveness check (#140).
4. The fault tiers in the run report (#141).
5. The Substrate backend merged in Tunix, and the recipe published there.
6. The cluster runs of TX-14 to TX-18 (#146).
7. The asks of section 2.4 moved into the Harbor provider, one issue for each.

The default egress policy is on `main`. What is left is the operator's policy file on the cluster,
and the run of TX-17.
