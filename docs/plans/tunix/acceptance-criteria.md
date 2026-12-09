# Tunix integration: acceptance criteria

Status: describes `main` at `c454024` and `google/tunix` `main` at `60bf6fc`, checked 2026-12-08.
The plan is in [README.md](./README.md). `TX-1` to `TX-10` are met on `main`. `TX-11` to `TX-13` are
open and tracked in #139. `TX-14` to `TX-19` need a cluster and the Substrate backend in Tunix, and
are tracked in #146. The tests of the open rows do not exist yet. The pull request that meets a row
adds its tests and marks it met.

Status values: **met** (on `main`, with the tests named), **open** (planned, no pull request),
**ongoing** (a recurring task with no end state).

Ids run `TX-1` to `TX-19` in document order. The letter in a section title names the group (A, F, V,
X) and is not part of the id. The unit tests are in
[`clients/python/tests/test_r2egym.py`](../../../clients/python/tests/test_r2egym.py) and run
against a fake R2E-Gym, without a cluster.

## R2E-Gym adapter (A)

The environment class of Tunix calls the R2E-Gym adapter of the Python client for every episode.
These rows describe the adapter as it is on `main`.

| ID    | Criterion                                                                                                                                                                                                                                                    | Status | Tests                                                                                                                                                                                                                                             |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| TX-1  | The adapter module imports, also with a star import, when R2E-Gym is not installed. The first call that needs R2E-Gym raises `RuntimeError` and names the install.                                                                                           | met    | `test_star_import_works_without_r2egym`, `test_guard_without_r2egym`, `test_adapters_exposes_r2egym_without_openhands`                                                                                                                            |
| TX-2  | `make_fleet_repo_env(handle)` returns R2E-Gym's environment bound to the environment that the handle holds, without a Docker or a Kubernetes client. Its `close()` deletes nothing. A handle whose task has no dataset row raises, and a failed bind raises. | met    | `test_bind_without_kubernetes_and_no_op_teardown`, `test_requires_the_dataset_row`, `test_bind_failure_raises`                                                                                                                                    |
| TX-3  | A command that exits non-zero, or that times out, returns as R2E-Gym's `(output, exit code)` result. It does not raise.                                                                                                                                      | met    | `test_run_maps_exit_codes_timeouts_and_errors`                                                                                                                                                                                                    |
| TX-4  | Each command runs with R2E-Gym's `PATH` and with `docker_kwargs["environment"]`, given as a mapping or as a list of `KEY=VALUE` strings. An invalid value raises before any command reaches the environment.                                                 | met    | `test_run_uses_the_r2e_path_and_docker_environment`, `test_docker_environment_can_be_a_list_of_key_value_strings`, `test_invalid_docker_environment_runs_no_command`                                                                              |
| TX-5  | A copy into the environment arrives as a tar archive whose members are owned by root, extracted into the destination. A failed copy surfaces the error of the extract. A copy that times out says so and removes the staged archive.                         | met    | `test_copy_stages_a_tar_and_extracts_into_the_destination`, `test_copy_extracts_with_real_tar_and_mkdir`, `test_copy_archives_members_as_root`, `test_failed_copy_surfaces_the_tar_error`, `test_copy_timeout_says_so_and_removes_the_staged_tar` |
| TX-6  | `r2egym_command_files()` returns the four tool files of the `r2egym` scaffold from the installed package. `make_fleet_repo_env(handle, command_files=...)` copies them into the environment.                                                                 | met    | `test_command_files_come_from_the_package_directory`, `test_command_files_are_copied_in`                                                                                                                                                          |
| TX-7  | `compute_reward()` runs its commands with the `grade` phase, and the agent's commands carry no phase. A grade that raises leaves the next command without the phase.                                                                                         | met    | `test_compute_reward_execs_with_grade_phase`, `test_compute_reward_failure_clears_the_grade_phase`                                                                                                                                                |
| TX-8  | `reset()` binds the same handle again. A bind that fails raises.                                                                                                                                                                                             | met    | `test_reset_rebinds_and_detects_a_failed_rebind`                                                                                                                                                                                                  |
| TX-9  | `fresh_eval_env(fleet, handle)` acquires a second environment for the same task and releases it on exit. It raises `TypeError` for an async fleet. It checks R2E-Gym and the dataset row before the acquire, so a failed check holds no environment.         | met    | `test_fresh_eval_env_acquires_a_second_environment_and_releases_it`, `test_fresh_eval_env_rejects_an_async_fleet`, `test_fresh_eval_env_validates_before_it_acquires`, `test_fresh_eval_env_without_r2egym_acquires_nothing`                      |
| TX-10 | Rollouts on several threads build the adapter's classes once. The bypass of R2E-Gym's Kubernetes client applies only to the thread that binds.                                                                                                               | met    | `test_classes_are_built_once_under_concurrency`, `test_kubernetes_bypass_is_thread_local_and_holds_no_lock`                                                                                                                                       |

## Lost sandbox (F)

Currently, the adapter catches every error of a command and returns it as output with exit code
`-1`. The agent then reads a lost sandbox as a tool result, and the episode ends with reward 0.
These rows change that, and `TX-11` changes the test of `TX-3`.

| ID    | Criterion                                                                                                                                                                                                   | Status      | Tests                                                                                                          |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | -------------------------------------------------------------------------------------------------------------- |
| TX-11 | A command on a lost sandbox raises the SDK's typed infrastructure error, with its retryable flag. It does not return as output. `TX-3` still holds for a command that fails or times out in a live sandbox. | open (#139) | `test_tx11_lost_sandbox_raises_infrastructure_error`, `test_tx11_failed_command_in_a_live_sandbox_is_a_result` |
| TX-12 | `compute_reward()` on a lost sandbox raises the same error and returns no reward.                                                                                                                           | open (#139) | `test_tx12_compute_reward_on_a_lost_sandbox_raises`                                                            |
| TX-13 | The adapter sends no second call to an environment that has crashed.                                                                                                                                        | open (#139) | `test_tx13_no_second_call_to_a_crashed_environment`                                                            |

## Live (V)

These rows run Tunix on a cluster. Their evidence is a run, named in the notes below the table with
its date and versions.

| ID    | Criterion                                                                                                                                                                                                                   | Status                           | Tests                                    |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------- | ---------------------------------------- |
| TX-14 | One DeepSWE episode from Tunix with the Substrate backend, on the `r2egym` scaffold and without a training step, gives the reference reward for the same instance and patch.                                                | open (#146)                      | manual run, recorded in the pull request |
| TX-15 | The episode of `TX-14` with clean grading gives the same reward, and holds a second environment only during the grade.                                                                                                      | open (#146)                      | manual run, recorded in the pull request |
| TX-16 | One episode of the distributed DeepSWE example with the Substrate backend, through the OpenHands workspace and without a training step, gives the reference reward for the same instance and patch.                         | open (#146)                      | manual run, recorded in the pull request |
| TX-17 | On a server whose default egress policy allows the package index, R2E-Gym's setup install succeeds in an environment that Tunix acquires. The file editor tool then works on an image that lacks the package.               | open (#146)                      | manual run, recorded in the pull request |
| TX-18 | After a rollout worker of a Tunix run is hard-killed, a reap by label from another process deletes that worker's environments and none of another worker. Without a reap, the server deletes them after their time to live. | open (#146, after #132 and #137) | manual run, recorded in the pull request |

## Drift (X)

| ID    | Criterion                                                                                                                                                                              | Status         | Tests                                               |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- | --------------------------------------------------- |
| TX-19 | The drift check of [README.md](./README.md) section 5 runs before each change to the SDK calls of its section 2, and before Tunix moves its pin. Each run adds a row to the drift log. | ongoing (#146) | the drift log of [README.md](./README.md) section 5 |

## Criteria that other plans own

Tunix depends on the rows below. This plan does not restate them.

| Tunix need                                                      | Owner rows                                             |
| --------------------------------------------------------------- | ------------------------------------------------------ |
| A default egress policy on the service                          | `EG-20` to `EG-29`, met except the e2e test of `EG-29` |
| Deny-all egress for the grading environment                     | `FL-32`                                                |
| Teardown at exit and on `SIGTERM`                               | `FL-5` to `FL-7`                                       |
| Verify after a teardown                                         | `FL-18`, `FL-19`                                       |
| Tools on `PATH` from a runtime layer, for Harbor tasks          | `HB-18`                                                |
| The OpenHands workspace on a fleet handle, and its caller token | `OH-3`, `OH-4`, `OH-6`                                 |
| A time to live that the fleet renews                            | New fleet rows, from the criteria pull request of #132 |
| Labels, and a reap and verify by label                          | New API and fleet rows, from #29 and #137              |
| The crash reason and the liveness check                         | New API and fleet rows, from #138 and #140             |
| Fault tiers in the run report                                   | New telemetry rows, from #141                          |

The asks of [README.md](./README.md) section 2.4 become `HB-` rows of the Harbor plan when each gets
its issue.
