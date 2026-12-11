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

"""Direct unit tests for _TtlRenewalController and TTL observability counters."""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import random
import threading
import time
from typing import Any

import pytest

import ate_env_rl.backend._ttl as _ttl_mod
from ate_env_rl.backend._ttl import (
    _MAX_TRACKED_RUN_TEARDOWN_GENS,
    DEFAULT_RENEWAL_CONCURRENCY,
    RENEWAL_CALL_TIMEOUT_S,
    RENEWAL_MAX_BACKOFF_S,
    _RenewalEntry,
    _TtlRenewalController,
)
from ate_env_rl.config import ObservabilityConfig
from ate_env_rl.errors import NotFoundError
from ate_env_rl.loop_runner import LoopRunner


class _FakeClock:
    def __init__(self, initial: float = 1000.0) -> None:
        self._lock = threading.Lock()
        self._now = initial
        self._targets: list[_TtlRenewalController] = []

    def attach(self, ctrl: _TtlRenewalController) -> _TtlRenewalController:
        with self._lock:
            self._targets.append(ctrl)
        return ctrl

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, delta: float) -> float:
        with self._lock:
            self._now += delta
            targets = list(self._targets)
            val = self._now
        for ctrl in targets:
            ctrl.wake_nowait()
        return val


class _FakeRenewalClient:
    def __init__(self, clock: _FakeClock | None = None) -> None:
        self.clock = clock or _FakeClock()
        self.calls: list[tuple[str, float, float]] = []
        self.attempts = 0
        self.active = 0
        self.max_active = 0
        self.gate: asyncio.Event | None = None
        self.gate_ids: set[str] = set()
        self.started: asyncio.Event | None = None
        self.hang_ids: set[str] = set()
        self.fail_queue: dict[str, list[Exception]] = {}
        self.always_fail: dict[str, Exception] = {}
        self.closed = False

    async def set_time_to_live(
        self, id: str, time_to_live: float, *, atespace: str = "ate-env"
    ) -> None:
        self.attempts += 1
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.started is not None:
                self.started.set()
            if id in self.hang_ids:
                await asyncio.Event().wait()
            if self.gate is not None and (not self.gate_ids or id in self.gate_ids):
                await self.gate.wait()
            queue = self.fail_queue.get(id)
            if queue:
                raise queue.pop(0)
            if id in self.always_fail:
                raise self.always_fail[id]
            self.calls.append((id, time_to_live, self.clock.now()))
        finally:
            self.active -= 1

    async def close(self) -> None:
        self.closed = True


async def _wait_until(pred: Any, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        await asyncio.sleep(0.002)


def _wait_until_sync(pred: Any, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        time.sleep(0.002)


def _controller(
    clock: _FakeClock,
    client: _FakeRenewalClient | None = None,
    *,
    owns_client: bool = False,
    max_inflight: int = DEFAULT_RENEWAL_CONCURRENCY,
    rng_seed: int = 0,
    observe: Any = None,
) -> tuple[_TtlRenewalController, _FakeRenewalClient, list[tuple[Any, ...]]]:
    cli = client or _FakeRenewalClient(clock)
    ev: list[tuple[Any, ...]] = []
    ctrl = _TtlRenewalController(
        owns_client=owns_client,
        client_factory=lambda: cli,  # type: ignore[arg-type,return-value]
        injected_client=None if owns_client else cli,  # type: ignore[arg-type]
        atespace="ate-env",
        observe=observe if observe is not None else (lambda *args: ev.append(args)),
        clock=clock.now,
        rng=random.Random(rng_seed),
        max_inflight=max_inflight,
    )
    clock.attach(ctrl)
    return ctrl, cli, ev


async def test_ttl_controller_stagger_cadence_and_created_at_anchor() -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=42)
    try:
        for i in range(8):
            await ctrl.track_async(f"e-{i}", 90.0, "held", run_id="r1")
        dues = [ctrl._entries[f"e-{i}"].next_due_at for i in range(8)]
        assert all(1015.0 <= d < 1030.0 for d in dues)
        assert len({round(d, 4) for d in dues}) > 1

        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 8)
        for i in range(8):
            e = ctrl._entries[f"e-{i}"]
            assert e.next_due_at == pytest.approx(e.last_renewed_at + 30.0)

        clock.advance(20.0)
        await ctrl.track_async("slow", 90.0, "held", run_id="r1", created_at=1030.0)
        entry = ctrl._entries["slow"]
        assert entry.last_renewed_at == pytest.approx(1030.0)
        assert entry.next_due_at >= 1050.0
        clock.advance(10.0)
        await _wait_until(lambda: any(c[0] == "slow" for c in client.calls))
    finally:
        await ctrl.close_async()


async def test_ttl_controller_input_validation_and_invalid_entry_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = _FakeClock(1000.0)
    for bad_cap in (0, -1, True, False, 1.5):
        with pytest.raises(ValueError, match="max_inflight"):
            _controller(clock, max_inflight=bad_cap)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="injected_client"):
        _TtlRenewalController(
            owns_client=False,
            client_factory=lambda: _FakeRenewalClient(clock),  # type: ignore[arg-type,return-value]
            injected_client=None,
            atespace="ate-env",
            observe=lambda *_a: None,
        )

    ctrl, _, _ = _controller(clock)
    try:
        for bad_ttl in (0.0, -5.0, 0.5, True, False, float("nan"), float("inf"), 1e300):
            with pytest.raises(ValueError):
                await ctrl.track_async("e", bad_ttl, "held")  # type: ignore[arg-type]
        for bad_ts in (float("nan"), float("inf"), float("-inf"), True, False):
            with pytest.raises(ValueError):
                await ctrl.track_async("e", 90.0, "held", created_at=bad_ts)  # type: ignore[arg-type]

        # Defensive guard in _renew_one stops invalid mutated entry without calling RPC.
        caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
        await ctrl.track_async("mut", 90.0, "held", run_id="r1")
        ctrl._entries["mut"].ttl_s = 0.0
        clock.advance(30.0)
        await _wait_until(lambda: "mut" not in ctrl._entries)
        assert any("invalid ttl_s" in r.message for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_call_timeout_and_short_ttl_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert RENEWAL_CALL_TIMEOUT_S == 10.0
    seen_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        return await real_wait_for(aw, timeout=timeout)

    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    monkeypatch.setattr(_ttl_mod, "_wait_for", spy_wait_for)
    try:
        await ctrl.track_async("std", 90.0, "held", run_id="r1")
        await ctrl.track_async("short", 3.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) >= 2)
        assert 10.0 in seen_timeouts
        assert 1.0 in seen_timeouts
    finally:
        await ctrl.close_async()

    async def fast_wait_for(aw: Any, timeout: float | None = None) -> Any:
        if timeout == RENEWAL_CALL_TIMEOUT_S:
            return await real_wait_for(aw, timeout=0.02)
        return await real_wait_for(aw, timeout=timeout)

    clock2 = _FakeClock(1000.0)
    ctrl2, client2, _ = _controller(clock2)
    monkeypatch.setattr(_ttl_mod, "_wait_for", fast_wait_for)
    try:
        client2.hang_ids.add("hung")
        await ctrl2.track_async("hung", 90.0, "held", run_id="r1")
        clock2.advance(30.0)
        await _wait_until(lambda: ctrl2._entries["hung"].consecutive_failures >= 1)
        client2.hang_ids.discard("hung")
        clock2.advance(2.0)
        await _wait_until(lambda: len(client2.calls) == 1)
    finally:
        await ctrl2.close_async()


async def test_ttl_controller_inflight_cap_bounds_concurrency() -> None:
    assert DEFAULT_RENEWAL_CONCURRENCY == 16
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    client.gate = asyncio.Event()
    try:
        for i in range(24):
            await ctrl.track_async(f"cap-{i}", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: client.attempts == 16)
        await asyncio.sleep(0.01)
        assert client.max_active == 16
        assert client.active == 16
        client.gate.set()
        await _wait_until(lambda: len(client.calls) == 24)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_earliest_deadline_ordering() -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, max_inflight=1)
    client.gate = asyncio.Event()
    try:
        await ctrl.track_async("late-dl", 180.0, "held", run_id="r1")
        await ctrl.track_async("early-dl", 90.0, "held", run_id="r1")
        await ctrl.track_async("mid-dl", 120.0, "held", run_id="r1")
        clock.advance(60.0)
        await _wait_until(lambda: client.attempts == 1)
        client.gate.set()
        await _wait_until(lambda: len(client.calls) == 3)
        assert [c[0] for c in client.calls] == ["early-dl", "mid-dl", "late-dl"]
    finally:
        await ctrl.close_async()


async def test_ttl_controller_backoff_and_high_failure_count_no_overflow() -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=7)
    try:
        client.fail_queue["b"] = [RuntimeError(f"boom-{i}") for i in range(5)]
        await ctrl.track_async("b", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: ctrl._entries["b"].consecutive_failures == 1)
        for expected_base in (1.0, 2.0, 4.0, RENEWAL_MAX_BACKOFF_S, RENEWAL_MAX_BACKOFF_S):
            entry = ctrl._entries["b"]
            delta = entry.next_due_at - clock.now()
            assert 0.5 * expected_base <= delta <= expected_base
            prev = entry.consecutive_failures
            clock.advance(delta + 0.01)
            await _wait_until(
                lambda prev=prev: len(client.calls) == 1
                or ctrl._entries["b"].consecutive_failures > prev
            )
        assert len(client.calls) == 1
        assert ctrl._entries["b"].consecutive_failures == 0

        # Real _renew_one failure with consecutive_failures=2000 must not raise OverflowError.
        entry = ctrl._entries["b"]
        entry.consecutive_failures = 2000
        client.fail_queue["b"] = [RuntimeError("high-count")]
        clock.advance(30.0)
        await _wait_until(lambda: entry.consecutive_failures == 2001)
        delta = entry.next_due_at - clock.now()
        assert 0.5 * RENEWAL_MAX_BACKOFF_S <= delta <= RENEWAL_MAX_BACKOFF_S
        clock.advance(delta + 0.01)
        await _wait_until(lambda: len(client.calls) == 2)
        assert entry.consecutive_failures == 0
    finally:
        await ctrl.close_async()


async def test_ttl_controller_rate_limited_warning_recovery_and_late_dedup(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock)
    try:
        # Failure past 2T/3 emits ttl_late_renewal once even across repeated failures,
        # and does not double-count on eventual recovery; resets after success.
        client.always_fail["late"] = RuntimeError("apiserver busy")
        await ctrl.track_async("late", 90.0, "held", run_id="r1")
        clock.advance(61.0)
        await _wait_until(lambda: ctrl._entries["late"].consecutive_failures >= 1)
        assert events.count(("ttl_late_renewal",)) == 1
        assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 2  # late + fail

        # Subsequent failure inside T/3 suppressed (debug only) and late_recorded deduplicated.
        clock.advance(6.0)
        await _wait_until(lambda: ctrl._entries["late"].consecutive_failures >= 2)
        assert events.count(("ttl_late_renewal",)) == 1
        assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 2

        # Recover past 2T/3: no duplicate late event; INFO recovery emitted; late_recorded resets.
        client.always_fail.clear()
        clock.advance(6.0)
        await _wait_until(lambda: len(client.calls) == 1)
        assert events.count(("ttl_late_renewal",)) == 1
        assert not ctrl._entries["late"].late_recorded
        assert any(r.levelno == logging.INFO and "recovered" in r.message for r in caplog.records)

        # Next renewal cycle going past 2T/3 records a fresh late renewal.
        clock.advance(65.0)
        await _wait_until(lambda: len(client.calls) == 2)
        assert events.count(("ttl_late_renewal",)) == 2
    finally:
        await ctrl.close_async()


async def test_ttl_controller_observer_exception_isolation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)

    def _bad_observe(*_args: Any) -> None:
        raise RuntimeError("observer down")

    ctrl, client, _ = _controller(clock, observe=_bad_observe)
    try:
        await ctrl.track_async("iso", 90.0, "held", run_id="r1")
        clock.advance(61.0)
        await _wait_until(lambda: len(client.calls) == 1)
        await asyncio.sleep(0.01)
        entry = ctrl._entries["iso"]
        assert entry.last_renewed_at == pytest.approx(1061.0)
        assert entry.next_due_at == pytest.approx(1091.0)
        assert entry.consecutive_failures == 0
        assert entry.late_recorded is False
        assert len(client.calls) == 1
        assert any("observer callback" in r.message for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_not_found_and_removed_race(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock)
    try:
        await ctrl.track_async("h1", 90.0, "held", run_id="r1")
        await ctrl.track_async("p1", 90.0, "pooled")
        client.always_fail["h1"] = NotFoundError("missing held")
        client.always_fail["p1"] = NotFoundError("missing pooled")
        clock.advance(30.0)
        await _wait_until(lambda: not ctrl._entries)
        assert ("ttl_lost", "held") in events
        assert ("ttl_lost", "pooled") in events
        msgs = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("active rollout" in m for m in msgs)
        assert any("idle in pool" in m for m in msgs)

        caplog.clear()
        events.clear()
        client.gate = asyncio.Event()
        client.started = asyncio.Event()
        await ctrl.track_async("race", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await asyncio.wait_for(client.started.wait(), timeout=2.0)
        client.always_fail["race"] = NotFoundError("already gone")
        await ctrl.remove_for_delete_async("race")
        client.gate.set()
        await asyncio.sleep(0.02)
        assert caplog.records == []
        assert events == []
    finally:
        await ctrl.close_async()


async def test_ttl_controller_restore_after_failed_delete_and_fencing() -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        await ctrl.track_async("a1", 90.0, "held", run_id="r1", teardown_gen=1)
        removed1 = await ctrl.remove_for_delete_async("a1")
        assert removed1 is not None
        clock.advance(5.0)
        await ctrl.restore_after_failed_delete_async("a1", removed1, run_id="r1", teardown_gen=1)
        await _wait_until(lambda: any(c[0] == "a1" for c in client.calls))

        # restore_after_failed_delete_nowait schedules immediate renewal without advancing T/3.
        await ctrl.track_async("a2", 90.0, "held", run_id="r1", teardown_gen=1)
        removed2 = await ctrl.remove_for_delete_async("a2")
        assert removed2 is not None
        client.calls.clear()
        ctrl.restore_after_failed_delete_nowait("a2", removed2, run_id="r1", teardown_gen=1)
        await _wait_until(lambda: any(c[0] == "a2" for c in client.calls))

        # Reap bumps run r1 and pool teardown gen -> stale restores are fenced out.
        await ctrl.remove_for_teardown_async(["a1"], run_id="r1", teardown_gen=5)
        await ctrl.restore_after_failed_delete_async("stale-r1", removed1, run_id="r1", teardown_gen=4)
        pooled_entry = _RenewalEntry("stale-p", 90.0, "pooled", 1000.0, 1020.0)
        ctrl.restore_after_failed_delete_nowait("stale-p", pooled_entry, run_id=None, teardown_gen=4)
        await asyncio.sleep(0.01)
        assert "stale-r1" not in ctrl._entries
        assert "stale-p" not in ctrl._entries
    finally:
        await ctrl.close_async()


async def test_ttl_controller_report_warm_claim_not_found_and_remove_nowait(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, _, events = _controller(clock)
    try:
        await ctrl.track_async("w-gone", 90.0, "pooled")
        await ctrl.report_warm_claim_not_found_async("w-gone")
        assert "w-gone" not in ctrl._entries
        assert events == [("ttl_lost", "pooled")]
        assert any("idle in pool" in r.message for r in caplog.records)

        # Repeated report after already removed is a silent no-op.
        caplog.clear()
        events.clear()
        await ctrl.report_warm_claim_not_found_async("w-gone")
        assert events == []
        assert caplog.records == []

        await ctrl.track_async("tmp", 90.0, "held", run_id="r1")
        assert ctrl._task is not None
        ctrl.remove_nowait("tmp")
        await _wait_until(lambda: "tmp" not in ctrl._entries and ctrl._task is None)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_exception_isolation_and_restart(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        await ctrl.track_async("bad", 90.0, "held", run_id="r1")
        await ctrl.track_async("good", 90.0, "held", run_id="r2")
        client.always_fail["bad"] = RuntimeError("kaboom")
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "good" for c in client.calls))

        first_task = ctrl._task
        assert first_task is not None
        first_task.cancel()
        await _wait_until(lambda: ctrl._task is not None and ctrl._task is not first_task)
        assert any(r.levelno == logging.ERROR for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_repeated_crash_restart_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        scheduled_delays: list[float] = []
        loop = asyncio.get_running_loop()
        orig_call_later = loop.call_later

        def _spy_call_later(delay: float, cb: Any, *args: Any) -> asyncio.TimerHandle:
            if cb == ctrl._ensure_task_on_loop:
                scheduled_delays.append(delay)
                return orig_call_later(0.01, cb, *args)
            return orig_call_later(delay, cb, *args)

        monkeypatch.setattr(loop, "call_later", _spy_call_later)
        crashes_left = 2

        def _flaky_clock() -> float:
            nonlocal crashes_left
            if crashes_left > 0:
                crashes_left -= 1
                raise RuntimeError("boom")
            return clock.now()

        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        ctrl._clock = _flaky_clock
        ctrl.wake_nowait()
        # 1st crash restarts immediately; 2nd crash hits call_later backoff (0.1s).
        await _wait_until(lambda: len(scheduled_delays) == 1)
        assert scheduled_delays == [0.1]
        await _wait_until(lambda: ctrl._task is not None and ctrl._pending_restart_timer is None)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 1)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_second_clock_call_crash_keeps_crash_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        scheduled_delays: list[float] = []
        loop = asyncio.get_running_loop()
        orig_call_later = loop.call_later

        def _spy_call_later(delay: float, cb: Any, *args: Any) -> asyncio.TimerHandle:
            if cb == ctrl._ensure_task_on_loop:
                scheduled_delays.append(delay)
                return orig_call_later(0.01, cb, *args)
            return orig_call_later(delay, cb, *args)

        monkeypatch.setattr(loop, "call_later", _spy_call_later)
        call_num = 0
        crashes_left = 2

        def _fail_on_second_clock_call() -> float:
            nonlocal call_num, crashes_left
            call_num += 1
            # Every task start calls _clock() once at top of loop and once before wait_for.
            if crashes_left > 0 and call_num % 2 == 0:
                crashes_left -= 1
                raise RuntimeError("delay clock crash")
            return clock.now()

        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        ctrl._clock = _fail_on_second_clock_call
        ctrl.wake_nowait()
        await _wait_until(lambda: len(scheduled_delays) == 1)
        assert scheduled_delays == [0.1]
        await _wait_until(lambda: ctrl._task is not None and ctrl._pending_restart_timer is None)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 1)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_teardown_fencing_and_lru_cap() -> None:
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    try:
        await ctrl.remove_for_teardown_async([], run_id="r1", teardown_gen=2)
        await ctrl.track_async("pooled-stale", 90.0, "pooled", teardown_gen=1)
        await ctrl.track_async("r1-stale", 90.0, "held", run_id="r1", teardown_gen=1)
        await ctrl.track_async("r2-fresh", 90.0, "held", run_id="r2", teardown_gen=1)
        assert "pooled-stale" not in ctrl._entries
        assert "r1-stale" not in ctrl._entries
        assert "r2-fresh" in ctrl._entries

        await ctrl.track_async("w1", 90.0, "pooled", teardown_gen=2)
        ctrl.set_state_nowait("w1", "held", run_id="r3")
        await asyncio.sleep(0.01)
        assert ctrl._entries["w1"].state == "held"
        assert ctrl._entries["w1"].run_id == "r3"

        # Exceed _MAX_TRACKED_RUN_TEARDOWN_GENS: LRU eviction bounds dict and preserves fence.
        total = _MAX_TRACKED_RUN_TEARDOWN_GENS + 50
        for idx in range(total):
            ctrl._record_teardown_gen(f"run-{idx}", idx + 1)
        assert len(ctrl._min_run_teardown_gen) == _MAX_TRACKED_RUN_TEARDOWN_GENS
        assert ctrl._min_evicted_run_teardown_gen == 50
        assert ctrl._is_stale_teardown("held", "run-0", 49)
        assert not ctrl._is_stale_teardown("held", "never-reaped", 50)

        # Fences remain monotonic across standalone close and reuse.
        await ctrl.close_async()
        await ctrl.track_async("stale-r1-after-close", 90.0, "held", run_id="r1", teardown_gen=49)
        await ctrl.track_async("stale-pool-after-close", 90.0, "pooled", teardown_gen=1)
        assert "stale-r1-after-close" not in ctrl._entries
        assert "stale-pool-after-close" not in ctrl._entries
    finally:
        await ctrl.close_async()


def test_ttl_controller_owned_runner_tracks_before_loop_starts_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered_run_loop = threading.Event()
    allow_run_forever = threading.Event()
    enqueued = threading.Event()
    orig_run_loop = LoopRunner._run_loop

    def gated_run_loop(self: LoopRunner) -> None:
        if self._thread.name == "ate-substrate-driver-ttl":
            entered_run_loop.set()
            allow_run_forever.wait(timeout=5.0)
        orig_run_loop(self)

    orig_ensure = _TtlRenewalController._ensure_owned_runner

    def wrapped_ensure(ctrl_self: _TtlRenewalController) -> LoopRunner | None:
        first_init = ctrl_self._runner is None
        runner = orig_ensure(ctrl_self)
        if first_init and runner is not None:
            orig_call_soon = runner.loop.call_soon_threadsafe

            def tracked_call_soon(cb: Any, *args: Any, **kwargs: Any) -> Any:
                h = orig_call_soon(cb, *args, **kwargs)
                enqueued.set()
                return h

            runner.loop.call_soon_threadsafe = tracked_call_soon  # type: ignore[method-assign]
        return runner

    monkeypatch.setattr(LoopRunner, "_run_loop", gated_run_loop)
    monkeypatch.setattr(_ttl_mod._TtlRenewalController, "_ensure_owned_runner", wrapped_ensure)

    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    try:
        err: list[BaseException] = []
        done = threading.Event()

        def worker() -> None:
            try:
                asyncio.run(ctrl.track_async("early", 90.0, "held", run_id="r1"))
            except BaseException as exc:  # noqa: BLE001
                err.append(exc)
            finally:
                done.set()

        t = threading.Thread(target=worker)
        t.start()
        assert entered_run_loop.wait(timeout=5.0)
        assert enqueued.wait(timeout=5.0)
        assert ctrl._runner is not None and not ctrl._runner.loop.is_running()
        allow_run_forever.set()
        assert done.wait(timeout=5.0)
        t.join(timeout=2.0)
        assert err == []
        assert "early" in ctrl._entries
        clock.advance(30.0)
        _wait_until_sync(lambda: [c[0] for c in client.calls] == ["early"])
    finally:
        allow_run_forever.set()
        ctrl.close_sync()
        assert client.closed


async def test_ttl_controller_call_on_loop_stop_and_cancel_races(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    queued = threading.Event()
    orig_call_soon = runner.loop.call_soon_threadsafe
    dropped = False

    def drop_first(cb: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal dropped
        if not dropped:
            dropped = True
            queued.set()
            return None
        return orig_call_soon(cb, *args, **kwargs)

    monkeypatch.setattr(runner.loop, "call_soon_threadsafe", drop_first)
    call_task = asyncio.create_task(ctrl._call_on_loop(lambda: "should-unblock"))
    assert await asyncio.to_thread(queued.wait, 5.0)
    await asyncio.to_thread(ctrl.close_sync)
    assert await asyncio.wait_for(call_task, timeout=5.0) is None

    ctrl2, _, _ = _controller(clock)
    loop_errors: list[dict[str, Any]] = []
    runner2 = LoopRunner("ttl-cancel-test")
    runner2.loop.set_exception_handler(lambda _loop, ctx: loop_errors.append(ctx))
    ctrl2._owns_client = True
    ctrl2._runner = runner2
    ctrl2._loop = runner2.loop
    try:
        for _ in range(15):
            gate = threading.Event()
            release = threading.Event()
            runner2.loop.call_soon_threadsafe(
                lambda e=gate, g=release: (e.set(), g.wait(timeout=2.0))
            )
            assert gate.wait(timeout=2.0)
            task = asyncio.create_task(ctrl2._call_on_loop(lambda: True))
            await _wait_until(lambda: bool(ctrl2._pending_calls))
            next(iter(ctrl2._pending_calls)).cancel()
            release.set()
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.CancelledError:
                pass
            runner2.run(asyncio.sleep(0))
        assert loop_errors == []
    finally:
        ctrl2._owns_client = False
        ctrl2._runner = None
        ctrl2._loop = None
        runner2.stop()
        await ctrl2.close_async()


def test_ttl_controller_injected_closed_loop_recovery_and_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl.track_async("x1", 90.0, "held", run_id="r1"))
        clock.advance(30.0)
        loop1.run_until_complete(_wait_until(lambda: len(client.calls) == 1))
    finally:
        loop1.close()

    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(ctrl.track_async("x2", 90.0, "held", run_id="r1"))
        assert ctrl._loop is loop2
        assert any(r.levelno == logging.ERROR for r in caplog.records)
        client.calls.clear()
        clock.advance(30.0)
        loop2.run_until_complete(_wait_until(lambda: {c[0] for c in client.calls} == {"x1", "x2"}))
        loop2.run_until_complete(ctrl.close_async())
        assert ctrl._entries == {}
    finally:
        loop2.close()


def test_ttl_controller_injected_loop_close_sync_and_timeout_fallback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    runner = LoopRunner("injected-sync-close")
    try:
        runner.run(ctrl.track_async("s1", 90.0, "held", run_id="r1"))
        ctrl.close_sync()
        assert ctrl._entries == {}
        assert ctrl._task is None

        # Timeout fallback schedules _close_reset on injected loop thread rather than caller thread.
        caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
        runner.run(ctrl.track_async("s2", 90.0, "held", run_id="r1"))
        reset_threads: list[int] = []
        orig_reset = ctrl._close_reset

        def _spy_reset(**kwargs: Any) -> None:
            reset_threads.append(threading.get_ident())
            orig_reset(**kwargs)

        monkeypatch.setattr(ctrl, "_close_reset", _spy_reset)
        orig_rcts = asyncio.run_coroutine_threadsafe

        def _timeout_rcts(coro: Any, loop: asyncio.AbstractEventLoop) -> Any:
            fut = orig_rcts(coro, loop)
            orig_result = fut.result

            def _raise_timeout(*args: Any, **kwargs: Any) -> Any:
                orig_result(timeout=5.0)
                raise concurrent.futures.TimeoutError()

            fut.result = _raise_timeout  # type: ignore[method-assign]
            return fut

        monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _timeout_rcts)
        caller_tid = threading.get_ident()
        ctrl.close_sync()
        _wait_until_sync(lambda: len(reset_threads) == 1)
        assert reset_threads[0] != caller_tid
        assert ctrl._entries == {}
        assert any("Timed out or cancelled" in r.message for r in caplog.records)
    finally:
        runner.stop()


def test_ttl_controller_close_on_owned_runner_thread_stops_runner() -> None:
    for use_async in (True, False):
        clock = _FakeClock(1000.0)
        ctrl, client, _ = _controller(clock, owns_client=True)
        runner = ctrl._ensure_owned_runner()
        assert runner is not None
        runner_thread = runner._thread
        runner.run(ctrl.track_async("owned", 90.0, "held", run_id="r1"))
        _wait_until_sync(lambda: ctrl._client is not None)
        if use_async:
            runner.run(ctrl.close_async())
        else:
            done = threading.Event()
            runner.loop.call_soon_threadsafe(lambda: (ctrl.close_sync(), done.set()))
            assert done.wait(timeout=5.0)
        runner_thread.join(timeout=5.0)
        assert not runner_thread.is_alive()
        assert client.closed
        assert ctrl._entries == {}


def test_ttl_controller_close_async_on_owned_runner_thread_stops_even_if_client_close_raises() -> (
    None
):
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)

    async def _failing_close() -> None:
        raise RuntimeError("close boom")

    client.close = _failing_close  # type: ignore[method-assign]
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    runner_thread = runner._thread
    runner.run(ctrl.track_async("owned", 90.0, "held", run_id="r1"))
    _wait_until_sync(lambda: ctrl._client is not None)
    with pytest.raises(RuntimeError, match="close boom"):
        runner.run(ctrl.close_async())
    runner_thread.join(timeout=5.0)
    assert not runner_thread.is_alive()
    assert ctrl._entries == {}


async def test_ttl_controller_standalone_close_allows_reuse_and_begin_close_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    try:
        # Standalone close_async leaves controller reusable on a fresh runner.
        await ctrl.track_async("first", 90.0, "held", run_id="r1")
        await ctrl.close_async()
        assert not ctrl._closing

        await ctrl.track_async("reused", 90.0, "held", run_id="r2")
        assert "reused" in ctrl._entries
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "reused" for c in client.calls))

        # begin_close() rejects track_async with a WARNING until end_close().
        caplog.clear()
        ctrl.begin_close()
        await ctrl.track_async("blocked", 90.0, "held", run_id="r2")
        assert "blocked" not in ctrl._entries
        assert any(
            r.levelno == logging.WARNING and "controller is closing" in r.message
            for r in caplog.records
        )

        ctrl.end_close()
        await ctrl.track_async("restored", 90.0, "held", run_id="r2")
        assert "restored" in ctrl._entries
    finally:
        ctrl.end_close()
        await ctrl.close_async()


async def test_ttl_controller_removals_and_teardown_work_during_begin_close() -> None:
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    try:
        await ctrl.track_async("del-1", 90.0, "held", run_id="r1")
        await ctrl.track_async("reap-1", 90.0, "held", run_id="r1")
        await ctrl.track_async("pool-1", 90.0, "pooled")

        ctrl.begin_close()
        removed = await ctrl.remove_for_delete_async("del-1")
        assert removed is not None
        assert "del-1" not in ctrl._entries

        await ctrl.remove_for_teardown_async(["reap-1", "pool-1"], run_id="r1", teardown_gen=2)
        assert ctrl._entries == {}
    finally:
        ctrl.end_close()
        await ctrl.close_async()


async def test_ttl_controller_reuse_during_on_loop_thread_stop_keeps_new_runner_futures() -> None:
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    old_runner = ctrl._ensure_owned_runner()
    assert old_runner is not None
    stop_entered = threading.Event()
    release_stop = threading.Event()
    orig_stop = old_runner.stop

    def _gated_stop() -> None:
        stop_entered.set()
        release_stop.wait(timeout=5.0)
        orig_stop()

    old_runner.stop = _gated_stop  # type: ignore[method-assign]
    try:
        await ctrl.track_async("old", 90.0, "held", run_id="r1")
        await asyncio.to_thread(old_runner.run, ctrl.close_async())
        assert await asyncio.to_thread(stop_entered.wait, 5.0)

        # Immediately reuse controller while old runner's helper stop is still in progress.
        await ctrl.track_async("fresh", 90.0, "held", run_id="r2")
        assert "fresh" in ctrl._entries
        new_runner = ctrl._runner
        assert new_runner is not None and new_runner is not old_runner

        # Hold a pending _call_on_loop on new_runner while old_runner finishes stopping.
        new_gate_entered = threading.Event()
        new_gate_release = threading.Event()
        new_runner.loop.call_soon_threadsafe(
            lambda: (new_gate_entered.set(), new_gate_release.wait(timeout=5.0))
        )
        assert await asyncio.to_thread(new_gate_entered.wait, 5.0)
        pending_new_call = asyncio.create_task(ctrl._call_on_loop(lambda: "kept"))
        await _wait_until(lambda: bool(ctrl._pending_calls))

        release_stop.set()
        await asyncio.to_thread(old_runner._thread.join, 5.0)
        assert not old_runner._thread.is_alive()
        assert not pending_new_call.done()
        new_gate_release.set()
        assert await asyncio.wait_for(pending_new_call, timeout=5.0) == "kept"

        client.calls.clear()
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "fresh" for c in client.calls))
    finally:
        release_stop.set()
        await ctrl.close_async()


def test_ttl_observability_counters_and_report() -> None:
    from ate_env_rl.observability import Observer, RunReport

    try:
        from prometheus_client import CollectorRegistry

        reg: Any = CollectorRegistry()
    except ImportError:
        reg = None

    obs = Observer(ObservabilityConfig(enable_metrics=(reg is not None)), registry=reg)
    with pytest.raises(ValueError, match="state"):
        obs.ttl_lost("substrate", "invalid")
    with obs.run("none", backend="substrate") as report:
        obs.ttl_late_renewal("substrate")
        obs.ttl_lost("substrate", "held")
        obs.ttl_lost("substrate", "pooled")
        with pytest.raises(ValueError, match="state"):
            report.add_ttl_lost("bogus")

    assert isinstance(report, RunReport)
    assert report.ttl_late_renewals == 1
    assert report.ttl_lost_held == 1
    assert report.ttl_lost_pooled == 1
    assert report.to_dict()["ttl"] == {
        "late_renewals": 1,
        "lost_held": 1,
        "lost_pooled": 1,
    }
    assert "ttl: late_renewals=1  lost_held=1  lost_pooled=1" in report.summary()
    if reg is not None:
        assert (
            reg.get_sample_value("ate_env_fleet_ttl_late_renewals_total", {"backend": "substrate"})
            == 1.0
        )
        assert (
            reg.get_sample_value(
                "ate_env_fleet_ttl_lost_environments_total",
                {"backend": "substrate", "state": "held"},
            )
            == 1.0
        )
        assert (
            reg.get_sample_value(
                "ate_env_fleet_ttl_lost_environments_total",
                {"backend": "substrate", "state": "pooled"},
            )
            == 1.0
        )
