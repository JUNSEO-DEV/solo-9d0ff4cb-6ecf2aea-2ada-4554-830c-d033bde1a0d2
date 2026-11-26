"""Real-time tests for the event-driven background scheduler.

These tests use the real monotonic clock and real scheduler thread.  Timing
bounds are deliberately generous so they stay reliable on a loaded machine
while still distinguishing "woke at the deadline" from "only ran when the
test polled afterwards".
"""

from __future__ import annotations

import random
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.network import NetworkEngine  # noqa: E402


@pytest.fixture()
def engine():
    eng = NetworkEngine()
    eng.start_scheduler()
    try:
        yield eng
    finally:
        eng.stop_scheduler()


def assert_fired_near_deadline(command: dict, deadline: int, slack_ms: int = 700) -> None:
    # Generous upper bound on purpose: CI can be heavily oversubscribed.
    # Execution itself is proven by inspecting the real command object
    # without calling process_due_commands, so foreground scans cannot fake
    # this regardless of slack.
    executed_at = command["executed_at_clock_ms"]
    assert executed_at is not None
    assert deadline - 100 <= executed_at <= deadline + slack_ms


def test_idle_queue_parks_and_check_count_does_not_grow(engine: NetworkEngine) -> None:
    first = engine.snapshot()
    assert first["pending_command_count"] == 0
    assert first["scheduler"]["running"] is True
    assert first["scheduler"]["wait_mode"] == "parked"
    start_count = first["scheduler_check_count"]

    # No mutation for ~half a second: the old implementation would have run
    # ~10 fixed 50ms polls; the event-driven one stays parked.
    time.sleep(0.5)

    second = engine.snapshot()
    assert second["scheduler_check_count"] == start_count
    assert second["background_check_count"] == start_count
    assert second["due_check_count"] == start_count


def test_check_counter_counts_deadline_scans_not_replan_wakes(engine: NetworkEngine) -> None:
    engine.set_delays("l41", open_delay_ms=400)
    engine.unplug("l23")

    # Issuing the command wakes the parked thread to plan its wait, but that
    # replan wake is not a due check: counter stays zero before deadline.
    time.sleep(0.15)
    assert engine.scheduler_check_count == 0

    time.sleep(0.9)  # well past the 400ms deadline
    # One deadline scan drains the single command; foreground snapshot does
    # not increment the background counter.
    engine.snapshot()
    assert engine.scheduler_check_count == 1


def test_background_executes_due_command_without_any_polling(engine: NetworkEngine) -> None:
    engine.set_delays("l41", open_delay_ms=300)
    engine.unplug("l23")
    with engine._lock:
        command = next(c for c in engine.commands if c["link_id"] == "l41" and c["action"] == "open")
        deadline = command["execute_at_clock_ms"]

    # Deliberately make NO engine/HTTP call until well after the deadline:
    # this models all browser pages being closed.
    time.sleep(1.0)

    assert command["status"] == "executed"
    assert command["result"] == "forwarding"
    # It fired near its original deadline, not at the later inspection time.
    assert_fired_near_deadline(command, deadline)

    snapshot = engine.snapshot()
    assert snapshot["scheduler_check_count"] >= 1
    l41 = next(link for link in snapshot["links"] if link["id"] == "l41")
    assert l41["state"] == "forwarding"


def test_earlier_command_wakes_scheduler_early_but_keeps_long_deadline(engine: NetworkEngine) -> None:
    with engine._lock:
        long_command = engine._issue_command_locked("l12", "block", 4000)

    time.sleep(0.2)
    with engine._lock:
        short_command = engine._issue_command_locked("l34", "block", 300)
        short_deadline = short_command["execute_at_clock_ms"]
        long_deadline = long_command["execute_at_clock_ms"]

    # Short deadline (~500ms drill) comes long before the 4000ms wait.
    time.sleep(1.0)

    assert short_command["status"] == "executed"
    assert_fired_near_deadline(short_command, short_deadline)
    # The earlier wake must not reschedule the already-issued long command.
    assert long_command["status"] == "pending"
    assert long_command["execute_at_clock_ms"] == long_deadline


def test_reset_drops_stale_wake_and_holds_counter_at_zero(engine: NetworkEngine) -> None:
    engine.set_delays("l41", open_delay_ms=1000)
    engine.unplug("l23")
    with engine._lock:
        old_command = next(c for c in engine.commands if c["link_id"] == "l41" and c["status"] == "pending")
        old_id = old_command["id"]

    time.sleep(0.2)
    engine.reset()
    assert engine.scheduler_check_count == 0
    new_generation = engine._scheduler_generation

    # Wait well past the old command's original deadline.
    time.sleep(1.4)

    # The stale wake after reset must not execute or write the old command.
    assert old_command["status"] == "pending"
    assert old_command["result"] is None
    assert old_command["executed_at_clock_ms"] is None

    snapshot = engine.snapshot()
    assert snapshot["scheduler_generation"] == new_generation
    assert all(command["id"] != old_id for command in snapshot["commands"])
    # Empty new queue: scheduler parked, counter never grows by itself.
    assert snapshot["scheduler_check_count"] == 0
    time.sleep(0.3)
    assert engine.snapshot()["scheduler_check_count"] == 0


def test_new_commands_after_reset_still_run_on_schedule(engine: NetworkEngine) -> None:
    engine.set_delays("l41", open_delay_ms=2000)
    engine.unplug("l23")
    time.sleep(0.1)
    engine.reset()

    engine.set_delays("l41", open_delay_ms=300)
    engine.unplug("l23")
    with engine._lock:
        new_command = next(c for c in engine.commands if c["link_id"] == "l41" and c["action"] == "open")
        deadline = new_command["execute_at_clock_ms"]

    time.sleep(0.9)
    assert new_command["status"] == "executed"
    assert new_command["result"] == "forwarding"
    assert_fired_near_deadline(new_command, deadline)
    assert engine.snapshot()["scheduler_check_count"] >= 1


def test_background_runs_full_failover_switchback_chain_without_polling(engine: NetworkEngine) -> None:
    for link_id in ("l41", "l23"):
        engine.set_delays(link_id, open_delay_ms=250, block_delay_ms=250)

    engine.unplug("l23")
    time.sleep(0.05)
    engine.plug("l23")

    # open l41 (~250) -> issue block l41 -> block (~500) -> issue open l23 -> open (~750)
    time.sleep(1.5)

    snapshot = engine.snapshot()
    states = {link["id"]: link["state"] for link in snapshot["links"]}
    assert states == {
        "l12": "forwarding",
        "l23": "forwarding",
        "l34": "forwarding",
        "l41": "blocked",
    }
    assert snapshot["topology"]["loop_free"] is True


def test_stale_generation_check_is_dropped_deterministically() -> None:
    eng = NetworkEngine()  # scheduler intentionally not started
    old_generation = eng._scheduler_generation
    eng.reset()

    assert eng.run_background_check_now(old_generation) is False
    assert eng.scheduler_check_count == 0

    current_generation = eng._scheduler_generation
    assert eng.run_background_check_now(current_generation) is True
    assert eng.scheduler_check_count == 1
    # A foreground snapshot must not count as a background check.
    eng.snapshot()
    assert eng.scheduler_check_count == 1


def test_reset_wake_interleaving_never_runs_detached_commands() -> None:
    random.seed(987654)
    eng = NetworkEngine()
    eng.start_scheduler()
    zombies: list[dict] = []
    try:
        link_ids = ["l12", "l23", "l34", "l41"]
        for _ in range(20):
            delay_ms = random.choice([400, 600, 900])
            with eng._lock:
                command = eng._issue_command_locked(
                    random.choice(link_ids), random.choice(["open", "block"]), delay_ms
                )
            time.sleep(random.uniform(0.0, 0.02))
            with eng._lock:
                pending_before_reset = command["status"] == "pending"
                eng.reset()  # RLock is re-entrant, so this is atomic with the check
            if pending_before_reset:
                zombies.append(command)

        # All detached pending commands had deadlines >=400ms; give every
        # old deadline ample time to elapse.
        time.sleep(1.2)
        for command in zombies:
            assert command["status"] == "pending", command
            assert command["result"] is None, command
            assert command["executed_at_clock_ms"] is None, command

        # Scheduler survived the reset storm and serves the new generation.
        assert eng._scheduler_thread is not None and eng._scheduler_thread.is_alive()
        eng.set_delays("l41", open_delay_ms=250)
        eng.unplug("l23")
        time.sleep(0.9)
        snapshot = eng.snapshot()
        l41_open = next(c for c in snapshot["commands"] if c["link_id"] == "l41" and c["action"] == "open")
        assert l41_open["status"] == "executed"
        assert l41_open["result"] == "forwarding"
    finally:
        eng.stop_scheduler()
