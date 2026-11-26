#!/usr/bin/env python3
"""Self-test for the event-driven scheduler: early wake x reset interleaving.

Runs entirely against the in-memory engine with the real monotonic clock and
real scheduler thread; no Flask / HTTP dependency.

Checks:
  1. Idle engine parks: background check counter does not grow.
  2. A command due at its deadline runs with no polling.
  3. Issuing an earlier-deadline command wakes the scheduler early, while the
     already-issued long command keeps its original deadline.
  4. Reset interleaved with pending/early wakes never lets a detached old
     command execute or write a result; counter resets to zero.
  5. Hammering reset/issue/plug from multiple threads leaves the scheduler
     alive and able to execute a post-reset command on time.

Exit code 0 only when every check passes.
"""

from __future__ import annotations

import random
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.network import NetworkEngine  # noqa: E402

FAILURES: list[str] = []


def check(condition: bool, label: str, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append(f"{label} {detail}")


def wait_until(predicate, timeout: float = 3.0, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def section(title: str) -> None:
    print("\n=== " + title + " ===")


def test_idle_park(engine: NetworkEngine) -> None:
    section("1. idle queue parks, counter stable")
    first = engine.snapshot()["scheduler_check_count"]
    time.sleep(0.6)
    second = engine.snapshot()["scheduler_check_count"]
    check(first == second == 0, "idle background check count stays 0", f"{first} -> {second}")


def test_deadline_execution(engine: NetworkEngine) -> None:
    section("2. due command executes in background without polling")
    engine.set_delays("l41", open_delay_ms=300)
    engine.unplug("l23")
    with engine._lock:
        command = next(c for c in engine.commands if c["link_id"] == "l41" and c["action"] == "open")
        deadline = command["execute_at_clock_ms"]
    time.sleep(0.75)
    ok_status = command["status"] == "executed" and command["result"] == "forwarding"
    precision = command["executed_at_clock_ms"] is not None and abs(command["executed_at_clock_ms"] - deadline) <= 250
    check(ok_status, "l41 open executed/forwarding by background", str(command))
    check(precision, "fired near original deadline", f"due={deadline} at={command['executed_at_clock_ms']}")


def test_early_wake(engine: NetworkEngine) -> None:
    section("3. earlier command wakes scheduler early")
    engine.reset()
    with engine._lock:
        long_cmd = engine._issue_command_locked("l12", "block", 2000)
        long_deadline = long_cmd["execute_at_clock_ms"]
    time.sleep(0.2)
    with engine._lock:
        short_cmd = engine._issue_command_locked("l34", "block", 250)
        short_deadline = short_cmd["execute_at_clock_ms"]
    time.sleep(0.65)
    short_ok = short_cmd["status"] == "executed" and abs(short_cmd["executed_at_clock_ms"] - short_deadline) <= 250
    check(short_ok, "earlier command executed at its own deadline",
          f"due={short_deadline} at={short_cmd['executed_at_clock_ms']} status={short_cmd['status']}")
    check(long_cmd["status"] == "pending" and long_cmd["execute_at_clock_ms"] == long_deadline,
          "long command stays pending with unchanged original deadline")


def test_reset_interleaving_single_thread(engine: NetworkEngine) -> None:
    section("4. reset x pending/early-wake interleaving")
    rng = random.Random(20261126)
    zombies: list[dict[str, Any]] = []
    link_ids = ["l12", "l23", "l34", "l41"]

    for i in range(40):
        # Sometimes first park the scheduler on a long deadline, then drop an
        # earlier command in, then reset at a random point.
        with engine._lock:
            if i % 2 == 0:
                engine._issue_command_locked(rng.choice(link_ids), "block", rng.choice([800, 1500, 2500]))
            cmd = engine._issue_command_locked(
                rng.choice(link_ids), rng.choice(["open", "block"]), rng.choice([250, 400, 700])
            )
        time.sleep(rng.uniform(0.0, 0.05))
        with engine._lock:
            pending_at_reset = cmd["status"] == "pending"
            engine.reset()
        if pending_at_reset:
            zombies.append(cmd)

    time.sleep(1.0)  # let every old deadline and several early wakes pass
    leaked = [c for c in zombies if c["status"] != "pending" or c["result"] is not None or c["executed_at_clock_ms"] is not None]
    check(not leaked, f"{len(zombies)} detached pending commands never executed/wrote results",
          f"leaked={[(c['id'], c['status'], c['result']) for c in leaked[:3]]}")
    time.sleep(0.3)
    check(engine.scheduler_check_count == 0, "counter reset to 0 and stays 0 while idle",
          f"count={engine.scheduler_check_count}")

    # New generation must execute on schedule.
    engine.set_delays("l41", open_delay_ms=250)
    engine.unplug("l23")
    with engine._lock:
        new_cmd = next(c for c in engine.commands if c["link_id"] == "l41" and c["action"] == "open")
        deadline = new_cmd["execute_at_clock_ms"]
    fired = wait_until(lambda: new_cmd["status"] == "executed", timeout=2.0)
    precision = fired and abs(new_cmd["executed_at_clock_ms"] - deadline) <= 300
    check(fired and new_cmd["result"] == "forwarding" and precision,
          "new command after interleaved resets executes on time",
          f"due={deadline} at={new_cmd['executed_at_clock_ms']} status={new_cmd['status']}")


def test_multithread_hammer() -> None:
    section("5. multi-thread issue/plug/reset hammer")
    engine = NetworkEngine()
    engine.start_scheduler()
    stop = threading.Event()
    errors: list[BaseException] = []
    rng = random.Random(4242)
    link_ids = ["l12", "l23", "l34", "l41"]

    def resetter() -> None:
        try:
            while not stop.is_set():
                time.sleep(rng.uniform(0.001, 0.02))
                engine.reset()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def actor(seed: int) -> None:
        local = random.Random(seed)
        try:
            while not stop.is_set():
                time.sleep(local.uniform(0.001, 0.015))
                choice = local.random()
                link = local.choice(link_ids)
                if choice < 0.4:
                    with engine._lock:
                        engine._issue_command_locked(link, local.choice(["open", "block"]), local.choice([0, 30, 120, 400]))
                elif choice < 0.7:
                    try:
                        engine.set_plugged(link, local.random() < 0.5)
                    except KeyError:
                        pass
                else:
                    engine.set_delays(link, open_delay_ms=local.choice([0, 100, 500]),
                                      block_delay_ms=local.choice([0, 100, 500]))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=resetter, name="reset-hammer", daemon=True)]
    threads += [threading.Thread(target=actor, args=(100 + i,), name=f"actor-{i}", daemon=True) for i in range(3)]

    thread_errors: list[str] = []
    original_hook = threading.excepthook

    def hook(args: threading.ExceptHookArgs) -> None:  # type: ignore[override]
        thread_errors.append(f"{args.thread.name}: {args.exc_value!r}")

    threading.excepthook = hook
    for t in threads:
        t.start()
    time.sleep(3.0)
    stop.set()
    for t in threads:
        t.join(timeout=2.0)
    threading.excepthook = original_hook
    errors.extend(thread_errors)

    alive = engine._scheduler_thread is not None and engine._scheduler_thread.is_alive()
    check(not errors, "no exceptions during hammer", repr(errors[:3]))
    check(alive, "scheduler thread survived hammer")

    engine.reset()
    time.sleep(0.05)
    engine.set_delays("l41", open_delay_ms=200)
    engine.unplug("l23")
    snap = None

    def converged() -> bool:
        nonlocal snap
        snap = engine.snapshot()
        l41 = next(l for l in snap["links"] if l["id"] == "l41")
        return l41["state"] == "forwarding"

    ok = wait_until(converged, timeout=2.0)
    check(ok, "post-hammer/new-generation failover executes", "")
    engine.stop_scheduler()


def main() -> int:
    engine = NetworkEngine()
    engine.start_scheduler()
    try:
        test_idle_park(engine)
        test_deadline_execution(engine)
        test_early_wake(engine)
        test_reset_interleaving_single_thread(engine)
    finally:
        engine.stop_scheduler()
    test_multithread_hammer()

    print("\n" + ("ALL SCHEDULER SELF-TESTS PASSED" if not FAILURES else f"{len(FAILURES)} CHECK(S) FAILED"))
    return 1 if FAILURES else 0


if __name__ == "__main__":
    raise SystemExit(main())
