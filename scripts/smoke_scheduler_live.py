#!/usr/bin/env python3
"""Live HTTP verification for the event-driven scheduler and check counter.

Unlike smoke_live.py this script deliberately sends NO requests while
commands are pending, so successful execution can only be attributed to the
server-side background scheduler (the equivalent of every browser page being
closed).

It also covers, over real HTTP:
  * idle counter stability;
  * early wake by a command with an earlier deadline, while the previously
    issued long command keeps its original time;
  * reset clearing the counter/queue and neutralising stale wakes;
  * post-reset commands and the full failover->switchback chain.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:5000").rstrip("/")
FAILURES: list[str] = []


def request(method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        BASE_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def wait_ready(timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(BASE_URL + "/healthz", timeout=2) as response:
                if response.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            time.sleep(0.2)
    raise RuntimeError(f"server did not become ready: {last_error!r}")


def check(condition: bool, label: str, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append(f"{label} {detail}")


def link_state(data: dict[str, Any], link_id: str) -> str:
    return next(link["state"] for link in data["links"] if link["id"] == link_id)


def find_command(data: dict[str, Any], command_id: str) -> dict[str, Any] | None:
    return next((c for c in data["commands"] if c["id"] == command_id), None)


def main() -> int:
    wait_ready()

    # ---- 1. reset + idle counter -----------------------------------------
    data = request("POST", "/api/reset")
    check(data["scheduler_check_count"] == 0, "reset reports check count 0", str(data.get("scheduler_check_count")))
    time.sleep(0.8)
    data = request("GET", "/api/state")
    idle_count = data["scheduler_check_count"]
    time.sleep(0.8)
    data = request("GET", "/api/state")
    check(data["scheduler_check_count"] == idle_count,
          "idle check counter does not grow over HTTP", f"{idle_count} -> {data['scheduler_check_count']}")

    # ---- 2. background deadline execution with total request silence ------
    request("PATCH", "/api/links/l41/delays", {"open_delay_seconds": 0.4})
    data = request("POST", "/api/links/l23/unplug")
    open_cmd = next(c for c in data["commands"] if c["link_id"] == "l41" and c["action"] == "open" and c["status"] == "pending")
    deadline = open_cmd["execute_at_clock_ms"]

    time.sleep(1.1)  # no HTTP calls in this window
    data = request("GET", "/api/state")
    executed = find_command(data, open_cmd["id"])
    check(executed is not None and executed["status"] == "executed" and executed["result"] == "forwarding",
          "silent window: background executed l41 open", json.dumps(executed, ensure_ascii=False))
    if executed and executed.get("executed_at_clock_ms") is not None:
        check(abs(executed["executed_at_clock_ms"] - deadline) <= 450,
              "background fired near original deadline",
              f"due={deadline} at={executed['executed_at_clock_ms']}")
    check(data["scheduler_check_count"] >= 1, "background check counter grew after deadline",
          str(data["scheduler_check_count"]))

    # ---- 3. early wake via natural API sequence ---------------------------
    request("POST", "/api/reset")
    request("PATCH", "/api/links/l23/delays", {"block_delay_seconds": 2.0})
    request("PATCH", "/api/links/l41/delays", {"open_delay_seconds": 0.4})
    data = request("POST", "/api/backup", {"link_id": "l23"})
    long_block = next(c for c in data["commands"] if c["link_id"] == "l23" and c["action"] == "block" and c["status"] == "pending")
    long_deadline = long_block["execute_at_clock_ms"]

    time.sleep(0.3)
    data = request("POST", "/api/links/l34/unplug")
    short_open = next(c for c in data["commands"] if c["link_id"] == "l41" and c["action"] == "open" and c["status"] == "pending")
    short_deadline = short_open["execute_at_clock_ms"]

    time.sleep(1.0)  # past short deadline, well before the 2s block deadline
    data = request("GET", "/api/state")
    short_after = find_command(data, short_open["id"])
    long_after = find_command(data, long_block["id"])
    check(short_after is not None and short_after["status"] == "executed"
          and abs((short_after.get("executed_at_clock_ms") or -10**9) - short_deadline) <= 450,
          "early command woke scheduler and ran at its deadline", json.dumps(short_after, ensure_ascii=False))
    check(long_after is not None and long_after["status"] == "pending"
          and long_after["execute_at_clock_ms"] == long_deadline,
          "previously issued long block stays pending with unchanged deadline",
          json.dumps(long_after, ensure_ascii=False))

    # ---- 4. reset neutralises the pending old wake ------------------------
    data = request("POST", "/api/reset")
    check(data["scheduler_check_count"] == 0, "second reset zeroes counter")
    check(find_command(data, long_block["id"]) is None, "reset removes old command from snapshot")
    time.sleep(1.8)  # past the old 2s deadline in real time
    data = request("GET", "/api/state")
    check(find_command(data, long_block["id"]) is None, "old command did not reappear/execute after its deadline")
    check(data["scheduler_check_count"] == 0, "counter stays zero after stale wake time",
          str(data["scheduler_check_count"]))

    request("PATCH", "/api/links/l41/delays", {"open_delay_seconds": 0.3})
    data = request("POST", "/api/links/l23/unplug")
    new_cmd = next(c for c in data["commands"] if c["link_id"] == "l41" and c["action"] == "open" and c["status"] == "pending")
    time.sleep(0.9)
    data = request("GET", "/api/state")
    new_after = find_command(data, new_cmd["id"])
    check(new_after is not None and new_after["status"] == "executed" and new_after["result"] == "forwarding",
          "post-reset command executes on schedule", json.dumps(new_after, ensure_ascii=False))

    # ---- 5. full switchback chain through HTTP with a silent wait ---------
    request("POST", "/api/reset")
    for link_id in ("l41", "l23"):
        request("PATCH", f"/api/links/{link_id}/delays",
                {"open_delay_seconds": 0.25, "block_delay_seconds": 0.25})
    request("POST", "/api/links/l23/unplug")
    time.sleep(0.05)
    request("POST", "/api/links/l23/plug")
    time.sleep(1.4)  # whole chain: l41 open -> l41 block -> l23 open
    data = request("GET", "/api/state")
    states = {lid: link_state(data, lid) for lid in ("l12", "l23", "l34", "l41")}
    check(states == {"l12": "forwarding", "l23": "forwarding", "l34": "forwarding", "l41": "blocked"},
          "silent switchback chain converged", json.dumps(states, ensure_ascii=False))
    check(data["topology"]["loop_free"] is True, "topology loop-free after chain")

    if FAILURES:
        print(f"\nSCHEDULER SMOKE FAIL: {len(FAILURES)} check(s) failed")
        return 1
    print("\nSCHEDULER SMOKE PASS")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (AssertionError, urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"SCHEDULER SMOKE ERROR: {exc!r}", file=sys.stderr)
        raise SystemExit(1)
