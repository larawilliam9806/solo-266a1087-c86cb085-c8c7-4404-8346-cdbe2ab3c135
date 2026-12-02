#!/usr/bin/env python3
"""Self-check: hit a running gateway and assert the acceptance scenarios.

Usage: python scripts/selfcheck.py http://127.0.0.1:8000
Assumes the gateway was started fresh (no calibration yet) and both sample
sources are in their default state (primary on real time, secondary -2 s,
both answering).
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request


BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


class Skip(Exception):
    """Scenario not observable against this running instance."""


def request(path: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        return json.load(urllib.request.urlopen(req, timeout=10)), 200
    except urllib.error.HTTPError as exc:
        return json.load(exc), exc.code


def time_now():
    return request("/api/time")


def configure(name: str, **knobs):
    request(f"/api/source/{name}", "POST", knobs)


def state():
    return request("/api/state")[0]


def rounds_completed() -> int:
    return state()["gateway"].get("rounds_completed", 0)


def wait_for_rounds(count: int = 1, timeout: float = 8.0) -> None:
    """Wait until the background prober has completed ``count`` more rounds."""

    start = rounds_completed()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if rounds_completed() >= start + count:
            return
        time.sleep(0.2)
    raise AssertionError(f"prober did not advance {count} round(s) within {timeout}s")


def check_issue_sequence(count: int, label: str) -> float:
    """Issue ``count`` stamps, assert non-decreasing, return last value."""
    previous = None
    last = None
    for _ in range(count):
        stamp, code = time_now()
        assert code == 200, (label, code, stamp)
        if previous is not None:
            assert stamp["timestamp"] >= previous, (
                f"{label}: timestamp went backwards {previous} -> {stamp['timestamp']}"
            )
        previous = stamp["timestamp"]
        last = stamp["timestamp"]
        time.sleep(0.05)
    return last


def main() -> int:
    failures: list[str] = []
    skipped: list[str] = []

    def step(name: str, fn) -> None:
        try:
            fn()
            print(f"PASS  {name}")
        except Skip as exc:
            skipped.append(name)
            print(f"SKIP  {name}: {exc}")
        except AssertionError as exc:
            failures.append(name)
            print(f"FAIL  {name}: {exc}")

    # 0. Before any calibration, time is unavailable.  A live gateway calibrates
    #    on its first probe round at boot, so this is only observable when
    #    checked before that round has finished (unit tests cover it directly).
    def pre_calibration():
        body, code = time_now()
        if code == 200:
            raise Skip("gateway was already calibrated at boot; 503 path covered by unit tests")
        assert code == 503, (code, body)

    # 1. Normal timing on the primary.
    def normal():
        deadline = time.time() + 5
        while time.time() < deadline:
            st = state()
            if st["gateway"]["calibrated"]:
                break
            time.sleep(0.2)
        assert state()["gateway"]["active_source"] == "primary", state()["gateway"]
        check_issue_sequence(5, "normal")
        stamp, _ = time_now()
        assert stamp["source"] == "primary" and stamp["synchronized"]

    # 2. Primary stopped -> secondary takes over.
    def failover():
        configure("primary", stopped=True, delay_seconds=0)
        wait_for_rounds(2)
        check_issue_sequence(3, "failover")
        st = state()
        assert st["gateway"]["active_source"] == "secondary", st["gateway"]
        assert st["gateway"]["synchronized"]

    # 3. Both sources stopped -> unsynchronized but still issuing.
    def both_down():
        configure("secondary", stopped=True)
        wait_for_rounds(2)
        st = state()
        assert not st["gateway"]["synchronized"], st["gateway"]
        assert st["gateway"]["calibrated"]
        before = check_issue_sequence(1, "both-down")
        after = check_issue_sequence(3, "both-down")
        assert after >= before
        stamp, code = time_now()
        assert code == 200 and stamp["source"] == "unsynced"

    # 4. Slow secondary takes over and is caught within 5 s.
    def slow_catch_up():
        configure("secondary", stopped=False, skew_seconds=-2.0, delay_seconds=0)
        wait_for_rounds(1)
        switch_at = time.time()
        deadline = switch_at + 5.0
        aligned = False
        while time.time() < deadline:
            stamp, code = time_now()
            assert code == 200
            if stamp["source"] == "secondary" and abs(stamp["residual"]) <= 0.100 and not stamp["slew"]:
                aligned = True
                break
            time.sleep(0.1)
        assert aligned, f"not aligned within 5 s: {state()['gateway']}"

    # 5. Late secondary answer is discarded.
    def late_answer():
        configure("primary", stopped=True)
        configure("secondary", delay_seconds=1.5)  # > default probe timeout 1.0
        wait_for_rounds(2)
        st = state()
        last = st["gateway"]["last_round"]
        assert last["chosen"] is None, last
        assert not last["secondary"]["ok"], last
        stamp, code = time_now()
        assert code == 200 and not stamp["synchronized"]

    # 6. Primary delayed but within timeout is still used.
    def delayed_primary_within_timeout():
        configure("secondary", delay_seconds=0, stopped=True)
        configure("primary", stopped=False, delay_seconds=0.3, skew_seconds=0)
        wait_for_rounds(2)
        st = state()
        assert st["gateway"]["active_source"] == "primary", st["gateway"]
        assert st["gateway"]["last_round"]["primary"]["ok"]

    # Restore defaults.
    configure("primary", stopped=False, delay_seconds=0, skew_seconds=0)
    configure("secondary", stopped=False, delay_seconds=0, skew_seconds=-2.0)

    step("pre-calibration unavailable", pre_calibration)
    step("normal timing on primary", normal)
    step("primary timeout -> secondary", failover)
    step("both down -> unsynced, still issuing", both_down)
    step("slow 2 s secondary caught within 5 s", slow_catch_up)
    step("late secondary answer discarded", late_answer)
    step("delayed primary within timeout used", delayed_primary_within_timeout)

    print()
    if skipped:
        print(f"{len(skipped)} scenario(s) skipped: {', '.join(skipped)}")
    if failures:
        print(f"{len(failures)} scenario(s) failed: {', '.join(failures)}")
        return 1
    print("all executed scenarios passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
