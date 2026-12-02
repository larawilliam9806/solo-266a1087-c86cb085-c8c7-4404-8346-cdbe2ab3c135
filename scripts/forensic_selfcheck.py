#!/usr/bin/env python3
"""End-to-end self-check for the forensic package against a running gateway.

Usage:

    python3 scripts/forensic_selfcheck.py http://127.0.0.1:8000 [--evict]
        [--evict-count N] [--concurrency-seconds 6]

It exercises the new requirement over HTTP only (standard library):

1. ``/api/state`` exposes continuous issuance/round number ranges;
2. a package for a number range contains both endpoints and, per issuance,
   the effective probe round and the last successful calibration round,
   each with full primary/secondary probe details;
3. a range missing even one record is rejected (409) with the current range;
4. after both sources are stopped, the timeout round and the last good
   calibration stay queryable in the package; with ``--evict`` the script
   forces enough extra rounds to roll those two rounds out of the probe list
   and then re-downloads the same range to prove retention;
5. while issuances and forced rounds keep rolling both tables, repeated
   downloads stay consistent and the gateway keeps serving timestamps.

For a fast eviction run, start the server with small rolling capacities,
e.g.::

    HISTORY_LIMIT=8 ISSUED_LOG_LIMIT=16 PROBE_TIMEOUT=0.2 \\
        python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8011
    python3 scripts/forensic_selfcheck.py http://127.0.0.1:8011 --evict

Against the default Compose instance (capacity 500, probe timeout 1 s) the
eviction phase would take several minutes of forced timeout rounds; the
deterministic eviction/reclamation coverage lives in
``tests/test_forensics.py``.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("--") else "http://127.0.0.1:8000"
ARGS = sys.argv[2:]
DO_EVICT = "--evict" in ARGS
EVICT_COUNT = None
CONCURRENCY_SECONDS = 6.0
if "--evict-count" in ARGS:
    EVICT_COUNT = int(ARGS[ARGS.index("--evict-count") + 1])
if "--concurrency-seconds" in ARGS:
    CONCURRENCY_SECONDS = float(ARGS[ARGS.index("--concurrency-seconds") + 1])


class Failure(Exception):
    pass


class Skip(Exception):
    """Scenario not run in this invocation (e.g. eviction without --evict)."""


FAILURES: list[str] = []
SKIPPED: list[str] = []
PASSES = 0


def check(name: str, fn) -> None:
    global PASSES
    try:
        fn()
        PASSES += 1
        print(f"PASS  {name}")
    except Skip as exc:
        SKIPPED.append(name)
        print(f"SKIP  {name}: {exc}")
    except Exception as exc:  # noqa: BLE001 - report every scenario
        FAILURES.append(name)
        print(f"FAIL  {name}: {type(exc).__name__}: {exc}")


def call(path: str, method: str = "GET", body: dict | None = None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def json_call(path: str, method: str = "GET", body: dict | None = None):
    status, _headers, raw = call(path, method, body)
    try:
        return status, json.loads(raw.decode())
    except json.JSONDecodeError:
        raise Failure(f"{method} {path} returned non-JSON (status {status}): {raw[:200]!r}")


def header(headers: dict, name: str) -> str:
    """Case-insensitive response-header lookup (urllib dict keys are lowercased)."""

    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return ""


def state() -> dict:
    status, data = json_call("/api/state")
    assert status == 200, (status, data)
    return data


def configure(name: str, **knobs) -> None:
    status, _ = json_call(f"/api/source/{name}", "POST", knobs)
    assert status == 200, (name, knobs, status)


def issue() -> dict:
    status, data = json_call("/api/time")
    assert status == 200, (status, data)
    return data


def force_round() -> dict:
    status, data = json_call("/api/probe", "POST")
    assert status == 200, (status, data)
    return data


def fetch_package(from_seq: int, to_seq: int):
    status, headers, raw = call(
        f"/api/forensics?from_seq={from_seq}&to_seq={to_seq}", timeout=60
    )
    try:
        return status, headers, json.loads(raw.decode())
    except json.JSONDecodeError:
        return status, headers, None


def assert_round_details(round_doc: dict, *, expect_timeout: bool | None = None) -> None:
    for key in ("seq", "chosen", "reason", "calibration", "primary", "secondary"):
        assert key in round_doc, f"round missing {key}: {round_doc}"
    for name in ("primary", "secondary"):
        probe = round_doc[name]
        for key in ("ok", "offset", "rtt", "arrived_mono", "server_epoch_at_arrival"):
            assert key in probe, f"{name} probe missing {key}: {probe}"
    if expect_timeout is True:
        assert round_doc["chosen"] is None, round_doc
        assert round_doc["primary"]["ok"] is False and round_doc["secondary"]["ok"] is False
    elif expect_timeout is False:
        assert round_doc["chosen"] in ("primary", "secondary"), round_doc
        assert round_doc[round_doc["chosen"]]["ok"] is True


def validate_package(pkg: dict, expected_from: int, expected_to: int) -> None:
    assert pkg["format"] == "time-gateway-forensic-package", pkg.get("format")
    rng = pkg["range"]
    assert rng["from_seq"] == expected_from and rng["to_seq"] == expected_to
    assert rng["inclusive"] is True and rng["count"] == expected_to - expected_from + 1
    items = pkg["issuances"]
    assert [i["seq"] for i in items] == list(range(expected_from, expected_to + 1))
    for item in items:
        assert "stamp" in item and item["stamp"]["seq"] == item["seq"]
        assert isinstance(item.get("accepted_at"), (int, float))
        assert_round_details(item["effective_round"])
        assert_round_details(item["last_calibration_round"])


def wait_calibrated(timeout: float = 10.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        st = state()
        last = st
        if st["gateway"].get("calibrated"):
            return st
        time.sleep(0.2)
    raise Failure(f"gateway did not calibrate within {timeout}s: {last}")


def main() -> int:
    print(f"forensic self-check against {BASE} (evict={DO_EVICT}, evict_count={EVICT_COUNT})")
    st = wait_calibrated()

    # 1. Range metadata is exposed.
    def ranges_exposed():
        st = state()
        assert "issued_range" in st, "state lacks issued_range (old server?)"
        assert "rounds_range" in st, "state lacks rounds_range"
        ir = st["issued_range"]
        assert set(ir) == {"first_seq", "last_seq", "retained", "capacity"}
        print(f"  issued range now: {ir['first_seq']}..{ir['last_seq']} "
              f"(capacity {ir['capacity']}); rounds capacity {st['rounds_range']['capacity']}")

    check("state exposes continuous number ranges", ranges_exposed)

    # 2. Healthy issuances -> package with effective round == last calibration.
    healthy_seqs: list[int] = []

    def healthy_package():
        nonlocal healthy_seqs
        st = state()
        base_last = st["issued_range"]["last_seq"] or 0
        healthy_seqs = [issue()["seq"] for _ in range(3)]
        assert healthy_seqs == [base_last + 1, base_last + 2, base_last + 3], healthy_seqs
        status, headers, pkg = fetch_package(healthy_seqs[0], healthy_seqs[-1])
        assert status == 200, (status, pkg)
        disposition = header(headers, "Content-Disposition")
        assert "attachment" in disposition, headers
        assert f"time-gateway-forensics-{healthy_seqs[0]}-{healthy_seqs[-1]}.json" in disposition, disposition
        validate_package(pkg, healthy_seqs[0], healthy_seqs[-1])
        for item in pkg["issuances"]:
            assert_round_details(item["effective_round"], expect_timeout=False)
            assert_round_details(item["last_calibration_round"], expect_timeout=False)

    check("healthy range downloads package with round details", healthy_package)

    # 3. Gap rejection reports the current available range.
    def gap_rejected():
        st = state()
        ir = st["issued_range"]
        bad_to = (ir["last_seq"] or 1) + 50
        status, _headers, body = fetch_package(ir["first_seq"], bad_to)
        assert status == 409, (status, body)
        assert body["error"] == "range_not_fully_available", body
        ar = body["available_range"]
        assert ar["first_seq"] == ir["first_seq"] and ar["last_seq"] == ir["last_seq"], body
        print(f"  gap request {ir['first_seq']}..{bad_to} rejected; "
              f"available {ar['first_seq']}..{ar['last_seq']}")
        # Missing parameters -> 400.
        code, _h, raw = call("/api/forensics")
        assert code == 400, (code, raw)

    check("incomplete range rejected with available range", gap_rejected)

    # 4. Dual-source timeout: timeout round + last calibration in the package.
    timeout_seqs: list[int] = []
    eff_seq_at_timeout = None
    cal_seq_at_timeout = None

    def dual_timeout_package():
        nonlocal timeout_seqs, eff_seq_at_timeout, cal_seq_at_timeout
        configure("primary", stopped=True, delay_seconds=0.0)
        configure("secondary", stopped=True, delay_seconds=0.0)
        r1 = force_round()
        r2 = force_round()
        assert r1["chosen"] is None and r2["chosen"] is None, (r1, r2)
        timeout_seqs = [issue()["seq"], issue()["seq"]]
        status, _h, pkg = fetch_package(timeout_seqs[0], timeout_seqs[-1])
        assert status == 200, (status, pkg)
        validate_package(pkg, timeout_seqs[0], timeout_seqs[-1])
        for item in pkg["issuances"]:
            assert_round_details(item["effective_round"], expect_timeout=True)
            assert_round_details(item["last_calibration_round"], expect_timeout=False)
        # The two issuances are consecutive; their links may share the same
        # latest timeout round or straddle the two forced rounds.
        first_item = pkg["issuances"][0]
        eff_seq_at_timeout = first_item["effective_round"]["seq"]
        cal_seq_at_timeout = first_item["last_calibration_round"]["seq"]
        assert cal_seq_at_timeout < eff_seq_at_timeout, (
            cal_seq_at_timeout, eff_seq_at_timeout)
        print(f"  timeout issuances {timeout_seqs}; effective timeout round "
              f"#{eff_seq_at_timeout}; last calibration round #{cal_seq_at_timeout}")

    check("dual-source timeout package keeps timeout + last calibration", dual_timeout_package)

    # 5. Eviction: roll the probe list past the two rounds, then re-download.
    def eviction_survives():
        if not DO_EVICT:
            raise Skip("pass --evict to roll the probe list past the timeout/calibration rounds")
        st = state()
        cap = st["rounds_range"]["capacity"]
        count = EVICT_COUNT if EVICT_COUNT is not None else cap + 3
        print(f"  forcing {count} extra timeout rounds to evict rounds "
              f"#{cal_seq_at_timeout} and #{eff_seq_at_timeout} (capacity {cap})")
        t0 = time.time()
        for i in range(count):
            force_round()
            if i % 25 == 0:
                print(f"    ...{i}/{count} rounds ({time.time() - t0:.0f}s)")
        st = state()
        visible_seqs = {r["seq"] for r in st["rounds"]}
        print(f"  probe list now shows rounds {min(visible_seqs)}..{max(visible_seqs)}")
        # With /api/state limiting to 60 rows, only assert eviction when the
        # retained window is fully represented (small capacity instances).
        if cap <= 60:
            assert cal_seq_at_timeout not in visible_seqs, (
                cal_seq_at_timeout, sorted(visible_seqs))
            assert eff_seq_at_timeout not in visible_seqs, (
                eff_seq_at_timeout, sorted(visible_seqs))
        status, _h, pkg = fetch_package(timeout_seqs[0], timeout_seqs[-1])
        assert status == 200, (status, pkg)
        validate_package(pkg, timeout_seqs[0], timeout_seqs[-1])
        for item in pkg["issuances"]:
            assert_round_details(item["effective_round"], expect_timeout=True)
            assert_round_details(item["last_calibration_round"], expect_timeout=False)
        # The links are immutable: the exact referenced rounds must survive.
        seqs_eff = {i["effective_round"]["seq"] for i in pkg["issuances"]}
        seqs_cal = {i["last_calibration_round"]["seq"] for i in pkg["issuances"]}
        assert eff_seq_at_timeout in seqs_eff, (eff_seq_at_timeout, seqs_eff)
        assert cal_seq_at_timeout in seqs_cal, (cal_seq_at_timeout, seqs_cal)
        print(f"  after eviction package still resolves timeout rounds {sorted(seqs_eff)} "
              f"and calibration rounds {sorted(seqs_cal)} with full details")

    check("timeout/calibration rounds survive probe-list eviction", eviction_survives)

    # 6. Concurrent rolling during repeated downloads.
    def concurrent_rolling_downloads():
        stop = threading.Event()
        issue_ok = {"n": 0, "errors": []}
        probe_ok = {"n": 0, "errors": []}
        download_stats = {"ok": 0, "rejected": 0, "bad": 0}

        def issue_worker():
            while not stop.is_set():
                try:
                    stamp = issue()
                    if stamp.get("seq"):
                        issue_ok["n"] += 1
                except Exception as exc:  # noqa: BLE001
                    issue_ok["errors"].append(repr(exc))
                time.sleep(0.02)

        def probe_worker():
            while not stop.is_set():
                try:
                    force_round()
                    probe_ok["n"] += 1
                except Exception as exc:  # noqa: BLE001
                    probe_ok["errors"].append(repr(exc))
                time.sleep(0.05)

        ti = threading.Thread(target=issue_worker, daemon=True)
        tp = threading.Thread(target=probe_worker, daemon=True)
        ti.start(); tp.start()
        deadline = time.time() + CONCURRENCY_SECONDS
        try:
            while time.time() < deadline:
                st = state()
                ir = st["issued_range"]
                if ir["first_seq"] is None:
                    time.sleep(0.05)
                    continue
                # Try the horizon we just read; if the tables rolled in the
                # meantime, honour the server-reported horizon and retry once.
                status, _h, pkg = fetch_package(ir["first_seq"], ir["last_seq"])
                if status == 409 and isinstance(pkg, dict):
                    ar = pkg.get("available_range") or {}
                    if ar.get("first_seq") is not None:
                        status, _h, pkg = fetch_package(ar["first_seq"], ar["last_seq"])
                if status == 200:
                    validate_package(pkg, pkg["range"]["from_seq"], pkg["range"]["to_seq"])
                    download_stats["ok"] += 1
                elif status == 409:
                    # The horizon moved while the writers kept rolling.
                    download_stats["rejected"] += 1
                else:
                    download_stats["bad"] += 1
                    raise Failure(f"download during rolling returned {status}: {pkg}")
                time.sleep(0.1)
        finally:
            stop.set()
            ti.join(timeout=3); tp.join(timeout=3)

        assert not issue_ok["errors"], issue_ok["errors"][:3]
        assert not probe_ok["errors"], probe_ok["errors"][:3]
        assert issue_ok["n"] > 0, "gateway did not issue during download window"
        assert download_stats["ok"] > 0, download_stats
        assert download_stats["bad"] == 0, download_stats
        print(f"  concurrent window: {issue_ok['n']} issues, {probe_ok['n']} probes, "
              f"downloads ok={download_stats['ok']} moved-range-409={download_stats['rejected']}")

    check("gateway keeps timing and packages stay consistent while rolling",
          concurrent_rolling_downloads)

    # Restore the default demo source state.
    try:
        configure("primary", stopped=False, delay_seconds=0.0, skew_seconds=0.0)
        configure("secondary", stopped=False, delay_seconds=0.0, skew_seconds=-2.0)
        print("restored default source configuration")
    except Exception as exc:  # noqa: BLE001
        print(f"WARN  could not restore sources: {exc}")

    print()
    if SKIPPED:
        print(f"{len(SKIPPED)} check(s) skipped: {', '.join(SKIPPED)}")
    if FAILURES:
        print(f"{len(FAILURES)} check(s) failed: {', '.join(FAILURES)}")
        return 1
    print(f"all {PASSES} forensic self-check(s) passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
