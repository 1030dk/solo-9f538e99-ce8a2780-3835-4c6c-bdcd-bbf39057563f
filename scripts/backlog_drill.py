#!/usr/bin/env python3
"""180k same-sector backlog drill under a 128 MiB process address-space cap.

This is the scale/memory companion to scripts/selftest.py (which covers the
small functional flow). It reproduces the field incident in a self-contained
way:

  * seeds a SQLite volume with N=180000 accepted pending writes all targeting
    the SAME logical sector (lba 3, block 0) -- the "original SQLite volume"
    accumulated by the operator -- plus a planted persisted block image so
    read-modify-write preservation of untouched sectors is verifiable;
  * spawns the real FastAPI/uvicorn app with RLIMIT_AS = 128 MiB on the
    server process (the address-space limit from the drill brief);
  * Act A -- normal advance: the reply must list ALL N write numbers in
    acceptance order, the last accepted payload wins on sector 3, untouched
    sectors keep their bytes, and every receipt (including overwritten
    #1..#N-1) is completed in round 1;
  * Act B -- simulated write failure: one failed attempt is journaled, the
    block image and the whole pending queue are unchanged;
  * Act C -- restart: the server is stopped and started again against the SAME
    volume file; the failed round is still queryable, then a normal advance
    flushes the full backlog as round 2.

Only the orchestrator/client/seed use the Python standard library; the
spawned server uses the project requirements (fastapi/uvicorn).

Usage:
    python3 scripts/backlog_drill.py [--n 180000] [--as-mb 128]
                                     [--port 8131] [--workdir /tmp/backlog-drill]
                                     [--python /path/to/python]
"""
from __future__ import annotations

import argparse
import json
import os
import resource
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Mirrors app/main.py SCHEMA (the drill volume is opened by the same app).
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS blocks (
    block_no INTEGER PRIMARY KEY,
    data     BLOB NOT NULL CHECK (length(data) = 4096)
);
CREATE TABLE IF NOT EXISTS writes (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    lba            INTEGER NOT NULL,
    block_no       INTEGER NOT NULL,
    offset_bytes   INTEGER NOT NULL,
    data           BLOB NOT NULL CHECK (length(data) = 512),
    status         TEXT NOT NULL DEFAULT 'pending',
    accepted_round INTEGER NOT NULL,
    applied_round  INTEGER
);
CREATE TABLE IF NOT EXISTS rounds (
    round_no                INTEGER PRIMARY KEY,
    physical_write_attempts INTEGER NOT NULL DEFAULT 0,
    block_no                INTEGER,
    fail_injected           INTEGER NOT NULL DEFAULT 0,
    success                 INTEGER,
    applied_write_ids       TEXT NOT NULL DEFAULT '[]'
);
"""

Z = "00" * 512
checks = 0
failures: list[str] = []


def check(name: str, cond: bool, detail: object = "") -> None:
    global checks
    checks += 1
    ok = bool(cond)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  got: {detail}"))
    if not ok:
        failures.append(name)


# ---------------------------------------------------------------------------
# HTTP (bypass ambient proxies for loopback)
# ---------------------------------------------------------------------------
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(method: str, url: str, body: dict | None = None, timeout: float = 600):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw.decode())
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw.decode())
        except (json.JSONDecodeError, UnicodeDecodeError):
            return e.code, raw[:300].decode(errors="replace")


def sector_hex(base: str, lba: int) -> str:
    status, body = http("GET", f"{base}/sectors/{lba}", timeout=30)
    assert status == 200, f"GET /sectors/{lba} -> {status} {body}"
    return body["data_hex"]


# ---------------------------------------------------------------------------
# Volume seeding / inspection
# ---------------------------------------------------------------------------
def seed_volume(path: str, n: int, last_byte: int = 0x7E) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        p = path + suffix if suffix else path
        if os.path.exists(p):
            os.remove(p)

    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.execute("INSERT INTO meta(key, value) VALUES ('current_round', '0')")

    # Persisted block 0 before the backlog: sectors 0/1/2 carry markers,
    # sector 3 holds the old 0xaa image, sectors 4..7 are zero.
    image = bytearray(4096)
    for slot, marker in ((0, 0x01), (1, 0x02), (2, 0x03), (3, 0xAA)):
        image[slot * 512:(slot + 1) * 512] = bytes([marker]) * 512
    conn.execute("INSERT INTO blocks(block_no, data) VALUES (0, ?)", (bytes(image),))

    def rows():
        for i in range(1, n + 1):
            fill = last_byte if i == n else 0x10 + (i % 100)
            yield (3, 0, 3 * 512, bytes([fill & 0xFF]) * 512, "pending", 0, None)

    conn.executemany(
        "INSERT INTO writes(lba, block_no, offset_bytes, data, status, accepted_round,"
        " applied_round) VALUES (?,?,?,?,?,?,?)",
        rows(),
    )
    conn.commit()
    conn.close()


def db_snapshot(path: str) -> dict:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        rounds = [
            {
                "round_no": r[0],
                "attempts": r[1],
                "block_no": r[2],
                "fail": bool(r[3]),
                "success": None if r[4] is None else bool(r[4]),
                "ids": json.loads(r[5]),
            }
            for r in conn.execute(
                "SELECT round_no, physical_write_attempts, block_no, fail_injected,"
                " success, applied_write_ids FROM rounds ORDER BY round_no"
            )
        ]
        pending = conn.execute(
            "SELECT COUNT(*) FROM writes WHERE status='pending'"
        ).fetchone()[0]
        applied_rounds = [
            r[0] for r in conn.execute(
                "SELECT DISTINCT applied_round FROM writes WHERE status='applied' ORDER BY applied_round"
            )
        ]
        b0 = conn.execute("SELECT data FROM blocks WHERE block_no=0").fetchone()
        block0 = bytes(b0[0]) if b0 else b""
        return {
            "current_round": int(meta.get("current_round", "0")),
            "rounds": rounds,
            "pending": pending,
            "applied_rounds": applied_rounds,
            "sector3": block0[3 * 512:4 * 512].hex() if block0 else "",
            "sector0": block0[0:512].hex() if block0 else "",
            "sector1": block0[512:1024].hex() if block0 else "",
            "sector2": block0[1024:1536].hex() if block0 else "",
            "sector4": block0[2048:2560].hex() if block0 else "",
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Server lifecycle (RLIMIT_AS enforced on the child)
# ---------------------------------------------------------------------------
def mem_status(pid: int) -> dict[str, str]:
    out: dict[str, str] = {}
    try:
        with open(f"/proc/{pid}/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith(("VmSize:", "VmRSS:", "VmHWM:", "VmPeak:")):
                    k, v = line.split(":", 1)
                    out[k] = v.strip()
    except FileNotFoundError:
        pass
    return out


def start_server(python_exe: str, db_path: str, port: int, as_mb: int, log_path: str):
    log_fh = open(log_path, "wb")
    env = os.environ.copy()
    env["DB_PATH"] = db_path
    env["DISK_BLOCKS"] = "64"
    env["PYTHONPATH"] = REPO_ROOT + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

    def _cap_as():
        if as_mb and as_mb > 0:
            limit = as_mb * 1024 * 1024
            resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

    proc = subprocess.Popen(
        [
            python_exe, "-m", "uvicorn", "app.main:app",
            "--host", "127.0.0.1", "--port", str(port),
        ],
        cwd=REPO_ROOT,
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        preexec_fn=_cap_as,
    )
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 90
    while time.time() < deadline:
        if proc.poll() is not None:
            log_fh.close()
            with open(log_path, errors="replace") as fh:
                tail = "".join(fh.readlines()[-40:])
            raise RuntimeError(f"server exited early (code {proc.returncode}); log tail:\n{tail}")
        try:
            with _OPENER.open(base + "/healthz", timeout=3) as resp:
                if resp.status == 200:
                    return proc, log_fh, base
        except (urllib.error.URLError, OSError):
            time.sleep(0.5)
    log_fh.close()
    with open(log_path, errors="replace") as fh:
        tail = "".join(fh.readlines()[-40:])
    raise RuntimeError(f"server did not become healthy within 90s; log tail:\n{tail}")


def stop_server(proc: subprocess.Popen, log_fh) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    log_fh.close()


def report_mem(label: str, pid: int) -> None:
    m = mem_status(pid)
    print(f"  mem[{label}] " + " | ".join(f"{k}={v}" for k, v in m.items()))


# ---------------------------------------------------------------------------
# Acts
# ---------------------------------------------------------------------------
def act_normal(port: int, python_exe: str, db_path: str, as_mb: int, workdir: str, n: int) -> None:
    print("\n=== Act A: normal advance on the 180k same-sector backlog ===")
    log = os.path.join(workdir, "act-a-server.log")
    proc, log_fh, base = start_server(python_exe, db_path, port, as_mb, log)
    try:
        t0 = time.time()
        status, r = http("POST", f"{base}/rounds/advance", {})
        dt = time.time() - t0
        check("A1 advance returns 201", status == 201, (status, str(r)[:300]))
        check("A2 round 1: one attempt, block 0, success",
              isinstance(r, dict) and r.get("round_no") == 1
              and r.get("physical_write_attempts") == 1 and r.get("block_no") == 0
              and r.get("success") is True and r.get("fail_injected") is False, r)
        ids = r.get("applied_write_ids") if isinstance(r, dict) else None
        check(f"A3 reply lists all {n} ids", isinstance(ids, list) and len(ids) == n,
              f"len={len(ids) if isinstance(ids, list) else ids}")
        check("A4 ids are exactly 1..N in acceptance order", ids == list(range(1, n + 1)),
              f"head={ids[:3] if isinstance(ids, list) else ids} tail={ids[-3:] if isinstance(ids, list) else None}")
        check("A5 pending_writes_after == 0", isinstance(r, dict) and r.get("pending_writes_after") == 0, r)
        print(f"  advance took {dt:.2f}s, reply {len(json.dumps(r).encode())} bytes")
        report_mem("after-big-advance", proc.pid)

        check("A6 sector 3 = last accepted payload 0x7e (last writer wins)",
              sector_hex(base, 3) == "7e" * 512, sector_hex(base, 3)[:40])
        check("A7 untouched sector 0 keeps marker 0x01", sector_hex(base, 0) == "01" * 512)
        check("A8 untouched sector 1 keeps marker 0x02", sector_hex(base, 1) == "02" * 512)
        check("A9 untouched sector 2 keeps marker 0x03", sector_hex(base, 2) == "03" * 512)
        check("A10 never-written sector 4 stays zero", sector_hex(base, 4) == Z)

        s, wlast = http("GET", f"{base}/writes/{n}")
        check("A11 write #N applied in round 1",
              s == 200 and wlast.get("status") == "applied" and wlast.get("applied_round") == 1, wlast)
        s, wfirst = http("GET", f"{base}/writes/1")
        check("A12 overwritten write #1 also completed in round 1",
              s == 200 and wfirst.get("status") == "applied" and wfirst.get("applied_round") == 1, wfirst)

        s, rr = http("GET", f"{base}/rounds/1")
        check("A13 GET /rounds/1 lists all ids in order",
              s == 200 and rr.get("applied_write_ids") == list(range(1, n + 1)),
              f"status={s}")
        s, rounds = http("GET", f"{base}/rounds")
        check("A14 GET /rounds shows one successful attempt [1]/[True]",
              s == 200 and [x["physical_write_attempts"] for x in rounds] == [1]
              and [x["success"] for x in rounds] == [True], rounds)

        s, st = http("GET", f"{base}/state")
        check("A15 /state reports round 1 and zero pending",
              s == 200 and st.get("current_round") == 1 and st.get("pending_writes") == 0, st)
    finally:
        stop_server(proc, log_fh)

    snap = db_snapshot(db_path)
    check("A16 volume: current_round=1 persisted", snap["current_round"] == 1, snap["current_round"])
    check("A17 volume: all writes applied in round 1", snap["pending"] == 0 and snap["applied_rounds"] == [1],
          (snap["pending"], snap["applied_rounds"]))
    check("A18 volume: block0 sector3 = 0x7e, markers preserved",
          snap["sector3"] == "7e" * 512 and snap["sector0"] == "01" * 512
          and snap["sector1"] == "02" * 512 and snap["sector2"] == "03" * 512
          and snap["sector4"] == Z, {k: snap[k][:8] for k in ("sector3", "sector0", "sector4")})
    check("A19 volume: round journal holds full ordered id array",
          len(snap["rounds"]) == 1 and snap["rounds"][0]["ids"] == list(range(1, n + 1))
          and snap["rounds"][0]["success"] is True and snap["rounds"][0]["attempts"] == 1,
          {k: (v if k != "ids" else f"<{len(v)} ids>") for k, v in snap["rounds"][0].items()} if snap["rounds"] else "no rounds")


def act_failure(port: int, python_exe: str, db_path: str, as_mb: int, workdir: str, n: int) -> None:
    print("\n=== Act B: injected write failure under the same 128 MiB cap ===")
    log = os.path.join(workdir, "act-b-server.log")
    proc, log_fh, base = start_server(python_exe, db_path, port, as_mb, log)
    try:
        t0 = time.time()
        status, r = http("POST", f"{base}/rounds/advance", {"fail": True})
        dt = time.time() - t0
        check("B1 failure advance returns 201 (not 500)", status == 201, (status, str(r)[:300]))
        check("B2 exactly one failed attempt recorded",
              isinstance(r, dict) and r.get("round_no") == 1
              and r.get("physical_write_attempts") == 1 and r.get("block_no") == 0
              and r.get("fail_injected") is True and r.get("success") is False
              and r.get("applied_write_ids") == [] and r.get("pending_writes_after") == n, r)
        print(f"  failed advance took {dt:.2f}s")
        report_mem("after-failed-advance", proc.pid)

        check("B3 disk image unchanged: sector 3 still old 0xaa", sector_hex(base, 3) == "aa" * 512)
        check("B4 markers untouched", sector_hex(base, 0) == "01" * 512 and sector_hex(base, 2) == "03" * 512)
        s, st = http("GET", f"{base}/state")
        check("B5 queue still holds all N pending on block 0",
              s == 200 and st.get("pending_writes") == n and st.get("pending_by_block") == {"0": n}, st)
        s, wn = http("GET", f"{base}/writes/{n}")
        check("B6 write #N still pending with no applied_round",
              s == 200 and wn.get("status") == "pending" and wn.get("applied_round") is None, wn)
        s, r1 = http("GET", f"{base}/rounds/1")
        check("B7 failed round queryable while server is running",
              s == 200 and r1.get("success") is False and r1.get("fail_injected") is True
              and r1.get("physical_write_attempts") == 1, r1)
    finally:
        stop_server(proc, log_fh)

    snap = db_snapshot(db_path)
    check("B8 volume: failed round 1 committed to journal",
          len(snap["rounds"]) == 1 and snap["rounds"][0]["round_no"] == 1
          and snap["rounds"][0]["success"] is False and snap["rounds"][0]["fail"] is True
          and snap["rounds"][0]["attempts"] == 1 and snap["rounds"][0]["ids"] == [], snap["rounds"])
    check("B9 volume: meta at round 1, all N still pending",
          snap["current_round"] == 1 and snap["pending"] == n and snap["applied_rounds"] == [],
          (snap["current_round"], snap["pending"], snap["applied_rounds"]))
    check("B10 volume: block 0 image unchanged (sector3=0xaa)",
          snap["sector3"] == "aa" * 512 and snap["sector0"] == "01" * 512, snap["sector3"][:16])


def act_restart_resume(port: int, python_exe: str, db_path: str, as_mb: int, workdir: str, n: int) -> None:
    print("\n=== Act C: restart on the SAME volume, query failed round, resume ===")
    log = os.path.join(workdir, "act-c-server.log")
    proc, log_fh, base = start_server(python_exe, db_path, port, as_mb, log)
    try:
        s, r1 = http("GET", f"{base}/rounds/1")
        check("C1 after restart: failed round 1 still queryable on original volume",
              s == 200 and r1.get("round_no") == 1 and r1.get("success") is False
              and r1.get("fail_injected") is True and r1.get("physical_write_attempts") == 1
              and r1.get("block_no") == 0 and r1.get("applied_write_ids") == [], (s, r1))
        s, st = http("GET", f"{base}/state")
        check("C2 after restart: current_round=1 and N pending retained",
              s == 200 and st.get("current_round") == 1 and st.get("pending_writes") == n, st)
        check("C3 after restart: old disk image still 0xaa (nothing partially written)",
              sector_hex(base, 3) == "aa" * 512)

        t0 = time.time()
        status, r2 = http("POST", f"{base}/rounds/advance", {})
        dt = time.time() - t0
        check("C4 resume advance returns 201", status == 201, (status, str(r2)[:300]))
        check("C5 round 2 succeeds with one attempt and all N ids",
              isinstance(r2, dict) and r2.get("round_no") == 2
              and r2.get("physical_write_attempts") == 1 and r2.get("success") is True
              and r2.get("applied_write_ids") == list(range(1, n + 1))
              and r2.get("pending_writes_after") == 0,
              {k: (f"<{len(v)} ids>" if k == "applied_write_ids" else v) for k, v in r2.items()} if isinstance(r2, dict) else r2)
        print(f"  resume advance took {dt:.2f}s")
        report_mem("after-resume-advance", proc.pid)

        check("C6 sector 3 now = last payload 0x7e after resume", sector_hex(base, 3) == "7e" * 512)
        check("C7 untouched markers preserved across failure+restart+resume",
              sector_hex(base, 0) == "01" * 512 and sector_hex(base, 1) == "02" * 512
              and sector_hex(base, 2) == "03" * 512 and sector_hex(base, 4) == Z)
        s, wn = http("GET", f"{base}/writes/{n}")
        s2, w1 = http("GET", f"{base}/writes/1")
        check("C8 receipts: #N and overwritten #1 both applied in round 2",
              wn.get("applied_round") == 2 and wn.get("status") == "applied"
              and w1.get("applied_round") == 2 and w1.get("status") == "applied", (wn, w1))

        s, rounds = http("GET", f"{base}/rounds")
        ok_journal = (
            s == 200 and len(rounds) == 2
            and [x["round_no"] for x in rounds] == [1, 2]
            and [x["physical_write_attempts"] for x in rounds] == [1, 1]
            and [x["success"] for x in rounds] == [False, True]
            and rounds[0]["fail_injected"] is True and rounds[0]["applied_write_ids"] == []
            and rounds[1]["applied_write_ids"] == list(range(1, n + 1))
        )
        check("C9 /rounds journal = [failed round1, successful round2] with full ordered ids",
              ok_journal,
              [{k: (f"<{len(v)} ids>" if k == "applied_write_ids" else v) for k, v in x.items()} for x in rounds] if isinstance(rounds, list) else rounds)
    finally:
        stop_server(proc, log_fh)

    snap = db_snapshot(db_path)
    check("C10 volume after restart+resume: round 2 committed, round 1 failure retained",
          snap["current_round"] == 2 and len(snap["rounds"]) == 2
          and snap["rounds"][0]["success"] is False and snap["rounds"][0]["fail"] is True
          and snap["rounds"][1]["success"] is True and snap["rounds"][1]["ids"] == list(range(1, n + 1)),
          {**snap, "rounds": [{k: (f"<{len(v)}>" if k == "ids" else v) for k, v in r.items()} for r in snap["rounds"]]})
    check("C11 volume: queue empty, all receipts in round 2, disk final 0x7e + markers",
          snap["pending"] == 0 and snap["applied_rounds"] == [2]
          and snap["sector3"] == "7e" * 512 and snap["sector0"] == "01" * 512
          and snap["sector2"] == "03" * 512 and snap["sector4"] == Z,
          (snap["pending"], snap["applied_rounds"], snap["sector3"][:8]))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--n", type=int, default=180_000, help="pending writes piled on lba 3 (default 180000)")
    ap.add_argument("--as-mb", type=int, default=128, help="RLIMIT_AS for the server child in MiB (default 128; 0 disables)")
    ap.add_argument("--port", type=int, default=8131)
    ap.add_argument("--workdir", default="/tmp/backlog-drill")
    ap.add_argument("--python", default=sys.executable, help="interpreter used to run uvicorn in the child")
    args = ap.parse_args()

    os.makedirs(args.workdir, exist_ok=True)
    ok_db = os.path.join(args.workdir, "ok.db")
    fail_db = os.path.join(args.workdir, "fail.db")

    print(f"Repo root: {REPO_ROOT}")
    print(f"Server python: {args.python} | RLIMIT_AS={args.as_mb} MiB | port={args.port} | N={args.n}")
    print("Seeding normal-act volume ...")
    seed_volume(ok_db, args.n)
    print(f"  -> {ok_db}")
    print("Seeding failure/restart volume ...")
    seed_volume(fail_db, args.n)
    print(f"  -> {fail_db}")

    try:
        act_normal(args.port, args.python, ok_db, args.as_mb, args.workdir, args.n)
        act_failure(args.port, args.python, fail_db, args.as_mb, args.workdir, args.n)
        act_restart_resume(args.port, args.python, fail_db, args.as_mb, args.workdir, args.n)
    except Exception as exc:  # noqa: BLE001 - harness must report and fail cleanly
        print(f"\nHARNESS ERROR: {exc}")
        for name in ("act-a-server.log", "act-b-server.log", "act-c-server.log"):
            p = os.path.join(args.workdir, name)
            if os.path.exists(p):
                print(f"\n----- tail {name} -----")
                with open(p, errors="replace") as fh:
                    print("".join(fh.readlines()[-25:]))
        return 2

    print(f"\n{checks - len(failures)}/{checks} checks passed")
    if failures:
        print("FAILED:", ", ".join(failures))
        return 1
    print("BACKLOG DRILL OK: normal advance, injected failure, restart+resume all pass under the address-space cap.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
