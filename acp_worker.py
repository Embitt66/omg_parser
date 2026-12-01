#!/usr/bin/env python3
"""acp_worker.py: the orchestrator — runs agent sessions over pending vacancies.

For each hard-filter survivor (status 'matched', origin live/matches):
  1. claim it as agent_pending,
  2. open an ACP session on `opencode acp` with the jobwatch MCP server injected
     (the agent does soft filtering, company checks, verdicts and delivery via
     the MCP tools, which write straight into state/jobwatch.db),
  3. verify the state transition, drain delivery retries, handle failures.

Provider pauses (429 / rate limit / 'provider.quota' usage limit) release the
vacancy without burning an attempt: in --poll mode the worker sleeps until the
reset, in one-shot mode it exits leaving everything pending. Repeated agent
failures cap out at MAX_ATTEMPTS and reject the vacancy with the error recorded.

Usage:
  python3 acp_worker.py --dry-run --limit 2        # one-shot smoke test
  python3 acp_worker.py --poll 60 --dry-run        # daemon-ish loop
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import jobwatch_db as jdb
from acp_client import AcpClient, AcpError, mcp_server_spec
from jobwatch_mcp import drain_deliveries, load_config

BASE = Path(__file__).resolve().parent
MAX_ATTEMPTS = 5
DEFAULT_BACKOFF = 1800          # 30 min, matching the delivery queue style
QUOTA_DEFAULT_WAIT = 900        # 15 min when no reset time is parseable
QUOTA_MAX_WAIT = 6 * 3600

_RESET_AT = re.compile(r"reset at (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")


def quota_wait(e: AcpError) -> float:
    """Seconds until the provider window resets, parsed from the error message
    ('Your limit will reset at 2026-12-01 22:46:33'); default fallback otherwise."""
    m = _RESET_AT.search(str(e))
    if m:
        try:
            reset = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
            wait = (reset - datetime.now()).total_seconds() + 60
            if 60 <= wait <= QUOTA_MAX_WAIT:
                return wait
        except ValueError:
            pass
    return QUOTA_DEFAULT_WAIT


def build_prompt(v: dict) -> str:
    return (
        "Обработай вакансию %d: «%s» @ %s\n%s\n"
        "Полные данные, сматченные профили и их soft-предпочтения: get_vacancy(%d)."
        % (v["id"], (v["title"] or "")[:120], v["company"] or "?", v["link"], v["id"])
    )


def claim(db, vid: int) -> None:
    jdb.set_vacancy_status(db, vid, jdb.V_AGENT_PENDING)


def release(db, vid: int) -> None:
    jdb.set_vacancy_status(db, vid, jdb.V_MATCHED)


def fail(db, vid: int, error: str) -> str:
    v = jdb.get_vacancy(db, vid)
    attempts = (v.get("agent_attempts") or 0) + 1
    if attempts >= MAX_ATTEMPTS:
        jdb.set_vacancy_status(db, vid, jdb.V_REJECTED, verdict="reject",
                               verdict_reason="agent failed %d times: %s" % (attempts, error),
                               last_error=error, bump_attempts=True)
        return "rejected_after_%d_attempts" % attempts
    jdb.set_vacancy_status(db, vid, jdb.V_AGENT_FAILED, last_error=error,
                           bump_attempts=True,
                           retry_in=min(DEFAULT_BACKOFF * 2 ** (attempts - 1), 6 * 3600))
    return "agent_failed (attempt %d, backoff)" % attempts


def recover_stuck(db) -> int:
    """Crash recovery: vacancies claimed but never finished go back to matched."""
    cur = db.execute("UPDATE vacancies SET status=?, updated_at=? WHERE status=?",
                     (jdb.V_MATCHED, time.time(), jdb.V_AGENT_PENDING))
    db.commit()
    return cur.rowcount


def process(db, cfg, client, v, args) -> tuple:
    """Returns (kind, detail): kind is 'ok' | 'fail' | 'quota'."""
    vid = v["id"]
    claim(db, vid)
    spec = mcp_server_spec(sys.executable, [str(BASE / "jobwatch_mcp.py")], env={
        "JOBWATCH_DB": str(args.db),
        "JOBWATCH_DRY_RUN": "1" if cfg.get("dry_run") else "0",
    })
    try:
        sid = client.new_session([spec])
        client.tool_calls.clear()
        client.agent_text.clear()
        result = client.prompt(sid, build_prompt(v), timeout=args.timeout)
        stop = result.get("stopReason")
        jdb.log_agent(db, "agent_turn", vacancy_id=vid, data=json.dumps({
            "stopReason": stop, "usage": result.get("usage"),
            "tools": [r.get("name") for r in client.tool_calls.values()],
        }, ensure_ascii=False))
        client.delete_session(sid)
        if stop != "end_turn":
            return "fail", fail(db, vid, "agent stopped: %s" % stop)
        status = jdb.get_vacancy(db, vid).get("status")
        if status == jdb.V_AGENT_PENDING:
            return "fail", fail(db, vid, "no verdict recorded (set_verdict was not called)")
        if status == jdb.V_DELIVERABLE:
            drain_deliveries(db, cfg)
            status = jdb.get_vacancy(db, vid).get("status")
        return "ok", "ok -> %s" % status
    except AcpError as e:
        if e.is_rate_limit:
            release(db, vid)          # provider pause must not burn an attempt
            return "quota", quota_wait(e)
        return "fail", fail(db, vid, "%s: %s" % (e.error_name or "acp_error", e))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(BASE / "state" / "jobwatch.db"))
    ap.add_argument("--workspace", default=str(BASE / "agent_workspace"))
    ap.add_argument("--limit", type=int, default=0, help="max vacancies this run (0 = all)")
    ap.add_argument("--timeout", type=int, default=300, help="seconds per agent prompt")
    ap.add_argument("--poll", type=int, default=0,
                    help="sleep seconds between cycles (0 = run once and exit)")
    ap.add_argument("--dry-run", action="store_true",
                    help="JOBWATCH_DRY_RUN for the MCP server: delivery is simulated")
    args = ap.parse_args()
    args.db = str(Path(args.db))

    db = jdb.connect(Path(args.db))
    cfg = load_config()
    cfg["dry_run"] = bool(args.dry_run or cfg.get("dry_run"))

    recovered = recover_stuck(db)
    if recovered:
        print("recovered %d stuck agent_pending vacancies" % recovered, flush=True)

    client = None
    processed = 0
    exit_code = 0
    while True:
        for outcome in drain_deliveries(db, cfg):
            print("  delivery %s: %s" % (outcome["destination"], outcome["status"]), flush=True)
        pending = jdb.pending_agent_vacancies(db, limit=1)
        if not pending:
            if not args.poll:
                break
            print("idle, sleeping %ds" % args.poll, flush=True)
            time.sleep(args.poll)
            continue
        v = pending[0]
        print("[%s] vacancy %d: «%s»" % (processed + 1 if args.limit else "∞", v["id"],
                                         (v["title"] or "")[:60]), flush=True)
        if client is None or not client.alive():
            client = AcpClient(workspace=args.workspace,
                               stderr_path=BASE / "agent_workspace" / "acp_stderr.log",
                               log=lambda line: print("  " + line, flush=True))
        try:
            kind, detail = process(db, cfg, client, v, args)
        except Exception as e:      # unexpected: burn an attempt, restart the client
            kind, detail = "fail", fail(db, v["id"], "worker: %r" % e)
            client.close()
            client = None
        print("  -> %s" % detail, flush=True)
        if kind == "quota":
            wait = min(detail, QUOTA_MAX_WAIT)
            if not args.poll:
                print("provider window exhausted; exiting, vacancies stay pending "
                      "(retry in %.0fs)" % wait, flush=True)
                exit_code = 3            # like monitor.py: do not restart immediately
                break
            print("  quota pause: sleeping %.0fs" % wait, flush=True)
            time.sleep(min(wait, 1800))
            continue
        processed += 1
        if args.limit and processed >= args.limit:
            break

    if client is not None:
        client.close()
    db.close()
    print("done: %d vacancies" % processed, flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
