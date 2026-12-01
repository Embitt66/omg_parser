#!/usr/bin/env python3
"""jobwatch_mcp.py: the real jobwatch MCP server (stdio, stdlib only).

The agent's only toolset: reads vacancies and profiles, checks and updates the
company registry, records verdicts and performs idempotent delivery to
Telegram (Bot API) and Anytype. All state lives in state/jobwatch.db
(jobwatch_db.py); the model never sees or passes chat ids, tokens or paths.

Environment:
  JOBWATCH_DB       path to the SQLite DB (default: <repo>/state/jobwatch.db)
  JOBWATCH_DRY_RUN  '1' -> delivery is simulated, no network calls
  TELEGRAM_BOT_TOKEN / ANYTYPE_*   read from .env next to this file

Run by opencode via ACP session/new; also usable standalone for debugging:
  echo '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | python3 jobwatch_mcp.py
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.request
from pathlib import Path

import jobwatch_db as jdb
from jobwatch_db import (C_BLACKLISTED, C_OK, C_PROBLEMATIC, V_DELIVERABLE, V_DELIVERED,
                         V_REJECTED)

BASE = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("JOBWATCH_DB") or BASE / "state" / "jobwatch.db")
DRY_RUN = os.environ.get("JOBWATCH_DRY_RUN", "") == "1"

# ------------------------------------------------------------------ config
def read_env_file(path: Path) -> dict:
    config = {}
    if not path.is_file():
        return config
    for raw in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        k, v = line.split("=", 1)
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        config[k.strip()] = v
    return config


def load_config() -> dict:
    cfg = read_env_file(BASE / ".env")
    for key in ("TELEGRAM_BOT_TOKEN", "ANYTYPE_URL", "ANYTYPE_SPACE_ID", "ANYTYPE_TYPE",
                "ANYTYPE_API_KEY"):
        if os.environ.get(key):
            cfg[key] = os.environ[key]
    cfg["dry_run"] = DRY_RUN
    return cfg


# ------------------------------------------------------------------ delivery
def telegram_text(message_text: str, link: str = "") -> str:
    """Fit the agent's message into Telegram's 4096 UTF-16 units."""
    text = message_text or ""
    if len(text.encode("utf-16-le")) > 4000:
        text = text.encode("utf-16-le")[:3800].decode("utf-16-le", errors="ignore") \
            + "\n…\n" + link
    if len(text.encode("utf-16-le")) > 4096:
        raise ValueError("vacancy message is too long for Telegram")
    return text


def telegram_call(cfg, method: str, body: dict | None = None):
    """One Bot API call; returns its 'result'. Raises RuntimeError when the token is
    missing/malformed or Telegram rejects the request."""
    token = cfg.get("TELEGRAM_BOT_TOKEN") or ""
    if not token or not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]{20,}", token):
        raise RuntimeError("TELEGRAM_BOT_TOKEN is not configured")
    # the URL contains the token: never let it reach logs or tool output
    req = urllib.request.Request("https://api.telegram.org/bot%s/%s" % (token, method),
                                 data=json.dumps(body or {}).encode("utf-8"),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        data = json.load(r)
    if not data.get("ok"):
        raise RuntimeError("telegram rejected the request")
    return data["result"]


def telegram_send(cfg, chat_id, text, link: str = "") -> str:
    """sendMessage via Bot API; returns the message id. Raises on failure."""
    result = telegram_call(cfg, "sendMessage", {
        "chat_id": int(chat_id), "text": telegram_text(text, link),
        "link_preview_options": {"is_disabled": True}})
    return str(result["message_id"])


def anytype_send(cfg, space: str, title: str, markdown: str, idem_key: str) -> str:
    key = cfg.get("ANYTYPE_API_KEY") or ""
    base = (cfg.get("ANYTYPE_URL") or "http://127.0.0.1:31009").rstrip("/")
    if not key or not space:
        raise RuntimeError("anytype is not configured")
    import urllib.parse
    import hashlib
    body = json.dumps({"type": cfg.get("ANYTYPE_TYPE") or "", "name": title,
                       "markdown": markdown}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        "%s/v2/spaces/%s/objects" % (base, urllib.parse.quote(space, safe="")), data=body,
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + key,
                 "Idempotency-Key": "jobwatch-" + idem_key})
    with urllib.request.urlopen(req, timeout=30) as r:
        result = json.load(r)
    obj = result.get("object") or result.get("data") or result
    oid = obj.get("id")
    if not oid:
        raise RuntimeError("anytype response has no object id")
    return str(oid)


def anytype_archive_text(row) -> str:
    """Deterministic Anytype card body: the agent composes messages for people, the
    archive gets the raw vacancy."""
    parts = []
    for label, key in (("Компания", "company"), ("Зарплата", "salary"),
                       ("Локация", "location"), ("Дата", "pub_date")):
        if row.get(key):
            parts.append("%s: %s" % (label, row[key]))
    parts.append("Ссылка: %s" % (row.get("link") or ""))
    if row.get("warning"):
        parts.append("Предупреждение: %s" % row["warning"])
    body = row.get("vacancy_body") or row.get("vacancy_text") or ""
    return "%s\n\n%s\n\n%s" % (row.get("title") or "Вакансия", "\n".join(parts), body)


def send_one(db, cfg, row) -> dict:
    """One delivery attempt for a pending row (used by the tool and the worker).

    row: deliveries row joined with the vacancy (Row or dict). Idempotent:
    already-sent rows are skipped. The per-delivery message_text takes priority
    over the vacancy-level one, so per-profile texts never overwrite each other.
    """
    if not isinstance(row, dict):
        row = dict(row)
    vid = row["vacancy_id"]
    pid = row["profile_id"] or ""
    dest = row["destination"]
    if row["status"] == "sent":
        return {"status": "already_sent", "destination": dest}
    if dest.startswith("anytype:"):
        text = anytype_archive_text(row)      # deterministic archive, not an agent message
        db.execute("UPDATE deliveries SET message_text=?, updated_at=? WHERE vacancy_id=? "
                   "AND profile_id=? AND destination=?",
                   (text, time.time(), vid, pid, dest))
        db.commit()
    else:
        text = row.get("message_text") or row.get("vacancy_text") or ""
    title = row.get("title") or "Вакансия"
    link = row.get("link") or ""
    if not (text or "").strip():
        jdb.record_delivery_result(db, vid, pid, dest, ok=False,
                                   error="message_text missing (agent did not compose it)")
        return {"status": "failed", "destination": dest, "error": "message_text missing"}
    try:
        if dest.startswith("dryrun:"):
            remote_id = "dryrun-%d" % int(time.time() * 1000 % 100000)
        elif dest.startswith("telegram:"):
            if cfg.get("dry_run"):
                remote_id = "dryrun"
            else:
                remote_id = telegram_send(cfg, dest.split(":", 1)[1], text, link)
                time.sleep(1.1)      # Bot API courtesy rate limit
        elif dest.startswith("anytype:"):
            if cfg.get("dry_run"):
                remote_id = "dryrun"
            else:
                import hashlib
                idem = hashlib.sha256(("%s|%s" % (dest, vid)).encode()).hexdigest()
                remote_id = anytype_send(cfg, dest.split(":", 1)[1], title, text, idem)
        else:
            raise RuntimeError("unknown destination %r" % dest.split(":", 1)[0])
    except Exception as e:
        message = str(e) if isinstance(e, RuntimeError) else type(e).__name__
        jdb.record_delivery_result(db, vid, pid, dest, ok=False, error=message)
        return {"status": "failed", "destination": dest, "error": message}
    jdb.record_delivery_result(db, vid, pid, dest, ok=True, remote_id=remote_id)
    _maybe_mark_delivered(db, vid)
    return {"status": "sent", "destination": dest, "remote_id": remote_id}


def _maybe_mark_delivered(db, vacancy_id: int) -> bool:
    pending = db.execute(
        "SELECT COUNT(*) FROM deliveries WHERE vacancy_id=? AND status<>'sent'",
        (vacancy_id,)).fetchone()[0]
    if pending == 0:
        db.execute("UPDATE vacancies SET status=?, updated_at=? WHERE id=? AND status=?",
                   (V_DELIVERED, time.time(), vacancy_id, V_DELIVERABLE))
        db.commit()
        return True
    return False


def drain_deliveries(db, cfg, limit: int = 50) -> list:
    """Retry everything due (worker calls this between agent sessions)."""
    return [send_one(db, cfg, row) for row in jdb.pending_deliveries(db, limit)]


# ------------------------------------------------------------------ tools
def vacancy_payload(db, vacancy_id: int) -> dict:
    v = jdb.get_vacancy(db, vacancy_id)
    if not v:
        raise ValueError("vacancy %s not found" % vacancy_id)
    profiles = []
    for row in db.execute(
            "SELECT p.id, p.name, p.preferences, p.tg_username, vp.keywords "
            "FROM vacancy_profiles vp JOIN profiles p ON p.id=vp.profile_id "
            "WHERE vp.vacancy_id=?", (vacancy_id,)):
        profiles.append({"profile_id": row["id"], "name": row["name"],
                         "preferences": row["preferences"] or "",
                         "tg_username": row["tg_username"] or "",
                         "matched_keywords": json.loads(row["keywords"] or "[]")})
    company = None
    if v.get("company"):
        hit = jdb.find_company(db, v["company"], v.get("link") or "")
        if hit["found"]:
            c = hit["company"]
            company = {"canonical_name": c["canonical_name"], "status": c["status"],
                       "reason": c["reason"] or "", "known": True}
    return {
        "vacancy_id": v["id"], "title": v["title"], "company": v["company"],
        "company_registry": company or {"known": False},
        "link": v["link"], "salary": v["salary"], "location": v["location"],
        "restrictions": v["restrictions"],
        "ru_ok": None if v["ru_ok"] is None else bool(v["ru_ok"]),
        "date": v["pub_date"], "text": v["text"], "profiles": profiles,
    }


def profile_payload(db, profile_id: str) -> dict:
    row = db.execute("SELECT * FROM profiles WHERE id=?", (profile_id,)).fetchone()
    if row is None:
        raise ValueError("profile %s not found" % profile_id)
    out = dict(row)
    out.pop("created_at", None)
    out.pop("updated_at", None)
    resume = ""
    if row["resume_path"]:
        path = BASE / row["resume_path"]
        if path.is_file():
            resume = path.read_text(encoding="utf-8")[:6000]
    out["resume"] = resume
    out["keywords"] = {k["kind"]: k["pattern"] for k in db.execute(
        "SELECT kind, pattern FROM keywords WHERE profile_id=?", (profile_id,))}
    return out


def t_get_vacancy(db, cfg, args) -> dict:
    return vacancy_payload(db, int(args["vacancy_id"]))


def t_get_profile(db, cfg, args) -> dict:
    return profile_payload(db, str(args["profile_id"]))


def t_check_company(db, cfg, args) -> dict:
    hit = jdb.find_company(db, str(args.get("name") or ""), str(args.get("domain") or ""))
    if not hit["found"]:
        return {"found": False, "note": "не найдена в реестре (точный матч отсутствует). "
                "Если это новая компания — зарегистрируй её set_company_status."}
    c = hit["company"]
    return {"found": True, "via": hit["via"], "canonical_name": c["canonical_name"],
            "domain": c["domain"] or "", "status": c["status"],
            "reason": c["reason"] or "", "evidence": c["evidence"] or ""}


def t_set_company_status(db, cfg, args) -> dict:
    status = str(args.get("status") or "")
    if status not in (C_OK, C_PROBLEMATIC, C_BLACKLISTED):
        raise ValueError("status must be one of ok|problematic|blacklisted")
    cid = jdb.upsert_company(db, canonical_name=str(args.get("name") or ""),
                             domain=str(args.get("domain") or ""), status=status,
                             reason=str(args.get("reason") or ""),
                             evidence=str(args.get("evidence") or ""), source="agent")
    jdb.log_agent(db, "company_status", company_id=cid,
                  data=json.dumps({"status": status, "name": args.get("name")},
                                  ensure_ascii=False))
    return {"company_id": cid, "status": status, "recorded": True}


def t_set_verdict(db, cfg, args) -> dict:
    vid = int(args["vacancy_id"])
    verdict = str(args.get("verdict") or "")
    if verdict not in ("deliver", "reject"):
        raise ValueError("verdict must be deliver or reject")
    v = jdb.get_vacancy(db, vid)
    if not v:
        raise ValueError("vacancy %s not found" % vid)
    if verdict == "reject":
        jdb.set_vacancy_status(db, vid, V_REJECTED, verdict=verdict,
                               verdict_reason=str(args.get("reason") or ""),
                               warning=str(args.get("warning") or "") or None)
        jdb.log_agent(db, "verdict", vacancy_id=vid,
                      data=json.dumps({"verdict": "reject", "reason": args.get("reason")},
                                      ensure_ascii=False))
        return {"status": V_REJECTED, "deliveries_enqueued": []}
    jdb.set_vacancy_status(db, vid, V_DELIVERABLE, verdict=verdict,
                           verdict_reason=str(args.get("reason") or ""),
                           warning=str(args.get("warning") or "") or None)
    enqueued = []
    for row in db.execute(
            "SELECT p.id, p.chat_id FROM vacancy_profiles vp "
            "JOIN profiles p ON p.id=vp.profile_id WHERE vp.vacancy_id=?", (vid,)):
        dest = _telegram_destination(db, cfg, row["id"], row["chat_id"])
        if dest and jdb.enqueue_delivery(db, vid, row["id"], dest):
            enqueued.append(dest)
    space = (cfg.get("ANYTYPE_SPACE_ID") or "").strip()
    if space or cfg.get("dry_run"):
        any_dest = "anytype:%s" % (space or "dryrun")
        if jdb.enqueue_delivery(db, vid, "", any_dest):
            enqueued.append(any_dest)
    jdb.log_agent(db, "verdict", vacancy_id=vid,
                  data=json.dumps({"verdict": "deliver", "reason": args.get("reason")},
                                  ensure_ascii=False))
    return {"status": V_DELIVERABLE, "deliveries_enqueued": enqueued}


def _telegram_destination(db, cfg, profile_id: str, chat_id) -> str:
    if chat_id:
        return "telegram:%s" % chat_id
    if cfg.get("dry_run"):
        return "dryrun:%s" % profile_id       # simulated per-profile chat
    return ""                                  # no chat yet: nothing to enqueue


def t_deliver(db, cfg, args) -> dict:
    vid = int(args["vacancy_id"])
    pid = str(args.get("profile_id") or "")
    message = str(args.get("message_text") or "")
    if not message.strip():
        raise ValueError("message_text is empty")
    v = jdb.get_vacancy(db, vid)
    if not v:
        raise ValueError("vacancy %s not found" % vid)
    row = db.execute("SELECT p.id, p.chat_id FROM profiles p WHERE p.id=?", (pid,)).fetchone()
    if row is None:
        raise ValueError("profile %s not found" % pid)
    dest = _telegram_destination(db, cfg, pid, row["chat_id"])
    if not dest:
        raise RuntimeError("у профиля %s нет chat_id — доставить некому" % pid)
    jdb.enqueue_delivery(db, vid, pid, dest, message_text=message)
    pending = db.execute(
        "SELECT d.*, v.title, v.warning, v.link, v.company, v.salary, v.location, "
        "v.pub_date, v.text AS vacancy_body, v.message_text AS vacancy_text "
        "FROM deliveries d JOIN vacancies v ON v.id=d.vacancy_id "
        "WHERE d.vacancy_id=? AND d.profile_id=? AND d.destination=?",
        (vid, pid, dest)).fetchone()
    return send_one(db, cfg, pending)


# ------------------------------------------------------------------ dispatch
TOOLS = [
    {"name": "get_vacancy",
     "description": "Вакансия + сматченные профили с их soft-предпочтениями. Вызови первым.",
     "inputSchema": {"type": "object", "properties": {"vacancy_id": {"type": "integer"}},
                     "required": ["vacancy_id"]}},
    {"name": "get_profile",
     "description": "Профиль клиента: предпочтения, ключевые слова, резюме (если есть).",
     "inputSchema": {"type": "object", "properties": {"profile_id": {"type": "string"}},
                     "required": ["profile_id"]}},
    {"name": "check_company",
     "description": "Реестр компаний: чёрный список / проблемные. Точный матч по имени или домену.",
     "inputSchema": {"type": "object",
                     "properties": {"name": {"type": "string"},
                                    "domain": {"type": "string"}}}},
    {"name": "set_company_status",
     "description": "Зарегистрировать/обновить статус компании: ok | problematic | blacklisted "
                    "(с reason и evidence). Новые компании регистрируй после проверки.",
     "inputSchema": {"type": "object",
                     "properties": {"name": {"type": "string"},
                                    "domain": {"type": "string"},
                                    "status": {"type": "string",
                                               "enum": ["ok", "problematic", "blacklisted"]},
                                    "reason": {"type": "string"},
                                    "evidence": {"type": "string"}},
                     "required": ["name", "status", "reason"]}},
    {"name": "set_verdict",
     "description": "Зафиксировать вердикт по вакансии: deliver (клиентам) или reject. "
                    "warning — минусы, которые показываются клиенту.",
     "inputSchema": {"type": "object",
                     "properties": {"vacancy_id": {"type": "integer"},
                                    "verdict": {"type": "string", "enum": ["deliver", "reject"]},
                                    "reason": {"type": "string"},
                                    "warning": {"type": "string"}},
                     "required": ["vacancy_id", "verdict", "reason"]}},
    {"name": "deliver",
     "description": "Отправить сообщение клиенту по профилю. chat_id и токены резолвит сервер; "
                    "повторный вызов не дублирует отправку.",
     "inputSchema": {"type": "object",
                     "properties": {"vacancy_id": {"type": "integer"},
                                    "profile_id": {"type": "string"},
                                    "message_text": {"type": "string"}},
                     "required": ["vacancy_id", "profile_id", "message_text"]}},
]

HANDLERS = {"get_vacancy": t_get_vacancy, "get_profile": t_get_profile,
            "check_company": t_check_company, "set_company_status": t_set_company_status,
            "set_verdict": t_set_verdict, "deliver": t_deliver}


def send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def main():
    db = jdb.connect(DB_PATH)
    cfg = load_config()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        method, msg_id = msg.get("method"), msg.get("id")
        if method is None:
            continue
        if method == "initialize":
            pv = (msg.get("params") or {}).get("protocolVersion", "2025-06-18")
            send({"jsonrpc": "2.0", "id": msg_id, "result": {
                "protocolVersion": pv,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "jobwatch", "version": "0.1.0"},
                "instructions": (
                    "jobwatch screening tools. Order: get_vacancy -> check_company -> "
                    "set_verdict -> deliver (deliver only when verdict=deliver, once per "
                    "matched profile). set_company_status registers companies."),
            }})
        elif method == "ping":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        elif method == "tools/list":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}})
        elif method == "tools/call":
            params = msg.get("params") or {}
            name = params.get("name", "")
            handler = HANDLERS.get(name)
            if handler is None:
                send({"jsonrpc": "2.0", "id": msg_id,
                      "error": {"code": -32602, "message": "unknown tool %s" % name}})
                continue
            try:
                result = handler(db, cfg, params.get("arguments") or {})
                send({"jsonrpc": "2.0", "id": msg_id, "result": {
                    "content": [{"type": "text",
                                 "text": json.dumps(result, ensure_ascii=False)}]}})
            except Exception as e:
                # tool-level error (bad args, delivery failure): visible to the model
                send({"jsonrpc": "2.0", "id": msg_id, "result": {
                    "content": [{"type": "text", "text": "ERROR: %s" % e}], "isError": True}})
        else:
            send({"jsonrpc": "2.0", "id": msg_id,
                  "error": {"code": -32601, "message": "method not found"}})
    db.close()


if __name__ == "__main__":
    main()
