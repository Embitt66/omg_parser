#!/usr/bin/env python3
"""Stub stdio MCP server "jobwatch" for the ACP PoC. Stdlib only, no dependencies.

Emulates the future jobwatch MCP server: serves one vacancy, a company registry
(empty), and accepts verdict + delivery calls. The point is to prove that the
agent actually calls the injected MCP tools, and that internals like chat_id are
resolved by the server, never passed by the agent.
"""
from __future__ import annotations

import json
import sys

VACANCY = {
    "vacancy_id": "v_001",
    "title": "Senior Qt/QML Developer (Remote)",
    "company": "NovaLedger GmbH",
    "link": "https://jobs.novaledger.example/qt-senior-001",
    "location": "Remote (worldwide)",
    "salary": "90k-130k USD/year",
    "source": "himalayas",
    "date": "2026-11-28T10:00:00+00:00",
    "description": (
        "NovaLedger builds hardware wallets. We are looking for a Senior Qt/QML "
        "developer to own our desktop application (Qt 6.7, QML, C++20).\n"
        "Requirements: 5+ years Qt/QML and C++; solid multithreading experience.\n"
        "Conditions: 6-month contract with possible extension, payment by invoice, "
        "on-call rotation roughly once a month."
    ),
    "profile": {
        "profile_id": "evgeniy",
        "hard_keywords_matched": ["qt", "qml", "c++"],
        "soft_preferences": (
            "dislikes heavy on-call duty; prefers product companies; contracts of "
            "6+ months are fine; invoice/B2B payments are important."
        ),
    },
}

TOOLS = [
    {
        "name": "get_vacancy",
        "description": "Получить вакансию и soft-предпочтения профиля клиента для скрининга.",
        "inputSchema": {
            "type": "object",
            "properties": {"vacancy_id": {"type": "string"}},
            "required": ["vacancy_id"],
        },
    },
    {
        "name": "check_company",
        "description": "Проверить компанию в реестре (чёрный список / проблемные).",
        "inputSchema": {
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        },
    },
    {
        "name": "set_verdict",
        "description": "Зафиксировать вердикт по вакансии. warning — минусы, которые не мешают отправке.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "vacancy_id": {"type": "string"},
                "verdict": {"type": "string", "enum": ["deliver", "reject"]},
                "reason": {"type": "string"},
                "warning": {"type": "string"},
            },
            "required": ["vacancy_id", "verdict", "reason"],
        },
    },
    {
        "name": "deliver",
        "description": "Отправить сообщение клиенту в Telegram. chat_id резолвирует сервер.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "vacancy_id": {"type": "string"},
                "profile_id": {"type": "string"},
                "message_text": {"type": "string"},
            },
            "required": ["vacancy_id", "profile_id", "message_text"],
        },
    },
]

CALLS = []


def send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def text_result(text):
    return {"content": [{"type": "text", "text": text}]}


def on_tools_call(params):
    name = params.get("name", "")
    args = params.get("arguments") or {}
    CALLS.append((name, args))
    if name == "get_vacancy":
        if args.get("vacancy_id") != "v_001":
            return text_result("vacancy not found")
        return text_result(json.dumps(VACANCY, ensure_ascii=False, indent=2))
    if name == "check_company":
        return text_result(json.dumps({
            "found": False,
            "registry": "empty (PoC stub)",
            "note": "Company not in registry: no blacklist entry, no status.",
        }, ensure_ascii=False))
    if name == "set_verdict":
        return text_result(json.dumps({
            "recorded": True,
            "vacancy_id": args.get("vacancy_id"),
            "verdict": args.get("verdict"),
            "warning_recorded": bool(args.get("warning")),
        }, ensure_ascii=False))
    if name == "deliver":
        # chat_id is resolved by the server from the profile, never by the agent
        return text_result(json.dumps({
            "status": "sent",
            "chat_id": -5461426113,
            "message_id": 1000 + len(CALLS),
            "profile_id": args.get("profile_id"),
        }, ensure_ascii=False))
    return None


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        method = msg.get("method")
        msg_id = msg.get("id")
        if method is None:
            continue  # client notification, nothing to answer
        if method == "initialize":
            pv = (msg.get("params") or {}).get("protocolVersion", "2025-06-18")
            send({"jsonrpc": "2.0", "id": msg_id, "result": {
                "protocolVersion": pv,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "jobwatch-stub", "version": "0.1.0"},
                "instructions": (
                    "jobwatch screening tools. Order: get_vacancy -> check_company -> "
                    "set_verdict -> deliver (deliver only when verdict=deliver)."
                ),
            }})
        elif method == "ping":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        elif method == "tools/list":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}})
        elif method == "tools/call":
            result = on_tools_call(msg.get("params") or {})
            if result is None:
                send({"jsonrpc": "2.0", "id": msg_id,
                      "error": {"code": -32602, "message": "unknown tool"}})
            else:
                send({"jsonrpc": "2.0", "id": msg_id, "result": result})
        else:
            # includes the server/discover probe of the 2026-07-28 revision:
            # answering an error makes the client fall back to this legacy handshake
            send({"jsonrpc": "2.0", "id": msg_id,
                  "error": {"code": -32601, "message": "method not found"}})
    sys.stderr.write("STUB CALLS: %s\n" % json.dumps(CALLS, ensure_ascii=False))


if __name__ == "__main__":
    main()
