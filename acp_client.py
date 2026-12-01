"""acp_client.py: reusable minimal ACP client driving `opencode acp` over stdio.

Newline-delimited JSON-RPC (ACP v1). One client process can serve many sessions;
the caller decides the process lifetime. Collects tool calls, agent text, usage,
permission requests and opencode's retry/rate-limit metadata for the caller.

Stdlib only, Python 3.9+.
"""
from __future__ import annotations

import json
import subprocess
import threading
from pathlib import Path


class AcpError(Exception):
    """A JSON-RPC error response from the agent, with opencode's extras unpacked."""

    def __init__(self, method: str, error: dict):
        self.method = method
        self.error = error or {}
        super().__init__("%s failed: %s" % (
            method, json.dumps(self.error, ensure_ascii=False)[:500]))

    @property
    def data(self) -> dict:
        return self.error.get("data") or {}

    @property
    def error_name(self) -> str:
        return str(self.data.get("errorName") or "")

    @property
    def http_status(self):
        return self.data.get("status")

    @property
    def retry_after_ms(self):
        v = self.data.get("retryAfterMs")
        return v if isinstance(v, (int, float)) else None

    @property
    def is_rate_limit(self) -> bool:
        """Provider-side pause: 429, rate limit, or usage/quota limit (GLM coding
        plan reports 'provider.quota' without an HTTP status)."""
        name = self.error_name.lower()
        text = str(self.error.get("message") or "").lower()
        return (self.http_status == 429 or "rate" in name or "quota" in name
                or "usage limit" in text or "rate limit" in text)


class AcpClient:
    def __init__(self, opencode_bin="opencode", workspace=".", stderr_path=None, log=None):
        self.workspace = str(workspace)
        self._log = log or (lambda line: None)
        self._id = 0
        self._send_lock = threading.Lock()
        self._responses = {}          # id -> [Event, msg]
        self.tool_calls = {}          # toolCallId -> record (insertion ordered)
        self.agent_text = []
        self.usage = None
        self.retry_info = None        # last opencode/retry metadata (rate limit etc.)
        self.permission_log = []
        self._stderr = open(stderr_path, "wb") if stderr_path else subprocess.DEVNULL
        self.proc = subprocess.Popen(
            [opencode_bin, "acp"], cwd=self.workspace,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._stderr)
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()

    # ------------------------------------------------------------ transport
    def _write(self, obj):
        with self._send_lock:
            self.proc.stdin.write((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))
            self.proc.stdin.flush()

    def _read_loop(self):
        for raw in self.proc.stdout:
            line = raw.decode("utf-8", "replace").strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                self._log("[acp] non-json stdout: %r" % line[:200])
                continue
            if "method" in msg and "id" in msg:
                self._on_server_request(msg)
            elif "method" in msg:
                self._on_notification(msg)
            elif "id" in msg:
                self._on_response(msg)

    def _on_response(self, msg):
        slot = self._responses.get(msg["id"])
        if slot is None:
            self._log("[acp] response without pending id %r" % msg["id"])
            return
        slot[1] = msg
        slot[0].set()

    def _on_server_request(self, msg):
        method, mid = msg.get("method"), msg.get("id")
        if method == "session/request_permission":
            params = msg.get("params") or {}
            options = params.get("options") or []
            title = (params.get("toolCall") or {}).get("title") or "?"
            chosen = None
            for opt in options:
                if opt.get("kind") in ("allow_once", "allow_always"):
                    chosen = opt.get("optionId")
                    break
            if chosen is None and options:
                chosen = options[0].get("optionId")
            self.permission_log.append(
                {"title": title, "kinds": [o.get("kind") for o in options], "chosen": chosen})
            self._log("[perm] %r -> %r" % (title, chosen))
            outcome = ({"outcome": "selected", "optionId": chosen} if chosen
                       else {"outcome": "cancelled"})
            self._write({"jsonrpc": "2.0", "id": mid, "result": {"outcome": outcome}})
        elif method == "elicitation/create":
            self._write({"jsonrpc": "2.0", "id": mid,
                         "error": {"code": -32601, "message": "no elicitation support"}})
        else:
            self._write({"jsonrpc": "2.0", "id": mid,
                         "error": {"code": -32601, "message": "method not found: %s" % method}})

    def _on_notification(self, msg):
        if msg.get("method") == "session/update":
            self._on_update(msg.get("params") or {})

    def _on_update(self, params):
        upd = params.get("update") or {}
        kind = upd.get("sessionUpdate")
        if kind == "tool_call":
            rec = {"toolCallId": upd.get("toolCallId"), "name": upd.get("name"),
                   "title": upd.get("title"), "status": upd.get("status", "pending")}
            self.tool_calls[rec["toolCallId"]] = rec
            self._log("[tool] %s -> %s" % (rec["name"], rec["status"]))
        elif kind == "tool_call_update":
            rec = self.tool_calls.get(upd.get("toolCallId")) or {}
            if upd.get("status"):
                rec["status"] = upd["status"]
            texts = [c.get("content", {}).get("text", "")
                     for c in upd.get("content") or [] if c.get("type") == "content"]
            if texts:
                rec["result"] = (rec.get("result", "") + "\n".join(texts))[:2000]
        elif kind == "agent_message_chunk":
            self.agent_text.append((upd.get("content") or {}).get("text", ""))
        elif kind == "usage_update":
            self.usage = upd
        elif kind == "session_info_update":
            retry = (upd.get("_meta") or {}).get("opencode/retry")
            if retry:
                self.retry_info = retry
                self._log("[retry] %s" % json.dumps(retry, ensure_ascii=False))
        elif kind in ("user_message_chunk",):
            pass

    # ------------------------------------------------------------ api
    def initialize(self, timeout=60) -> dict:
        return self.request("initialize", {
            "protocolVersion": 1,
            "clientCapabilities": {},
            "clientInfo": {"name": "jobwatch-worker", "version": "0.1.0"},
        }, timeout=timeout)

    def new_session(self, mcp_servers, timeout=90) -> str:
        result = self.request("session/new", {
            "cwd": self.workspace,
            "mcpServers": mcp_servers,
        }, timeout=timeout)
        return result.get("sessionId") or ""

    def prompt(self, session_id, text, timeout=240) -> dict:
        return self.request("session/prompt", {
            "sessionId": session_id,
            "prompt": [{"type": "text", "text": text}],
        }, timeout=timeout)

    def request(self, method, params, timeout):
        self._id += 1
        rid = self._id
        ev = threading.Event()
        self._responses[rid] = [ev, None]
        self._write({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})
        if not ev.wait(timeout):
            raise AcpError(method, {"code": -32099, "message": "client timeout after %ss" % timeout,
                                    "data": {"errorName": "client.timeout"}})
        _, msg = self._responses.pop(rid)
        if "error" in msg:
            raise AcpError(method, msg["error"])
        return msg.get("result") or {}

    def delete_session(self, session_id, timeout=30):
        try:
            self.request("session/delete", {"sessionId": session_id}, timeout=timeout)
        except AcpError:
            pass

    def alive(self) -> bool:
        return self.proc.poll() is None

    def close(self):
        try:
            self.proc.stdin.close()
        except Exception:
            pass
        try:
            self.proc.wait(timeout=10)
        except Exception:
            self.proc.kill()
        if self._stderr not in (subprocess.DEVNULL, None):
            try:
                self._stderr.close()
            except Exception:
                pass


def mcp_server_spec(command: str, args, env: dict = None) -> dict:
    """Build the mcpServers entry for session/new (ACP EnvVariable[] list)."""
    return {"name": "jobwatch", "command": command, "args": list(args),
            "env": [{"name": k, "value": str(v)} for k, v in (env or {}).items()]}
