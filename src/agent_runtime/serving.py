"""Single-process, bounded HTTP reference server (stdlib, no model dependency)."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from dataclasses import asdict
import fcntl
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL

from .admission import BoundedExecutor, OverloadedError, AdmissionClosedError
from .core import Finish, ToolCall, _json
from .durable import DurableRuntime, TransactionalTool
from .security import Principal, SecurityPolicy, ToolRule
from .telemetry import run_report

_POLICY = "http-reference-v1"
_ROLES = frozenset({"submitter", "reviewer", "monitor"})
_TERMINAL = {"succeeded", "failed", "exhausted"}
_TOKEN = re.compile(r"[A-Za-z0-9_-]{32,256}\Z")
_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")


class APIError(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.code = status, code


def _strict_json(raw):
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError("duplicate object key")
            obj[key] = value
        return obj
    def invalid(_):
        raise ValueError("nonfinite JSON")
    return json.loads(raw, object_pairs_hook=unique, parse_constant=invalid)


class Credentials:
    """Operator-provisioned high-entropy bearer tokens; store digests in memory."""
    def __init__(self, entries):
        if not isinstance(entries, list) or not 1 <= len(entries) <= 100:
            raise ValueError("invalid credential list")
        self._keys = {}
        identities = set()
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) != {"token", "tenant", "subject", "roles"}:
                raise ValueError("invalid credential shape")
            token, roles = entry["token"], entry["roles"]
            if not isinstance(token, str) or not _TOKEN.fullmatch(token):
                raise ValueError("invalid bearer token format")
            if (not isinstance(roles, list) or not roles or
                    any(not isinstance(r, str) or r not in _ROLES for r in roles) or
                    len(set(roles)) != len(roles)):
                raise ValueError("invalid roles")
            principal = Principal(entry["tenant"], entry["subject"], frozenset(roles))
            identity = (principal.tenant, principal.subject)
            digest = hashlib.sha256(token.encode()).digest()
            if identity in identities or digest in self._keys:
                raise ValueError("duplicate identity or token")
            identities.add(identity)
            self._keys[digest] = principal

    @property
    def principals(self):
        return tuple(self._keys.values())

    def authenticate(self, header):
        if not isinstance(header, str) or not header.startswith("Bearer "):
            raise APIError(401, "UNAUTHENTICATED")
        token = header[7:]
        if not _TOKEN.fullmatch(token):
            raise APIError(401, "UNAUTHENTICATED")
        digest = hashlib.sha256(token.encode()).digest()
        found = None
        for expected, principal in self._keys.items():
            if hmac.compare_digest(expected, digest):
                found = principal
        if found is None:
            raise APIError(401, "UNAUTHENTICATED")
        return found


def _double(conn, key, value):
    return value * 2


def _credit(conn, key, tenant, amount):
    conn.execute("INSERT INTO api_credits VALUES (?,?,?)", (key, tenant, amount))
    return amount


def _policy(principal):
    def decide(view):
        if view.observations:
            observation = view.observations[-1]
            return Finish(observation.payload_json if observation.ok else "tool rejected")
        task = json.loads(view.task)
        if task["operation"] == "double":
            return ToolCall("double", {"value": task["value"]})
        return ToolCall("credit", {"tenant": principal.tenant, "amount": task["value"]})
    return decide


def _task(body):
    if (not isinstance(body, dict) or set(body) != {"operation", "value"} or
            body["operation"] not in ("double", "credit") or type(body["value"]) is not int or
            not 0 <= body["value"] <= 1000):
        raise APIError(400, "INVALID_TASK")
    return _json(body)


class RuntimeService:
    """One coordinator per local database. Owner binding is the durable config."""
    def __init__(self, database, credentials, *, workers=4, queue=8):
        self.database = str(Path(database).resolve())
        self.credentials = credentials
        self._lock = threading.Lock()
        self._active = set()
        self._http = Counter()
        self._outcomes = Counter()
        self._closed = False
        self._file = open(self.database + ".api.lock", "a")
        try:
            fcntl.flock(self._file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._runtimes = {}
            self._configs = {}
            for p in credentials.principals:
                if "submitter" not in p.roles:
                    continue
                security = SecurityPolicy(p, [
                    ToolRule("double", frozenset({"submitter"}), max_int=("value", 1000)),
                    ToolRule("credit", frozenset({"submitter"}), tenant_arg="tenant",
                             max_int=("amount", 1000), approver_roles=frozenset({"reviewer"}))])
                rt = DurableRuntime(self.database, [
                    TransactionalTool("double", {"value": int}, _double),
                    TransactionalTool("credit", {"tenant": str, "amount": int}, _credit)],
                    deployment_id=_POLICY, security=security, max_steps=3, max_tool_calls=1)
                self._runtimes[p] = rt
                self._configs[rt.config] = (p, rt)
            if not self._runtimes:
                raise ValueError("at least one submitter required")
            with closing(sqlite3.connect(self.database)) as conn, conn:
                conn.execute("CREATE TABLE IF NOT EXISTS api_credits (operation_key TEXT PRIMARY KEY, tenant TEXT NOT NULL, amount INTEGER NOT NULL)")
            self._pool = BoundedExecutor(workers, queue)
        except BaseException:
            self._file.close()
            raise

    def _binding(self, rid):
        with closing(sqlite3.connect(self.database, timeout=10)) as conn:
            row = conn.execute("SELECT config,policy_id FROM runs WHERE run_id=?", (rid,)).fetchone()
        if row is None or row[1] != _POLICY or row[0] not in self._configs:
            raise APIError(404, "NOT_FOUND")
        return self._configs[row[0]]

    def _owner(self, principal, rid):
        owner, rt = self._binding(rid)
        if owner != principal:
            raise APIError(404, "NOT_FOUND")
        return rt

    def _submit(self, rid, principal, rt, gate=None, persisted=None):
        # Caller holds _lock. The worker always clears the active run marker.
        if self._closed:
            raise APIError(503, "UNAVAILABLE")
        if rid in self._active:
            return False
        def run():
            try:
                if gate is not None:
                    gate.wait()
                    if not persisted[0]:
                        return
                result = rt.resume(rid, _policy(principal), policy_id=_POLICY)
                with self._lock:
                    self._outcomes[result.status.value] += 1
            finally:
                with self._lock:
                    self._active.discard(rid)
        self._active.add(rid)
        try:
            self._pool.submit(run)
        except (OverloadedError, AdmissionClosedError) as exc:
            self._active.discard(rid)
            raise APIError(503, "OVERLOADED") from exc
        return True

    def create(self, principal, body, key=None):
        if principal not in self._runtimes:
            raise APIError(403, "FORBIDDEN")
        task = _task(body)
        if key is not None and not _KEY.fullmatch(key):
            raise APIError(400, "INVALID_IDEMPOTENCY_KEY")
        rid = (str(uuid5(NAMESPACE_URL, _json([_POLICY, principal.tenant, principal.subject, key])))
               if key is not None else str(uuid4()))
        rt = self._runtimes[principal]
        with self._lock:
            if self._closed:
                raise APIError(503, "UNAVAILABLE")
            if key is not None:
                try:
                    self._binding(rid)
                except APIError as exc:
                    if exc.status != 404:
                        raise
                else:
                    try:
                        rt.start(task, policy_id=_POLICY, run_id=rid)
                    except ValueError as exc:
                        raise APIError(409, "IDEMPOTENCY_CONFLICT") from exc
                    return rid
            gate, persisted = threading.Event(), [False]
            self._submit(rid, principal, rt, gate, persisted)
            try:
                rt.start(task, policy_id=_POLICY, run_id=rid)
                persisted[0] = True
            except ValueError as exc:
                raise APIError(409, "IDEMPOTENCY_CONFLICT") from exc
            finally:
                gate.set()
        return rid

    def resume(self, principal, rid):
        rt = self._owner(principal, rid)
        with self._lock:
            if rt.inspect(rid).status.value in _TERMINAL:
                return False
            return self._submit(rid, principal, rt)

    def status(self, principal, rid):
        rt = self._owner(principal, rid)
        result = rt.inspect(rid)
        with self._lock:
            active = rid in self._active
        return {"run_id": rid, "status": result.status.value, "active": active,
                "steps": result.steps, "answer": result.answer, "error_code": result.error_code,
                "event_count": len(result.events)}

    def event_snapshot(self, principal, rid):
        result = self._owner(principal, rid).inspect(rid)
        return result.status.value, [
            {"sequence": e.sequence, "kind": e.kind, "step": e.step,
             "timestamp_ns": e.timestamp_ns, "duration_ns": e.duration_ns}
            for e in result.events]

    def telemetry(self, principal, rid):
        report = run_report(self._owner(principal, rid).inspect(rid))
        return {"metrics": report.metrics, "traces": report.traces}

    def _approval(self, principal, rid, *, review=False):
        owner, rt = self._binding(rid)
        req = rt.approval_request(rid)
        if req is None:
            raise APIError(404, "NOT_FOUND")
        can_review = rt.security.can_review(req["tool"], principal)
        if review and not can_review:
            raise APIError(404, "NOT_FOUND")
        if not review and principal != owner and not can_review:
            raise APIError(404, "NOT_FOUND")
        return rt, req

    def approval(self, principal, rid):
        _, req = self._approval(principal, rid)
        return {**{k: req[k] for k in ("approval_id", "tool", "digest", "expires", "state")},
                "arguments": json.loads(req["arguments_json"])}

    def review(self, principal, rid, body):
        if (not isinstance(body, dict) or set(body) != {"approval_id", "digest", "approve"}
                or not isinstance(body["approval_id"], str) or not isinstance(body["digest"], str)
                or type(body["approve"]) is not bool):
            raise APIError(400, "INVALID_REVIEW")
        rt, _ = self._approval(principal, rid, review=True)
        try:
            rt.review(rid, body["approval_id"], reviewer=principal,
                      digest=body["digest"], approve=body["approve"])
        except PermissionError as exc:
            raise APIError(409, "REVIEW_CONFLICT") from exc

    def ready(self):
        with self._lock:
            if self._closed:
                return False
        try:
            with closing(sqlite3.connect(self.database, timeout=1)) as conn:
                conn.execute("SELECT 1 FROM runs LIMIT 1").fetchone()
            return True
        except sqlite3.Error:
            return False

    def record_http(self, status):
        with self._lock:
            self._http[status] += 1

    def metrics(self, principal):
        if "monitor" not in principal.roles:
            raise APIError(403, "FORBIDDEN")
        with self._lock:
            return {"admission": asdict(self._pool.metrics()),
                    "http_responses": dict(self._http),
                    "execution_outcomes": dict(self._outcomes)}

    def prometheus(self, principal):
        snapshot = self.metrics(principal)
        counters = {"accepted", "rejected", "rejected_closed", "started", "completed",
                    "failed", "cancelled", "queue_wait_total_ns"}
        lines = []
        for key, value in sorted(snapshot["admission"].items()):
            if key == "queue_wait_total_ns":
                metric, value = "agent_admission_queue_wait_seconds_total", value / 1e9
            elif key == "queue_wait_max_ns":
                metric, value = "agent_admission_queue_wait_max_seconds", value / 1e9
            else:
                metric = "agent_admission_" + key + ("_total" if key in counters else "")
            lines += [f"# TYPE {metric} {'counter' if key in counters else 'gauge'}",
                      f"{metric} {value}"]
        lines.append("# TYPE agent_http_responses_total counter")
        lines.extend(f'agent_http_responses_total{{status="{code}"}} {n}'
                     for code, n in sorted(snapshot["http_responses"].items()))
        lines.append("# TYPE agent_execution_outcomes_total counter")
        lines.extend(f'agent_execution_outcomes_total{{status="{status}"}} {n}'
                     for status, n in sorted(snapshot["execution_outcomes"].items()))
        return "\n".join(lines) + "\n"

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._pool.shutdown()
        self._file.close()


class RuntimeHTTPServer(ThreadingHTTPServer):
    """Bound HTTP connection threads independently of execution admission."""
    daemon_threads = False
    allow_reuse_address = True

    def __init__(self, address, service, *, connections=16, streams=4, stream_seconds=10):
        if not 1 <= streams < connections or not 0 < stream_seconds <= 60:
            raise ValueError("invalid HTTP limits")
        self.service = service
        self.connection_slots = threading.BoundedSemaphore(connections)
        self.stream_slots = threading.BoundedSemaphore(streams)
        self.stream_seconds = stream_seconds
        super().__init__(address, Handler)

    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(5)
        return sock, addr

    def process_request(self, request, client_address):
        if not self.connection_slots.acquire(blocking=False):
            try:
                request.settimeout(0.1)
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\nRetry-After: 1\r\n\r\n")
            except OSError:
                pass
            self.service.record_http(503)
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.connection_slots.release()
            raise

    def handle_error(self, request, client_address):
        # Do not expose request-specific exception tracebacks.
        self.service.record_http(500)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connection_slots.release()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    server_version = "AgentRuntime/1.0"
    sys_version = ""
    max_body = 16384

    def log_message(self, *_):
        # Never log URLs, headers, payloads or credentials.
        pass

    def send_error(self, code, message=None, explain=None):
        self._reply(code, {"error": "INVALID_HTTP_REQUEST"})

    def _reply(self, status, payload, headers=None):
        return self._send(status, _json(payload).encode(), "application/json", headers)

    def _send(self, status, data, content_type, headers=None):
        self.server.service.record_http(status)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Connection", "close")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def _header(self, key):
        values = self.headers.get_all(key, [])
        if len(values) > 1:
            raise APIError(400, "DUPLICATE_HEADER")
        return values[0] if values else None

    def _body(self):
        if self._header("Transfer-Encoding") is not None:
            raise APIError(400, "UNSUPPORTED_TRANSFER_ENCODING")
        if (self._header("Content-Type") or "").split(";", 1)[0].strip().lower() != "application/json":
            raise APIError(415, "JSON_REQUIRED")
        length = self._header("Content-Length")
        if length is None or not re.fullmatch(r"[0-9]{1,8}", length):
            raise APIError(400, "INVALID_LENGTH")
        size = int(length)
        if not 0 < size <= self.max_body:
            raise APIError(413, "BODY_LIMIT")
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise APIError(400, "TRUNCATED_BODY")
        try:
            return _strict_json(raw.decode("utf-8"))
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise APIError(400, "INVALID_JSON") from exc

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def _dispatch(self, method):
        try:
            self._route(method)
        except APIError as exc:
            headers = ({"WWW-Authenticate": "Bearer"} if exc.status == 401 else
                       {"Retry-After": "1"} if exc.status == 503 else None)
            self._reply(exc.status, {"error": exc.code}, headers)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass
        except Exception:
            self._reply(500, {"error": "INTERNAL_ERROR"})

    def _route(self, method):
        service = self.server.service
        try:
            parsed = urlsplit(self.path)
        except ValueError:
            raise APIError(400, "INVALID_PATH") from None
        if parsed.scheme or parsed.netloc or parsed.fragment:
            raise APIError(400, "INVALID_PATH")
        path = parsed.path
        if method == "GET" and path in ("/healthz", "/readyz"):
            ready = path == "/healthz" or service.ready()
            return self._reply(200 if ready else 503, {"status": "ok" if ready else "unavailable"})
        principal = service.credentials.authenticate(self._header("Authorization"))
        if method == "GET" and path == "/metrics":
            return self._reply(200, service.metrics(principal))
        if method == "GET" and path == "/metrics/prometheus":
            return self._send(200, service.prometheus(principal).encode(), "text/plain; version=0.0.4; charset=utf-8")
        if method == "POST" and path == "/v1/runs":
            rid = service.create(principal, self._body(), self._header("Idempotency-Key"))
            return self._reply(202, {"run_id": rid}, {"Location": "/v1/runs/"+rid})
        parts = path.split("/")
        if len(parts) not in (4, 5) or parts[:3] != ["", "v1", "runs"]:
            raise APIError(404, "NOT_FOUND")
        try:
            rid = str(UUID(parts[3]))
            if rid != parts[3]:
                raise ValueError()
        except ValueError:
            raise APIError(404, "NOT_FOUND") from None
        action = parts[4] if len(parts) == 5 else ""
        if method == "GET" and action == "":
            return self._reply(200, service.status(principal, rid))
        if method == "POST" and action == "resume":
            # No body; no client-provided identity or policy.
            service.resume(principal, rid)
            return self._reply(202, {"run_id": rid})
        if method == "GET" and action == "approval":
            return self._reply(200, service.approval(principal, rid))
        if method == "POST" and action == "approval":
            service.review(principal, rid, self._body())
            return self._reply(200, {"status": "reviewed"})
        if method == "GET" and action == "telemetry":
            return self._reply(200, service.telemetry(principal, rid))
        if method == "GET" and action == "events":
            query = parse_qs(parsed.query, keep_blank_values=True)
            header = self._header("Last-Event-ID")
            if set(query) - {"after"} or ("after" in query and (len(query["after"]) != 1 or header is not None)):
                raise APIError(400, "INVALID_CURSOR")
            cursor = query.get("after", [header if header is not None else "-1"])[0]
            if not re.fullmatch(r"-1|[0-9]{1,12}", cursor):
                raise APIError(400, "INVALID_CURSOR")
            return self._stream(principal, rid, int(cursor))
        raise APIError(404, "NOT_FOUND")

    def _stream(self, principal, rid, cursor):
        service = self.server.service
        status, events = service.event_snapshot(principal, rid)
        if cursor >= len(events):
            raise APIError(400, "INVALID_CURSOR")
        if not self.server.stream_slots.acquire(blocking=False):
            raise APIError(503, "STREAM_LIMIT")
        try:
            service.record_http(200)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            deadline = time.monotonic() + self.server.stream_seconds
            while True:
                for event in events:
                    if event["sequence"] > cursor:
                        cursor = event["sequence"]
                        self.wfile.write(f"id: {cursor}\nevent: execution\ndata: {_json(event)}\n\n".encode())
                self.wfile.write(f"event: status\ndata: {_json({'status': status})}\n\n".encode())
                self.wfile.flush()
                if status != "running" or time.monotonic() >= deadline:
                    break
                time.sleep(0.1)
                status, events = service.event_snapshot(principal, rid)
        except Exception:
            # Headers already sent: close; client reconnects with last event ID.
            pass
        finally:
            self.server.stream_slots.release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="agent-runtime.sqlite")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--queue", type=int, default=8)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        credentials = Credentials(_strict_json(os.environ.get("AGENT_RUNTIME_AUTH", "")))
    except (ValueError, TypeError, RecursionError):
        parser.error("set AGENT_RUNTIME_AUTH to a valid credential JSON array")
    service = RuntimeService(args.database, credentials, workers=args.workers, queue=args.queue)
    try:
        server = RuntimeHTTPServer((args.host, args.port), service)
        def stop(*_):
            threading.Thread(target=server.shutdown, daemon=True).start()
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        with server:
            server.serve_forever()
    finally:
        service.close()


if __name__ == "__main__":
    main()
