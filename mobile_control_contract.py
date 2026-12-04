"""Untrusted mobile control input boundary for World Commander.

Mobile messages are intents only. This module intentionally never performs
machine effects, approves mandates, authenticates users, or opens transports.
Callers MUST authenticate the paired device and dispatch privileged intents
through the governed World Commander effect path (REHT permit -> Gateway -> adapter).
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any
from uuid import UUID

MAX_FRAME_BYTES = 16_384
MAX_TEXT_CHARS = 4_096
READ_ONLY = frozenset({"workers.list", "sessions.list", "sessions.status", "events.list"})
PRIVILEGED = frozenset({"sessions.message", "approvals.respond", "sessions.create"})
ALLOWED = READ_ONLY | PRIVILEGED


class InvalidMobileIntent(ValueError):
    pass


@dataclass(frozen=True)
class MobileIntent:
    message_id: str
    action: str
    worker: str | None
    session_id: str | None
    payload: dict[str, Any]
    requires_authorization: bool


def parse_mobile_intent(raw: bytes) -> MobileIntent:
    """Validate a decrypted mobile application frame, not its authenticity.

    Strictly deny unknown action types and unknown top-level keys. No command,
    filesystem path, repository ownership or credentials are accepted here.
    """
    if not isinstance(raw, bytes) or len(raw) > MAX_FRAME_BYTES:
        raise InvalidMobileIntent("invalid frame size")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError) as exc:
        raise InvalidMobileIntent("invalid JSON") from exc
    if not isinstance(obj, dict) or set(obj) - {"id", "action", "worker", "session_id", "payload"}:
        raise InvalidMobileIntent("invalid envelope")
    action = obj.get("action")
    if not isinstance(action, str) or action not in ALLOWED:
        raise InvalidMobileIntent("unsupported action")
    mid = obj.get("id")
    try:
        if not isinstance(mid, str) or str(UUID(mid)) != mid:
            raise ValueError("noncanonical UUID")
    except ValueError as exc:
        raise InvalidMobileIntent("invalid message ID") from exc
    worker = obj.get("worker")
    session = obj.get("session_id")
    if worker is not None and (not isinstance(worker, str) or not worker.isidentifier() or len(worker) > 64):
        raise InvalidMobileIntent("invalid worker")
    if session is not None and (not isinstance(session, str) or len(session) > 128 or not session.isascii()):
        raise InvalidMobileIntent("invalid session")
    payload = obj.get("payload", {})
    if not isinstance(payload, dict):
        raise InvalidMobileIntent("invalid payload")
    if action in {"sessions.message", "approvals.respond", "sessions.create"} and not worker:
        raise InvalidMobileIntent("missing worker")
    if action in {"sessions.message", "approvals.respond", "sessions.status"} and not session:
        raise InvalidMobileIntent("missing session")
    allowed_payloads = {
        "workers.list": set(),
        "sessions.list": set(),
        "sessions.status": set(),
        "events.list": {"cursor"},
        "sessions.message": {"text"},
        "approvals.respond": {"request_id", "decision"},
        "sessions.create": {"workspace_id"},
    }
    if set(payload) - allowed_payloads[action]:
        raise InvalidMobileIntent("unknown payload field")
    if action == "sessions.message":
        text = payload.get("text")
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_CHARS:
            raise InvalidMobileIntent("invalid message text")
    if action == "approvals.respond":
        if payload.get("decision") not in ("approve", "deny"):
            raise InvalidMobileIntent("invalid approval decision")
        request_id = payload.get("request_id")
        if not isinstance(request_id, str) or not (1 <= len(request_id) <= 128):
            raise InvalidMobileIntent("invalid request ID")
    if action == "sessions.create":
        ws = payload.get("workspace_id")
        if not isinstance(ws, str) or not (1 <= len(ws) <= 128):
            raise InvalidMobileIntent("invalid workspace ID")
    if action == "events.list":
        cursor = payload.get("cursor")
        if cursor is not None and (not isinstance(cursor, str) or len(cursor) > 128):
            raise InvalidMobileIntent("invalid cursor")
    return MobileIntent(mid, action, worker, session, payload, action in PRIVILEGED)
