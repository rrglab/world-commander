"""Goal-driven, read-only observability over World Commander persisted jobs.

This module grants no machine authority and never executes a tool directly.
"""
from __future__ import annotations

import fcntl
import html
import json
import os
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import universal


@dataclass(frozen=True)
class StepVerdict:
    status: str
    evidence: str | None = None
    reason: str | None = None


class GoalWorker:
    """One bounded iteration. The supplied executor must enforce its own authority."""

    def __init__(self, executor, verifier):
        self.executor = executor
        self.verifier = verifier

    def __call__(self, job):
        result = self.executor(job)
        if job.state in universal.TERMINAL_JOB_STATES - {"DONE"}:
            return
        verdict = self.verifier(job, result)
        if job.state in universal.TERMINAL_JOB_STATES - {"DONE"}:
            return
        if not isinstance(verdict, StepVerdict):
            raise TypeError("verifier must return StepVerdict")
        if verdict.status == "CONTINUE":
            job.transition("REPLANNING", "goal_incomplete", reason=verdict.reason)
        elif verdict.status == "COMPLETE" and verdict.evidence:
            job.transition("DONE", "goal_verified", evidence=verdict.evidence,
                           verification_basis=("separate_completion_check_reported"
                                               if verdict.evidence.startswith("completion-proof-sha256:")
                                               else "verifier_reported"),
                           criteria_present=bool(getattr(getattr(job, "spec", None), "verification_criteria", ())))
        elif verdict.status == "NEEDS_YOU":
            job.transition("AUTHORITY_REQUIRED", "human_attention", reason=verdict.reason)
        elif verdict.status == "UNKNOWN_EFFECT":
            job.transition("UNKNOWN_EFFECT", "effect_unresolved", reason=verdict.reason)
        else:
            # A positive exit code or unsupported verifier verdict cannot finish a goal.
            job.transition("REPLANNING", "verification_incomplete", reason=verdict.reason)


class JobJournal:
    """Append-only observational projection, not an execution receipt or authority."""

    def __init__(self, store: universal.DiskJobStore, path: Path):
        self.store = store
        self.path = Path(path)

    def sync(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        appended = 0
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a+", encoding="utf-8") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            try:
                stream.seek(0)
                seen = set()
                for line in stream:
                    try:
                        row = json.loads(line)
                        seen.add((row["job_id"], row["index"]))
                    except (ValueError, KeyError, TypeError):
                        raise ValueError("corrupt journal; cannot safely append")
                stream.seek(0, 2)
                for job_id in self.store.list_ids():
                    job = self.store.get(job_id)
                    for index, event in enumerate(job.events):
                        key = (job_id, index)
                        if key in seen:
                            continue
                        row = {"job_id": job_id, "index": index, "event": event}
                        stream.write(json.dumps(row, sort_keys=True) + "\n")
                        seen.add(key)
                        appended += 1
                stream.flush()
                os.fsync(stream.fileno())
            finally:
                fcntl.flock(stream, fcntl.LOCK_UN)
        return appended


def attention(state):
    if state == "AUTHORITY_REQUIRED":
        return "needs-you"
    if state in {"UNKNOWN_EFFECT", "BLOCKED", "FAILED", "BUDGET_EXHAUSTED", "DEADLINE"}:
        return "investigate"
    if state == "DONE":
        return "done"
    return "working"


def job_rows(store):
    rows = []
    for job_id in store.list_ids():
        job = store.get(job_id)
        rows.append({
            "job_id": job_id,
            "objective": job.spec.objective,
            "state": job.state,
            "attention": attention(job.state),
            "iteration": job.iteration,
            "max_iterations": job.max_iterations,
            "last_event": job.events[-1]["event"] if job.events else None,
        })
    return rows


def dashboard_html(rows):
    items = []
    for row in sorted(rows, key=lambda r: (r["attention"] not in ("needs-you", "investigate"), r["job_id"])):
        cells = (row["attention"], row["job_id"], row["objective"], row["state"],
                 str(row["iteration"]) + "/" + str(row["max_iterations"]), row["last_event"] or "")
        items.append("<tr>" + "".join("<td>" + html.escape(str(value)) + "</td>" for value in cells) + "</tr>")
    return ("<!doctype html><html lang='en'><meta charset='utf-8'>"
            "<meta http-equiv='refresh' content='10'><title>World Commander Jobs</title>"
            "<style>body{font:16px system-ui;margin:2rem;background:#121921;color:#e9f1f8}"
            "table{border-collapse:collapse;width:100%}td,th{padding:.7rem;border-bottom:1px solid #465361;text-align:left}"
            "th{color:#9ad4f2}</style><h1>World Commander · Jobs</h1>"
            "<p>Read-only status. Journal events are observations, not authorization.</p>"
            "<table><tr><th>Attention</th><th>Job</th><th>Objective</th><th>State</th>"
            "<th>Iteration</th><th>Last event</th></tr>" + "".join(items) + "</table></html>")


