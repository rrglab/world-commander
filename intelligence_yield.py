"""Quota-aware, provider-neutral continuation for authorized local jobs.

Advisory routing, not authority. Providers retain their own limits and terms.
No credential access, billing changes, inference calls or shell execution.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import math
import sqlite3
from itertools import combinations


def fraction(value):
    return type(value) in (int, float) and 0 <= value <= 1


@dataclass(frozen=True)
class Window:
    remaining: float
    reset_at: float | None

    def valid(self, now):
        return fraction(self.remaining) and (
            (self.reset_at is None and self.remaining == 1)
            or (type(self.reset_at) in (int, float) and math.isfinite(self.reset_at)
                and self.reset_at > now))


@dataclass(frozen=True)
class Pool:
    pool_id: str
    observed_at: float
    windows: tuple[Window, ...]
    included_only: bool

    def available(self, now, cost, max_age=300):
        return (self.included_only is True and type(self.observed_at) in (int, float)
                and 0 <= now - self.observed_at <= max_age
                and bool(self.windows) and len(self.windows) == len(cost)
                and all(w.valid(now) and fraction(c) and 0 < c <= w.remaining
                        for w, c in zip(self.windows, cost)))


@dataclass(frozen=True)
class Route:
    route_id: str
    pool_id: str
    task: str
    acceptance: float
    quota_cost: tuple[float, ...]
    approved: bool
    evidence: str


def rank(task, minimum_acceptance, routes, pools, now, excluded=()):
    """Rank eligible routes; shared pools are never counted as independent."""
    if not fraction(minimum_acceptance) or minimum_acceptance <= 0:
        raise ValueError("invalid acceptance threshold")
    candidates = []
    for route in routes:
        pool = pools.get(route.pool_id)
        if (route.approved is not True or route.task != task or not route.evidence
                or not fraction(route.acceptance) or route.acceptance < minimum_acceptance
                or route.pool_id in excluded or not pool
                or pool.pool_id != route.pool_id
                or not pool.available(now, route.quota_cost)):
            continue
        # Compare scarcity-adjusted quota consumption, not raw token totals.
        scarcity = max(c / w.remaining for w, c in zip(pool.windows, route.quota_cost))
        candidates.append((scarcity / route.acceptance, -route.acceptance, route.route_id, route))
    return [x[3] for x in sorted(candidates, key=lambda x: x[:3])]


def _timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timezone required")
    return dt.timestamp()


def codex_pool(snapshot, now):
    """Accept a sanitized local Codex account/rate-limit observation only."""
    try:
        if (snapshot["provider"] != "openai_codex" or snapshot["eligible"] is not True
                or snapshot["reason"] != "observed_subscription_headroom"):
            return None
        pool = Pool("codex", snapshot["observed_at"], tuple(
            Window(snapshot["windows"][name]["left_percent"] / 100,
                   snapshot["windows"][name]["resets_at"])
            for name in ("primary", "secondary")), True)
        return pool if all(w.valid(now) for w in pool.windows) and 0 <= now-pool.observed_at <= 300 else None
    except (TypeError, ValueError, KeyError, OverflowError):
        return None


def antigravity_pools(payload, now, *, included_only=False):
    """Parse supported CLI usage JSON. Billing must be separately verified."""
    if not isinstance(payload, dict) or payload.get("status") != "SUCCESS":
        return {}
    command = payload.get("command", {})
    if not isinstance(command, dict) or command.get("name") != "usage":
        return {}
    result = {}
    data = command.get("data")
    if not isinstance(data, dict) or not isinstance(data.get("groups"), list):
        return {}
    for group in data["groups"]:
        try:
            if not isinstance(group["name"], str) or not group["name"]:
                return {}
            buckets = {b.get("window"): b for b in group["buckets"]}
            if set(buckets) != {"5h", "weekly"} or len(group["buckets"]) != 2:
                continue
            windows = []
            for key in ("5h", "weekly"):
                b = buckets[key]
                reset = b.get("reset_time")
                windows.append(Window(b["remaining_fraction"],
                                      _timestamp(reset)
                                      if reset else None))
            pool_id = "agy:" + group["name"]
            if pool_id in result or not all(w.valid(now) for w in windows):
                return {}
            result[pool_id] = Pool(pool_id, now, tuple(windows), included_only)
        except (TypeError, ValueError, KeyError, AttributeError):
            continue
    return result


@dataclass(frozen=True)
class Offer:
    """Independent, measured incremental accepted-task capacity per month."""
    offer_id: str
    monthly_cost: float
    capacity: dict[str, float]
    evidence: str


def recommend_stack(demand, offers, budget, *, max_offers=None):
    """Exact small-portfolio search; capacities must be non-overlapping allocations.

    Return the cheapest feasible stack, otherwise explicitly report unmet demand.
    Unknown pricing or capacity is not treated as free or unlimited.
    """
    def number(x):
        return type(x) in (int, float) and math.isfinite(x) and x >= 0
    if not number(budget) or not demand or not all(number(x) for x in demand.values()):
        raise ValueError("invalid budget or demand")
    eligible = [o for o in offers if o.evidence and number(o.monthly_cost)
                and all(number(x) for x in o.capacity.values())]
    if len({o.offer_id for o in eligible}) != len(eligible):
        raise ValueError("duplicate offer")
    best = None
    for n in range(len(eligible) + 1):
        if max_offers is not None and n > max_offers:
            break
        for selected in combinations(eligible, n):
            cost = sum(o.monthly_cost for o in selected)
            if cost > budget:
                continue
            unmet = {t: max(0, d - sum(o.capacity.get(t, 0) for o in selected))
                     for t, d in demand.items()}
            score = (sum(unmet[t] / d for t, d in demand.items() if d > 0), cost, n,
                     tuple(sorted(o.offer_id for o in selected)))
            if best is None or score < best[0]:
                best = (score, {"offers": list(score[3]), "monthly_cost": cost,
                                "unmet": unmet, "complete": not any(unmet.values())})
    return best[1]


class Continuation:
    """Durable single-job state machine.

    Caller supplies authorized adapters and freshly observed quota pools. An
    adapter may report usage_limit only with confirmed absence of unresolved
    external effects and a durable, portable checkpoint. No blind replay.
    """

    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS continuation
            (id TEXT PRIMARY KEY, objective TEXT NOT NULL, state TEXT NOT NULL,
             checkpoint TEXT NOT NULL, exhausted TEXT NOT NULL,
             task TEXT NOT NULL, minimum REAL NOT NULL)""")
        self.db.commit()

    def close(self):
        self.db.close()

    def submit(self, job_id, objective, checkpoint, *, task, minimum_acceptance):
        if not job_id or not objective or not task or not fraction(minimum_acceptance) or minimum_acceptance <= 0:
            raise ValueError("job id and objective required")
        with self.db:
            self.db.execute("INSERT INTO continuation VALUES (?,?,'READY',?,'{}',?,?)",
                            (job_id, objective, json.dumps(checkpoint, allow_nan=False), task, minimum_acceptance))

    def read(self, job_id):
        row = self.db.execute("SELECT objective,state,checkpoint,exhausted,task,minimum FROM continuation WHERE id=?",
                              (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        return dict(objective=row[0], state=row[1], checkpoint=json.loads(row[2]),
                    exhausted=json.loads(row[3]), task=row[4], minimum_acceptance=row[5])

    def step(self, job_id, task, minimum_acceptance, routes, pools, now, execute, verify):
        # Claim atomically before calling an external adapter. After a crash a
        # RUNNING record must be reconciled, never replayed automatically.
        self.db.execute("BEGIN IMMEDIATE")
        try:
            current = self.read(job_id)
            if current["task"] != task or current["minimum_acceptance"] != minimum_acceptance:
                raise ValueError("mission routing requirements changed")
            if current["state"] not in ("READY", "WAITING_QUOTA"):
                self.db.commit()
                return current
            exhausted = current["exhausted"]
            blocked = {p for p, until in exhausted.items()
                       if until is None or now < until or p not in pools
                       or pools[p].observed_at < until}
            candidates = rank(task, minimum_acceptance, routes, pools, now, blocked)
            if not candidates:
                self.db.execute("UPDATE continuation SET state='WAITING_QUOTA' WHERE id=?", (job_id,))
                self.db.commit()
                return self.read(job_id)
            route = candidates[0]
            self.db.execute("UPDATE continuation SET state='RUNNING' WHERE id=?", (job_id,))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        try:
            result = execute(route, current["objective"], current["checkpoint"])
            if not isinstance(result, dict):
                raise ValueError("invalid adapter result")
            status = result.get("status")
            checkpoint = current["checkpoint"]
            state = "UNKNOWN_EFFECT"
            if (status in ("usage_limit", "continue") and result.get("safe_to_resume") is True
                    and "checkpoint" in result):
                checkpoint = result["checkpoint"]
                state = "READY"
                if status == "usage_limit":
                    reset = result.get("retry_at")
                    exhausted[route.pool_id] = (reset if type(reset) in (int,float)
                                                and math.isfinite(reset) and reset > now else None)
            elif status == "complete" and verify(current["objective"], result) is True:
                checkpoint = {"previous": checkpoint, "verified_result": result}
                state = "VERIFIED"
            encoded = json.dumps(checkpoint, allow_nan=False)
            with self.db:
                self.db.execute("UPDATE continuation SET state=?,checkpoint=?,exhausted=? WHERE id=?",
                                (state, encoded, json.dumps(exhausted), job_id))
        except Exception:
            with self.db:
                self.db.execute("UPDATE continuation SET state='UNKNOWN_EFFECT' WHERE id=?", (job_id,))
        return self.read(job_id)
