# World Commander — persistent job toolkit

Local durable job snapshots, bounded scheduling, restart recovery, explicit context resolution, verifier callbacks and observational receipts. Mobile intent parsing validates input but does not execute it.

This public extract is not the private distributed runtime. Worker callbacks must independently enforce authority. A DONE state does not prove an independently verified outcome. Unknown effects stop automatic re-execution. No live worker, network listener or production credentials are included.

## Start here

Requires Git and Python 3.11+ on Unix. No credentials or worker service.

```sh
git clone https://github.com/rrglab/world-commander.git
cd world-commander
python3 -m venv .venv
. .venv/bin/activate
python -m pip install pytest
python -m pytest -q
```

The scheduler resolves submitted context references before each worker iteration.
Supply `context_resolver` to `JobScheduler`; unresolved references leave the job
undispatched. Workers receive the resolved values in `job.resolved_contexts`
(in memory only). Resume and event append operations do not replace a claimed
snapshot: resume returns `BUSY`, and append raises a retryable busy error.
A persisted EXECUTING state, worker exception or missing worker outcome is
held as UNKNOWN_EFFECT for reconciliation, not automatically replayed.

Tests include runnable synthetic jobs. AI agents: start with [AGENTS.md](AGENTS.md). [RSAL 1.0](LICENSE), source-available.

## Intelligence Yield — subscription-aware continuation

Use available AI subscription capacity across qualified models, instead of
starting over when one quota is exhausted.

- Group models by their actual shared quota pool (including multiple windows).
- Rank eligible models by measured task acceptance and scarce quota consumption.
- Compare subscription portfolios against measured monthly demand and budget.
- Persist job objective, minimum quality and portable checkpoints in SQLite.
- On a confirmed usage limit, defer the exhausted pool; the next scheduler tick
  can continue with a different qualified pool. Resume the original pool after
  a known reset and fresh observation. Unknown reset requires reconciliation.
- Never replay unresolved effects or count a provider's completion claim as
  independent verification.

`intelligence_yield.py` is a dependency-free Python 3.11+ toolkit, not a model
proxy. It exposes `rank`, `recommend_stack`, `Continuation`,
`antigravity_pools` (supported `agy usage --json` output), and `codex_pool`
(sanitized Codex usage observations supplied by the caller).

Example (synthetic capacity and adapter, no network access):

```python
from intelligence_yield import Continuation, Pool, Window, Route

now = 1000
pools = {
    "a": Pool("a", now, (Window(.8, 2000),), True),
    "b": Pool("b", now, (Window(.5, 2000),), True),
}
routes = [
    Route("model-a", "a", "code", .9, (.1,), True, "demo"),
    Route("model-b", "b", "code", .9, (.1,), True, "demo"),
]
runner = Continuation("demo.sqlite")
runner.submit("job-1", "Complete artifact", {"step": 0},
              task="code", minimum_acceptance=.8)

def execute(route, objective, checkpoint):
    if route.pool_id == "a":
        return {"status": "usage_limit", "safe_to_resume": True,
                "checkpoint": {"step": 1}, "retry_at": 2000}
    return {"status": "complete", "artifact": checkpoint}

def verify(objective, result):
    return result["artifact"] == {"step": 1}

for tick in (1000, 1001):
    print(runner.step("job-1", "code", .8, routes, pools, tick, execute, verify))
runner.close()
```

The example illustrates continuation only; its verifier and quota numbers are
fixtures. In production, supply measured acceptance, trusted fresh observations,
explicit included-only billing confirmation, and authorized executor/verifier
callbacks. Persist checkpoint artifacts outside the repository; serialize dispatch
per shared quota pool or supply an external reservation mechanism. The toolkit
does not purchase subscriptions, create accounts, bypass quotas, verify billing
or grant execution authority. A crashed RUNNING job requires external effect
reconciliation; an unknown reset is deliberately not retried automatically.
The subscription optimizer expects independent capacity allocations, not
advertised tokens or overlapping quota pools.

Inspired by [Sleepytoken](https://github.com/erkamyaman/sleepytoken).
Implementation is separate; prospective rights-controlled additions follow RSAL, while earlier MIT grants remain valid.

### Live subscription text adapter

`subscription_runner.py` connects the durable Continuation engine to
[JevRouter subscription ranking](https://github.com/rrglab/jevrouter) and
explicit model selections via the Antigravity or Codex CLI. Supply a trusted,
caller-approved **public-text** contract with independent exact expected outputs,
measured task-fit benchmarks and quota estimates, and a fresh normalized
JevRouter pool snapshot. Call `tick` with a persistent SQLite path and the local
JevRouter executable argv. Each tick advances one verified step; previously
verified outputs and usage receipts survive process restarts and pool changes.
The Codex path requires a caller-supplied fresh subscription entitlement probe.

Antigravity commands set `useG1Credits=false` and the account model provider
for the session, explicitly choose the model, and deny command, file, URL and
MCP tools. See the [CLI quota docs](https://antigravity.google/docs/cli/commands/usage/)
and [settings](https://antigravity.google/docs/cli-settings/).
A depleted pool is not invoked. A failed turn with unresolved effects is held,
not automatically replayed. The adapter is not an OS sandbox, cannot authorize
private-data egress, and does not yet support arbitrary workspace-write jobs.
The undersampled `adapter_canary` task class is for operational testing only,
not evidence of general model quality or subscription economics.

## Licensing (prospective)
[RSAL 1.0](LICENSE): up to two commercial human users free; from the third a commercial license is required. AI agents do not count. Prior MIT grants remain valid. [Paid subscriptions](https://github.com/rrglab/rrglab/blob/main/COMMERCIAL-SUBSCRIPTION-POLICY.txt).
