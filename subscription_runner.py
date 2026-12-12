"""Live, included-quota-only text adapter for the existing Continuation engine.

Use only with caller-approved PUBLIC text and deterministic verification. This
does not grant authority, handle private worktrees, or act as an OS sandbox.
Quota observations and model-fit evidence remain separate.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from intelligence_yield import Continuation, Pool, Route, Window, antigravity_pools, fraction

AGY_GEMINI = "agy:Gemini Models"
AGY_PARTNER = "agy:Claude and GPT models"
AGY_SETTINGS = {
    "useG1Credits": False, "modelProvider": "", "allowNonWorkspaceAccess": False,
    "permissions": {"deny": ["command(*)", "read_file(*)", "write_file(*)",
                            "read_url(*)", "mcp(*)"]},
}
AGY_MODELS = {
    **{f"gemini-4-{family}-{effort}": AGY_GEMINI
       for family in ("hydrogen", "neon", "carbon") for effort in ("low", "medium", "high")},
    **{f"claude-{family}-5-5-{effort}": AGY_PARTNER
       for family in ("sonnet", "opus") for effort in ("low", "medium", "high")},
}
KEY_NAMES = ("GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS",
             "OPENAI_API_KEY", "CODEX_API_KEY", "OPENAI_BASE_URL")
WINDOWS = ("5h", "weekly")


def clean_env():
    return {k:v for k,v in os.environ.items() if k not in KEY_NAMES}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                      allow_nan=False).encode()).hexdigest()


def model_pool(model):
    if not isinstance(model,str):
        return None
    if model in AGY_MODELS:
        return AGY_MODELS[model]
    if re.fullmatch(r"gpt-[0-9][a-z0-9.\-]*", model):
        return "codex"
    return None


def contract_id(contract):
    if not isinstance(contract,dict) or contract.get("approved") is not True or contract.get("data_class") != "public":
        raise ValueError("explicit public-text execution approval required")
    if not isinstance(contract.get("objective"), str) or not contract["objective"].strip():
        raise ValueError("objective required")
    steps = contract.get("steps")
    if (not isinstance(steps,list) or not steps or not all(
            isinstance(s,dict) and set(s)=={"prompt","expected"}
            and isinstance(s["prompt"],str) and s["prompt"].strip()
            and isinstance(s["expected"],str) and s["expected"].strip() for s in steps)):
        raise ValueError("each step needs a public prompt and exact independent expected result")
    task = contract.get("task")
    if not isinstance(task,dict) or not isinstance(task.get("taskClass"),str):
        raise ValueError("task class required")
    if not fraction(task.get("minimumQuality")) or task["minimumQuality"] <= 0:
        raise ValueError("minimum quality required")
    # Only the explicitly labelled live canary may use an undersampled benchmark.
    samples = contract.get("minimumSamples",30)
    if type(samples) is not int or samples < (1 if task["taskClass"]=="adapter_canary" else 30):
        raise ValueError("insufficient benchmark sample floor")
    routes = contract.get("routes")
    if (not isinstance(routes,list) or not routes or
        not all(isinstance(r,dict) and isinstance(r.get("routeId"),str)
                and r.get("approved") is True and isinstance(r.get("modelId"),str)
                and model_pool(r["modelId"]) == r.get("poolId") and r.get("poolId")
                for r in routes) or len({r["routeId"] for r in routes}) != len(routes)):
        raise ValueError("route-to-quota binding not approved or unsupported")
    return digest(contract)


def session_pools(snapshot):
    """Mark only the guarded CLI execution path as included-only, not billing telemetry."""
    if snapshot.get("schema") != "jevrouter.subscription-pools.v1" or snapshot.get("authority") != "none":
        raise ValueError("invalid quota observation")
    pools = []
    for p in snapshot.get("pools",[]):
        if not isinstance(p,dict):
            continue
        if p.get("poolId") in (AGY_GEMINI,AGY_PARTNER) and p.get("evidence")=="agy usage --json":
            p = {**p,"includedOnly":True,
                 "evidence":"agy account quota; execution enforces useG1Credits=false, modelProvider=account"}
        elif p.get("poolId") != "codex" or p.get("includedOnly") is not True:
            continue
        pools.append(p)
    return pools


def choose_routes(contract,snapshot,excluded,router_command,now,*,runner=subprocess.run):
    pools=session_pools(snapshot)
    request={k:contract[k] for k in ("task","benchmarks","routes")}
    request.update(pools=pools,now=now,excludedPools=sorted(excluded),
                   minimumSamples=contract.get("minimumSamples",30))
    with tempfile.TemporaryDirectory(prefix="subscription-rank-") as tmp:
        path=Path(tmp)/"request.json"; path.write_text(json.dumps(request,allow_nan=False))
        p=runner([*router_command,"subscription","rank","--input",str(path)],
                 capture_output=True,text=True,timeout=15,check=False)
        result=json.loads(p.stdout)
        if p.returncode not in (0,2) or result.get("authority")!="analysis_only":
            raise ValueError("router decision invalid")
        if result.get("status")!="candidate":
            return [],{}
        lookup={r["routeId"]:r for r in contract["routes"]}
        by_pool={p["poolId"]:p for p in pools}
        routes=[]; wc_pools={}
        for c in result["candidates"]:
            r=lookup[c["routeId"]]
            if c["poolId"]!=r["poolId"] or c["modelId"]!=r["modelId"]:
                raise ValueError("router changed route identity")
            pool=by_pool[r["poolId"]]
            wc_pools[r["poolId"]]=Pool(pool["poolId"],pool["observedAt"],
                tuple(Window(pool["windows"][k]["remaining"],pool["windows"][k]["resetAt"])
                      for k in WINDOWS),pool["includedOnly"])
            routes.append(Route(r["routeId"],r["poolId"],contract["task"]["taskClass"],
                c["acceptance"],tuple(r["quotaCost"][k] for k in WINDOWS),True,c["evidenceId"]))
        return routes,wc_pools


def observe_agy(*,runner=subprocess.run,clock=time.time):
    # A failed read-only quota probe is missing evidence, not depletion.
    # Keep independent provider routes available; never infer quota or retry work.
    try:
        p=runner(["agy","--settings",json.dumps(AGY_SETTINGS),"usage","--json"],
                 env=clean_env(),capture_output=True,text=True,timeout=25,check=False)
    except (subprocess.TimeoutExpired, OSError):
        return {}
    if p.returncode:
        return {}
    try:
        return antigravity_pools(json.loads(p.stdout),clock(),included_only=True)
    except (ValueError,TypeError):
        return {}


def invoke_text(model,prompt,route,*,runner=subprocess.run,clock=time.time,codex_probe=None):
    """Real CLI invocation. Unknown provider failures remain UNKNOWN_EFFECT."""
    if model_pool(model)!=route.pool_id:
        raise ValueError("model/pool mismatch")
    if route.pool_id== "codex":
        if codex_probe is None:
            return {"status":"unknown_effect","reason":"fresh_codex_probe_required"}
        pool=codex_probe()
        cmd=["codex","exec","--json","--ephemeral","--sandbox","read-only",
             "--skip-git-repo-check","--model",model,"--config",'model_provider="openai"',
             "--disable","code_mode_host","--disable","shell_tool",
             "--config",'web_search="disabled"',"-"]
    else:
        pool=observe_agy(runner=runner,clock=clock).get(route.pool_id)
        cmd=["agy","--settings",json.dumps(AGY_SETTINGS),"--model",model,
             "--mode","plan","--output-format","json","--disable-slash-commands",
             "--print",prompt]
    now=clock()
    if pool is None or pool.pool_id != route.pool_id:
        return {"status":"unknown_effect","reason":"quota_not_observed"}
    if not pool.available(now,route.quota_cost):
        # Only a confirmed depleted window can establish an exhausted pool.
        reset=[w.reset_at for w in pool.windows if w.remaining==0]
        if reset:
            return {"status":"usage_limit","retry_at":max(reset) if all(
                     isinstance(x,(int,float)) for x in reset) else None}
        return {"status":"unknown_effect","reason":"insufficient_or_stale_quota"}
    start=clock()
    with tempfile.TemporaryDirectory(prefix="subscription-text-") as tmp:
        # A model turn is not a read-only quota probe. Let the admitted turn
        # finish; elapsed time alone is not a provider failure or retry signal.
        # The owner can still cancel the enclosing execution. Preserve unknown
        # outcomes if the transport itself reports an interruption.
        try:
            p=runner(cmd,input=prompt if route.pool_id=="codex" else None,
                     cwd=tmp,env=clean_env(),capture_output=True,text=True,
                     check=False)
        except subprocess.TimeoutExpired:
            return {"status":"unknown_effect","reason":"transport_timeout"}
        if any(Path(tmp).iterdir()):
            return {"status":"unknown_effect","reason":"unexpected_workspace_effect"}
    if route.pool_id=="codex":
        try:
            events=[json.loads(line) for line in p.stdout.splitlines() if line.strip()]
            messages=[e["item"]["text"] for e in events if e.get("type")=="item.completed"
                      and e.get("item",{}).get("type")=="agent_message"]
            done=[e for e in events if e.get("type")=="turn.completed"]
            # This known diagnostic is emitted before a turn when the
            # adapter explicitly disables the Code Mode host. It describes
            # an unavailable capability, not an executed tool or failed turn.
            disabled_warning = (
                "Code Mode is unavailable because code-mode host is disabled. "
                "Code mode will fail closed; enable `features.code_mode_host` "
                "and install `codex-code-mode-host`."
            )
            started=False
            tools=[]
            for e in events:
                if e.get("type")=="turn.started":
                    started=True
                if e.get("type") not in ("item.started","item.completed"):
                    continue
                item=e.get("item",{})
                if item.get("type") in ("agent_message","reasoning"):
                    continue
                if (not started and e.get("type")=="item.completed"
                    and item.get("type")=="error" and item.get("message")==disabled_warning):
                    continue
                tools.append(e)
            if p.returncode==0 and len(done)==1 and messages and not tools:
                response=messages[-1]; usage=done[0].get("usage",{})
            else:
                failed=[e for e in events if e.get("type")=="turn.failed"]
                if p.returncode and len(failed)==1 and not tools and not messages and not done:
                    refreshed=codex_probe()
                    empty=[w.reset_at for w in refreshed.windows if w.remaining==0] if refreshed else []
                    if empty:
                        return {"status":"usage_limit","retry_at":max(empty) if all(
                            isinstance(x,(int,float)) for x in empty) else None}
                return {"status":"unknown_effect","reason":"codex_result_unverified"}
        except (ValueError,KeyError,TypeError,AttributeError):
            return {"status":"unknown_effect","reason":"codex_result_invalid"}
    else:
        try:
            data=json.loads(p.stdout)
            if p.returncode or data.get("status")!="SUCCESS":
                refreshed=observe_agy(runner=runner,clock=clock).get(route.pool_id)
                empty=[w.reset_at for w in refreshed.windows if w.remaining==0] if refreshed else []
                # A failed turn is not automatically safe to repeat. Only a
                # pre-execution refusal with zero turns/tokens plus a depleted
                # provider observation establishes safe quota continuation.
                if (empty and type(data.get("num_turns")) is int and data["num_turns"]==0
                    and isinstance(data.get("usage"),dict)
                    and type(data["usage"].get("total_tokens")) is int
                    and data["usage"]["total_tokens"]==0):
                    return {"status":"usage_limit","retry_at":max(empty) if all(
                        isinstance(x,(int,float)) for x in empty) else None}
                return {"status":"unknown_effect","reason":"provider_failure_not_confirmed_quota"}
            response=data["response"]; usage=data.get("usage",{})
        except (ValueError,KeyError,TypeError,AttributeError):
            return {"status":"unknown_effect","reason":"agy_result_invalid"}
    if not isinstance(response,str) or not isinstance(usage,dict):
        return {"status":"unknown_effect","reason":"invalid_model_result"}
    usage={k:v for k,v in usage.items() if k in ("input_tokens","output_tokens",
        "thinking_tokens","cache_read_tokens","cached_input_tokens","total_tokens")
        and type(v) is int and v>=0}
    return {"status":"success","text":response.strip(),"receipt":{
        "requested_model":model,"pool_id":route.pool_id,"usage":usage,
        "duration_seconds":max(0,clock()-start),"response_sha256":hashlib.sha256(
        response.strip().encode()).hexdigest(),"authority_effect":"none"}}


def tick(contract,snapshot,db_path,router_command,*,runner=subprocess.run,clock=time.time,
         execute_text=invoke_text,codex_probe=None):
    ident=contract_id(contract)
    engine=Continuation(db_path)
    try:
        try:
            state=engine.read(ident)
        except KeyError:
            engine.submit(ident,contract["objective"],{"contract_sha256":ident,"next":0,
                "outputs":[],"receipts":[]},task=contract["task"]["taskClass"],
                minimum_acceptance=contract["task"]["minimumQuality"])
            state=engine.read(ident)
        if state["state"] not in ("READY","WAITING_QUOTA"):
            return state
        now=clock()
        pool_obs={p["poolId"]:p for p in snapshot.get("pools",[])}
        excluded={k for k,v in state["exhausted"].items() if v is None or now<v or
                  pool_obs.get(k,{}).get("observedAt",0)<v}
        routes,pools=choose_routes(contract,snapshot,excluded,router_command,now,runner=runner)
        models={r["routeId"]:r["modelId"] for r in contract["routes"]}
        def execute(route,objective,checkpoint):
            if checkpoint["contract_sha256"]!=ident:
                return {"status":"unknown_effect"}
            index=checkpoint["next"]
            step=contract["steps"][index]
            prompt=("Public text task. Do not use tools or modify files. Answer only the requested text.\n"
                    "Objective: "+objective+"\nPreviously verified outputs: "+
                    json.dumps(checkpoint["outputs"])+"\n"+step["prompt"])
            result=execute_text(models[route.route_id],prompt,route,runner=runner,clock=clock,
                                codex_probe=codex_probe)
            if result.get("status")=="usage_limit":
                return {**result,"safe_to_resume":True,"checkpoint":checkpoint}
            if result.get("status")!="success" or result.get("text")!=step["expected"]:
                return {"status":"unknown_effect"}
            cp={**checkpoint,"next":index+1,"outputs":checkpoint["outputs"]+[result["text"]],
                "receipts":checkpoint["receipts"]+[result["receipt"]]}
            if cp["next"]==len(contract["steps"]):
                return {"status":"complete","artifact":cp}
            return {"status":"continue","safe_to_resume":True,"checkpoint":cp}
        def verify(objective,result):
            return (objective==contract["objective"] and result["artifact"]["outputs"]==
                    [s["expected"] for s in contract["steps"]])
        return engine.step(ident,contract["task"]["taskClass"],contract["task"]["minimumQuality"],
                           routes,pools,now,execute,verify)
    finally:
        engine.close()
