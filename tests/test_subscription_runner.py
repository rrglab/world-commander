import json
from types import SimpleNamespace
import pytest
import subscription_runner as s
from intelligence_yield import Pool, Route, Window

NOW=1000
def contract():
    return {"approved":True,"data_class":"public","objective":"Arithmetic fixture",
            "task":{"taskClass":"adapter_canary","minimumQuality":1},"minimumSamples":1,
            "steps":[{"prompt":"Compute 2+3","expected":"5"},{"prompt":"Double prior result","expected":"10"}],
            "benchmarks":[],"routes":[
                {"routeId":"g","modelId":"gemini-4-hydrogen-low","poolId":s.AGY_GEMINI,
                 "approved":True,"quotaCost":{"5h":.001,"weekly":.001}},
                {"routeId":"c","modelId":"claude-sonnet-5-5-low","poolId":s.AGY_PARTNER,
                 "approved":True,"quotaCost":{"5h":.01,"weekly":.01}}]}
def snapshot():
    return {"schema":"jevrouter.subscription-pools.v1","authority":"none","pools":[
        {"poolId":p,"observedAt":NOW,"includedOnly":False,"evidence":"agy usage --json",
         "windows":{"5h":{"remaining":.9,"resetAt":2000},"weekly":{"remaining":.8,"resetAt":5000}}}
        for p in (s.AGY_GEMINI,s.AGY_PARTNER)]}
def router(args,**kw):
    from pathlib import Path
    req=json.loads(Path(args[-1]).read_text())
    candidates=[{"routeId":r["routeId"],"modelId":r["modelId"],"poolId":r["poolId"],
                 "acceptance":1,"evidenceId":"fixture"} for r in req["routes"]
                if r["poolId"] not in req["excludedPools"]]
    return SimpleNamespace(returncode=0,stdout=json.dumps(
        {"status":"candidate","authority":"analysis_only","candidates":candidates}))
def test_model_pool_and_contract():
    c=contract(); s.contract_id(c)
    c["routes"][0]["poolId"]=s.AGY_PARTNER
    with pytest.raises(ValueError): s.contract_id(c)
    c=contract(); c["data_class"]="private"
    with pytest.raises(ValueError): s.contract_id(c)
def test_runtime_checkpoint_handoff(tmp_path):
    c=contract(); path=tmp_path/"jobs.db"; calls=[]
    def first(model,prompt,route,**kw):
        calls.append(model)
        return {"status":"success","text":"5","receipt":{"model":model}}
    st=s.tick(c,snapshot(),path,["router"],runner=router,clock=lambda:NOW,execute_text=first)
    assert st["checkpoint"]["outputs"]==["5"]
    def limited(model,prompt,route,**kw):
        assert model=="gemini-4-hydrogen-low"
        return {"status":"usage_limit","retry_at":2000}
    st=s.tick(c,snapshot(),path,["router"],runner=router,clock=lambda:NOW,execute_text=limited)
    assert st["exhausted"]=={s.AGY_GEMINI:2000}
    def second(model,prompt,route,**kw):
        assert model=="claude-sonnet-5-5-low" and '["5"]' in prompt
        return {"status":"success","text":"10","receipt":{"model":model}}
    st=s.tick(c,snapshot(),path,["router"],runner=router,clock=lambda:NOW,execute_text=second)
    assert st["state"]=="VERIFIED"
    assert st["checkpoint"]["verified_result"]["artifact"]["outputs"]==["5","10"]
def test_credits_disabled_and_model_mismatch(monkeypatch):
    pool=Pool(s.AGY_GEMINI,NOW,(Window(.8,2000),Window(.8,5000)),True)
    route=Route("g",s.AGY_GEMINI,"canary",1,(.1,.1),True,"fixture")
    monkeypatch.setattr(s,"observe_agy",lambda **kw:{s.AGY_GEMINI:pool})
    def run(cmd,**kw):
        settings=json.loads(cmd[cmd.index("--settings")+1])
        assert settings["useG1Credits"] is False and settings["modelProvider"]==""
        assert "command(*)" in settings["permissions"]["deny"]
        assert cmd[cmd.index("--model")+1]=="gemini-4-hydrogen-low"
        return SimpleNamespace(returncode=0,stdout='{"status":"SUCCESS","response":"5","usage":{"input_tokens":3}}')
    assert s.invoke_text("gemini-4-hydrogen-low","public",route,runner=run,clock=lambda:NOW)["text"]=="5"
    with pytest.raises(ValueError):
        s.invoke_text("claude-sonnet-5-5-low","public",route,runner=run,clock=lambda:NOW)
def test_depleted_pool_no_model_call(monkeypatch):
    pool=Pool(s.AGY_GEMINI,NOW,(Window(0,2000),Window(.8,5000)),True)
    monkeypatch.setattr(s,"observe_agy",lambda **kw:{s.AGY_GEMINI:pool})
    route=Route("g",s.AGY_GEMINI,"canary",1,(.1,.1),True,"fixture")
    def nope(*a,**k): raise AssertionError("must not call model")
    assert s.invoke_text("gemini-4-hydrogen-low","public",route,runner=nope,clock=lambda:NOW)=={
        "status":"usage_limit","retry_at":2000}

def test_failed_advanced_turn_never_replayed(monkeypatch):
    active=Pool(s.AGY_GEMINI,NOW,(Window(.8,2000),Window(.8,5000)),True)
    empty=Pool(s.AGY_GEMINI,NOW,(Window(0,2000),Window(.8,5000)),True)
    probes=iter([active,empty])
    monkeypatch.setattr(s,"observe_agy",lambda **kw:{s.AGY_GEMINI:next(probes)})
    route=Route("g",s.AGY_GEMINI,"canary",1,(.1,.1),True,"fixture")
    def run(*args,**kw):
        return SimpleNamespace(returncode=1,stdout='{"status":"FAILED","num_turns":1,"usage":{"total_tokens":12}}')
    assert s.invoke_text("gemini-4-hydrogen-low","public",route,runner=run,clock=lambda:NOW)["status"]=="unknown_effect"

def test_confirmed_pre_execution_refusal_can_continue(monkeypatch):
    active=Pool(s.AGY_GEMINI,NOW,(Window(.8,2000),Window(.8,5000)),True)
    empty=Pool(s.AGY_GEMINI,NOW,(Window(0,2000),Window(.8,5000)),True)
    probes=iter([active,empty])
    monkeypatch.setattr(s,"observe_agy",lambda **kw:{s.AGY_GEMINI:next(probes)})
    route=Route("g",s.AGY_GEMINI,"canary",1,(.1,.1),True,"fixture")
    def run(*args,**kw):
        return SimpleNamespace(returncode=1,stdout='{"status":"FAILED","num_turns":0,"usage":{"total_tokens":0}}')
    assert s.invoke_text("gemini-4-hydrogen-low","public",route,runner=run,clock=lambda:NOW)["status"]=="usage_limit"

def test_codex_known_disabled_capability_warning_is_not_tool_use():
    pool=Pool("codex",NOW,(Window(.8,2000),Window(.8,5000)),True)
    route=Route("codex","codex","canary",1,(.1,.1),True,"fixture")
    warning={"type":"item.completed","item":{"type":"error","message":
        "Code Mode is unavailable because code-mode host is disabled. "
        "Code mode will fail closed; enable `features.code_mode_host` "
        "and install `codex-code-mode-host`."}}
    response={"type":"item.completed","item":{"type":"agent_message","text":"42"}}
    start={"type":"turn.started"}; done={"type":"turn.completed","usage":{"input_tokens":1}}
    def run_events(events):
        return lambda *a,**kw:SimpleNamespace(returncode=0,stdout="\n".join(map(json.dumps,events)))
    def invoke(events):
        return s.invoke_text("gpt-6.2-sol","public",route,runner=run_events(events),
                             clock=lambda:NOW,codex_probe=lambda:pool)
    assert invoke([warning,start,response,done])["status"]=="success"
    assert invoke([start,warning,response,done])["status"]=="unknown_effect"
    assert invoke([{"type":"item.completed","item":{"type":"error","message":"unknown"}},start,response,done])["status"]=="unknown_effect"
    assert invoke([start,{"type":"item.completed","item":{"type":"command_execution"}},response,done])["status"]=="unknown_effect"


def test_quota_observation_timeout_and_unavailable_cli_are_unknown():
    import subprocess
    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired(args[0], kwargs['timeout'])
    def unavailable(*args, **kwargs):
        raise FileNotFoundError('agy')
    assert s.observe_agy(runner=timeout) == {}
    assert s.observe_agy(runner=unavailable) == {}


def test_admitted_model_turn_has_no_arbitrary_wall_clock_cutoff():
    import subprocess
    pool=Pool('codex',NOW,(Window(.8,2000),Window(.8,5000)),True)
    route=Route('codex','codex','canary',1,(.1,.1),True,'fixture')
    calls=[]
    times=iter([NOW,NOW,NOW+130])
    def run(cmd,**kw):
        calls.append(cmd)
        assert kw.get('timeout') is None
        events=[{'type':'turn.started'}, {'type':'item.completed','item':{'type':'agent_message','text':'42'}}, {'type':'turn.completed','usage':{'output_tokens':1}}]
        return SimpleNamespace(returncode=0,stdout='\n'.join(map(json.dumps,events)))
    result=s.invoke_text('gpt-6.2-sol','public',route,runner=run,clock=lambda:next(times),codex_probe=lambda:pool)
    assert result['status']=='success' and result['receipt']['duration_seconds']==130
    assert len(calls)==1
    def interrupted(*a,**kw):
        calls.append(a)
        raise subprocess.TimeoutExpired(a[0],130)
    assert s.invoke_text('gpt-6.2-sol','public',route,runner=interrupted,clock=lambda:NOW,codex_probe=lambda:pool)=={'status':'unknown_effect','reason':'transport_timeout'}
    assert len(calls)==2
