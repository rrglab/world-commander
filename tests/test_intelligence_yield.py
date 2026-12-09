import intelligence_yield as y

NOW = 1000
def pool(name, observed=NOW, left=.8, included=True):
    return y.Pool(name, observed, (y.Window(left, 2000), y.Window(left, 5000)), included)

def route(name, p, cost=.1, accepted=.9, approved=True):
    return y.Route(name, p, "code", accepted, (cost,cost), approved, "measured-fixture")

def test_rank_shared_pools_and_unknowns():
    pools = {"a": pool("a"), "b": pool("b", left=.2), "c":pool("c",included=False)}
    routes = [route("fast","a"),route("other-model","a"),route("reserve","b"),
              route("paid-unknown","c"),route("bad","b",accepted=.2)]
    assert [r.route_id for r in y.rank("code",.8,routes,pools,NOW)] == ["fast","other-model","reserve"]
    assert [r.route_id for r in y.rank("code",.8,routes,pools,NOW,{"a"})] == ["reserve"]
    assert y.rank("code",.8,routes,pools,NOW+301) == []

def test_fallback_restart_and_verify(tmp_path):
    path = tmp_path/"state.db"
    c = y.Continuation(path)
    c.submit("j","original objective",{"step":0},task="code",minimum_acceptance=.8)
    routes=[route("a","a"),route("a2","a"),route("b","b",cost=.2)]
    pools={"a":pool("a"),"b":pool("b")}
    def limited(r,o,p):
        assert r.route_id=="a" and o=="original objective" and p=={"step":0}
        return {"status":"usage_limit","safe_to_resume":True,"checkpoint":{"step":1},"retry_at":2000}
    assert c.step("j","code",.8,routes,pools,NOW,limited,lambda *_:False)["state"]=="READY"
    c.close()
    c=y.Continuation(path)
    def resume(r,o,p):
        assert r.route_id=="b" and o=="original objective" and p=={"step":1}
        return {"status":"complete","artifact":"checked"}
    assert c.step("j","code",.8,routes,pools,NOW+1,resume,lambda o,r:r["artifact"]=="checked")["state"]=="VERIFIED"
    c.close()

def test_wait_and_fresh_reset(tmp_path):
    c=y.Continuation(tmp_path/"state.db")
    c.submit("j","goal",{},task="code",minimum_acceptance=.8)
    routes=[route("a","a")]
    limited=lambda *_: {"status":"usage_limit","safe_to_resume":True,"checkpoint":{"done":1},"retry_at":1100}
    c.step("j","code",.8,routes,{"a":pool("a")},NOW,limited,None)
    assert c.step("j","code",.8,routes,{"a":pool("a")},1101,None,None)["state"]=="WAITING_QUOTA"
    assert c.step("j","code",.8,routes,{"a":pool("a",1101)},1101,
                  lambda *args: {"status":"complete"},lambda *_:True)["state"]=="VERIFIED"

def test_unknown_effect_never_replayed(tmp_path):
    c=y.Continuation(tmp_path/"state.db")
    c.submit("j","goal",{},task="code",minimum_acceptance=.8)
    routes=[route("a","a")]
    pools={"a":pool("a")}
    assert c.step("j","code",.8,routes,pools,NOW,lambda *_:{"status":"usage_limit"},None)["state"]=="UNKNOWN_EFFECT"
    assert c.step("j","code",.8,routes,pools,NOW,None,None)["state"]=="UNKNOWN_EFFECT"

def test_unverified_completion(tmp_path):
    c=y.Continuation(tmp_path/"state.db")
    c.submit("j","goal",{},task="code",minimum_acceptance=.8)
    assert c.step("j","code",.8,[route("a","a")],{"a":pool("a")},NOW,
                  lambda *_:{"status":"complete"},lambda *_:False)["state"]=="UNKNOWN_EFFECT"

def test_stack_cheapest_coverage_and_shortfall():
    offers=[y.Offer("base",20,{"code":50,"research":10},"fixture"),
            y.Offer("research",10,{"research":40},"fixture"),
            y.Offer("expensive",60,{"code":100,"research":100},"fixture")]
    assert y.recommend_stack({"code":40,"research":40},offers,100)=={
        "offers":["base","research"],"monthly_cost":30,"unmet":{"code":0,"research":0},"complete":True}
    assert not y.recommend_stack({"code":40,"research":40},offers,20)["complete"]

def test_agy_shared_quota_billing_not_assumed():
    p={"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"name":"Gemini Models","buckets":[
        {"window":"5h","remaining_fraction":1},
        {"window":"weekly","remaining_fraction":.5,"reset_time":"1970-01-01T01:00:00Z"}]}]}}}
    observed=y.antigravity_pools(p,NOW)
    assert not observed["agy:Gemini Models"].included_only
    assert y.antigravity_pools(p,NOW,included_only=True)["agy:Gemini Models"].available(NOW,(.1,.1))


def test_mission_requirements_immutable(tmp_path):
    import pytest
    c=y.Continuation(tmp_path/"state.db")
    c.submit("j","goal",{},task="code",minimum_acceptance=.8)
    with pytest.raises(ValueError):
        c.step("j","code",.5,[],{},NOW,None,None)
    assert c.read("j")["state"]=="READY"

def test_interrupted_run_is_not_replayed(tmp_path):
    import pytest
    c=y.Continuation(tmp_path/"state.db")
    c.submit("j","goal",{},task="code",minimum_acceptance=.8)
    def crash(*args):
        raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        c.step("j","code",.8,[route("a","a")],{"a":pool("a")},NOW,crash,None)
    c.close()
    c=y.Continuation(tmp_path/"state.db")
    assert c.step("j","code",.8,[],{},NOW,None,None)["state"]=="RUNNING"

def test_codex_snapshot_rejects_unverified():
    s={"provider":"openai_codex","eligible":True,"reason":"observed_subscription_headroom","observed_at":NOW,
       "windows":{"primary":{"left_percent":86,"resets_at":2000},
                  "secondary":{"left_percent":43,"resets_at":5000}}}
    assert y.codex_pool(s,NOW).available(NOW,(.1,.1))
    assert y.codex_pool(dict(s,eligible=False),NOW) is None
    assert y.codex_pool(s,NOW+301) is None

def test_malformed_agy_response():
    for p in (None, [], {"status":"SUCCESS","command":None},
              {"status":"SUCCESS","command":{"name":"usage","data":{"groups":[None,{}]}}}):
        assert y.antigravity_pools(p,NOW)=={}
