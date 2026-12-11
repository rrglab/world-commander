import pytest
import universal

def _night_job(budget=2.0):
    return universal.Job("night-1","fix and verify work","agent://router",("file://mac/work/tool",),("file.read","file.write","process.execute"),{},budget={"max_cost":budget})

def test_persistent_job_supports_execute_verify_replan_loop():
    j=universal.PersistentJob(_night_job())
    assert j.next_iteration()
    universal.runtime_action(j,"plan")
    universal.runtime_action(j,"execute",executor="agent://codex")
    universal.runtime_action(j,"verify",executor="agent://hermes")
    universal.runtime_action(j,"replan",reason="review issue")
    assert j.can_continue()
    assert [e["event"] for e in j.events]==["plan","execute","verify","replan"]

def test_unknown_effect_never_resumes_execution():
    j=universal.PersistentJob(_night_job())
    universal.runtime_action(j,"unknown_effect",effect_id="e9")
    assert universal.resume_policy(j)=="OBSERVE_ONLY"
    assert not j.can_continue()

def test_job_stops_when_budget_is_exhausted():
    j=universal.PersistentJob(_night_job(0.5))
    j.charge(0.6)
    assert j.state=="BUDGET_EXHAUSTED"
    assert universal.resume_policy(j)=="STOP"

def test_job_stops_at_iteration_bound():
    j=universal.PersistentJob(_night_job(),max_iterations=1)
    assert j.next_iteration()
    assert not j.next_iteration()
    assert j.state=="BLOCKED"

def test_authority_required_waits_instead_of_bypassing_gate():
    j=universal.PersistentJob(_night_job())
    universal.runtime_action(j,"authority_required",capability="deploy")
    assert universal.resume_policy(j)=="WAIT_FOR_AUTHORITY"


def test_runtime_persists_job_and_context_reference():
    rt=universal.PersistentRuntime(universal.MemoryJobStore())
    spec=_night_job()
    s=rt.submit_job(universal.SubmittedJob(spec,(universal.ContextRef("dyade","thread:valo","v7"),)))
    assert s["state"]=="QUEUED"
    assert rt.get_job(spec.job_id)["events"]==1

def test_runtime_resume_respects_authority_stop():
    store=universal.MemoryJobStore(); rt=universal.PersistentRuntime(store)
    spec=_night_job(); rt.submit_job(universal.SubmittedJob(spec))
    j=store.get(spec.job_id); universal.runtime_action(j,"authority_required",capability="deploy"); store.put(j)
    assert rt.resume_job(spec.job_id)["resume_policy"]=="WAIT_FOR_AUTHORITY"


def test_disk_job_store_survives_new_runtime(tmp_path):
    store=universal.DiskJobStore(tmp_path); rt=universal.PersistentRuntime(store)
    spec=_night_job(); rt.submit_job(universal.SubmittedJob(spec,(universal.ContextRef("dyade","thread:x"),)))
    rt2=universal.PersistentRuntime(universal.DiskJobStore(tmp_path))
    assert rt2.get_job(spec.job_id)["state"]=="QUEUED"

def test_scheduler_resumes_persisted_work_after_restart(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(_night_job()))
    def worker(job):
        universal.runtime_action(job,"done",worker="test")
    scheduler=universal.JobScheduler(universal.DiskJobStore(tmp_path),worker)
    assert scheduler.tick()==1
    assert universal.DiskJobStore(tmp_path).get("night-1").state=="DONE"

def test_scheduler_does_not_reissue_interrupted_iteration(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(_night_job()))
    job=store.get("night-1")
    job.next_iteration()
    job.transition("EXECUTING","iteration_claimed")
    store.put(job)
    calls=[]
    scheduler=universal.JobScheduler(universal.DiskJobStore(tmp_path),lambda j:calls.append(j.spec.job_id))
    assert scheduler.tick()==0
    assert calls==[]
    assert store.get("night-1").state=="UNKNOWN_EFFECT"


def test_scheduler_persists_claim_before_worker(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(_night_job()))
    def worker(job):
        observed=universal.DiskJobStore(tmp_path).get(job.spec.job_id)
        assert observed.state=="EXECUTING"
        assert observed.events[-1]["event"]=="iteration_claimed"
        universal.runtime_action(job,"done")
    assert universal.JobScheduler(store,worker).tick()==1


def test_two_schedulers_do_not_execute_same_iteration(tmp_path):
    import threading
    store=universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(_night_job()))
    started=threading.Event()
    release=threading.Event()
    seen=[]
    def worker(job):
        seen.append(job.spec.job_id)
        started.set()
        assert release.wait(timeout=5)
        universal.runtime_action(job,"done")
    first=universal.JobScheduler(universal.DiskJobStore(tmp_path),worker)
    second=universal.JobScheduler(universal.DiskJobStore(tmp_path),worker)
    thread=threading.Thread(target=first.tick)
    thread.start()
    try:
        assert started.wait(timeout=5)
        assert second.tick()==0
    finally:
        release.set()
        thread.join(timeout=5)
    assert not thread.is_alive()
    assert seen==["night-1"]
    assert store.get("night-1").state=="DONE"


def test_scheduler_never_executes_unknown_or_authority_waiting_job(tmp_path):
    store=universal.DiskJobStore(tmp_path); rt=universal.PersistentRuntime(store)
    rt.submit_job(universal.SubmittedJob(_night_job()))
    j=store.get("night-1"); universal.runtime_action(j,"unknown_effect",effect_id="e1"); store.put(j)
    calls=[]
    assert universal.JobScheduler(store,lambda job:calls.append(job.spec.job_id)).tick()==0
    assert calls==[]


def test_dyade_resume_fails_closed_without_resolver(tmp_path):
    rt=universal.PersistentRuntime(universal.DiskJobStore(tmp_path))
    job=_night_job()
    rt.submit_job(universal.SubmittedJob(job,(universal.ContextRef("dyade","D1"),)))
    outcome=rt.resume_job(job.job_id)
    assert outcome["resume_policy"]=="WAIT_FOR_CONTEXT"
    assert rt.get_job(job.job_id)["events"]==1


def test_dyade_resume_uses_explicit_context_after_restart(tmp_path):
    first=universal.PersistentRuntime(universal.DiskJobStore(tmp_path))
    job=_night_job()
    first.submit_job(universal.SubmittedJob(job,(universal.ContextRef("dyade","D1"),)))
    seen=[]
    def resolve(ref):
        seen.append(ref)
        assert ref.provider=="dyade" and ref.ref=="D1"
        return {"dyade_id":"D1","rules":["do not repeat effects"]}
    second=universal.PersistentRuntime(universal.DiskJobStore(tmp_path),context_resolver=resolve)
    result=second.resume_job(job.job_id)
    assert result["resume_policy"]=="CONTINUE"
    assert result["contexts"][0]["dyade_id"]=="D1"
    assert len(seen)==1
    assert second.get_job(job.job_id)["events"]==2


def test_dyade_resolver_failure_does_not_resume(tmp_path):
    def unavailable(ref):
        raise LookupError("dyade unavailable")
    rt=universal.PersistentRuntime(universal.DiskJobStore(tmp_path),context_resolver=unavailable)
    job=_night_job()
    rt.submit_job(universal.SubmittedJob(job,(universal.ContextRef("dyade","D1"),)))
    assert rt.resume_job(job.job_id)["resume_policy"]=="WAIT_FOR_CONTEXT"
    assert rt.get_job(job.job_id)["events"]==1



def test_scheduler_waits_for_required_context_and_passes_resolved_context(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(
        _night_job(),(universal.ContextRef("example","required","v1"),)))
    calls=[]
    def worker(job):
        calls.append(job.resolved_contexts)
        universal.runtime_action(job,"done")
    assert universal.JobScheduler(store,worker).tick()==0
    assert store.get("night-1").iteration==0
    assert calls==[]
    def resolve(ref):
        assert ref.version=="v1"
        return {"value":42}
    assert universal.JobScheduler(store,worker,context_resolver=resolve).tick()==1
    assert calls==[({"value":42},)]
    assert store.get("night-1").state=="DONE"


def test_resume_cannot_replace_active_scheduler_claim(tmp_path):
    import threading
    store=universal.DiskJobStore(tmp_path)
    rt=universal.PersistentRuntime(store)
    rt.submit_job(universal.SubmittedJob(_night_job()))
    started=threading.Event(); release=threading.Event()
    def worker(job):
        started.set()
        assert release.wait(5)
        universal.runtime_action(job,"done")
    thread=threading.Thread(target=universal.JobScheduler(store,worker).tick)
    thread.start()
    try:
        assert started.wait(5)
        assert rt.resume_job("night-1")["resume_policy"]=="BUSY"
        with pytest.raises(RuntimeError,match="busy"):
            store.append_event("night-1",{"event":"external"})
        assert store.get("night-1").events[-1]["event"]=="iteration_claimed"
    finally:
        release.set()
        thread.join(5)
    assert store.get("night-1").state=="DONE"


def test_interrupted_claim_with_additional_event_is_not_replayed(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    job=universal.PersistentJob(_night_job())
    job.next_iteration()
    job.transition("EXECUTING","iteration_claimed")
    job.checkpoint("progress")
    store.create(job)
    calls=[]
    assert universal.PersistentRuntime(store).resume_job("night-1")["resume_policy"]=="OBSERVE_ONLY"
    assert universal.JobScheduler(store,lambda j:calls.append(j)).tick()==0
    assert not calls
    assert store.get("night-1").state=="UNKNOWN_EFFECT"


def test_worker_without_outcome_or_with_exception_is_not_replayed(tmp_path):
    for i, worker in enumerate((lambda j:None, lambda j: (_ for _ in ()).throw(RuntimeError("interrupted")))):
        store=universal.DiskJobStore(tmp_path/str(i))
        store.create(universal.PersistentJob(_night_job()))
        scheduler=universal.JobScheduler(store,worker)
        assert scheduler.tick()==1
        assert store.get("night-1").state=="UNKNOWN_EFFECT"
        assert scheduler.tick()==0


def test_atomic_create_rejects_duplicate_and_leaves_no_partial_file(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    job=universal.PersistentJob(_night_job())
    store.create(job)
    before=store._path("night-1").read_bytes()
    with pytest.raises(ValueError,match="already exists"):
        store.create(job)
    assert store._path("night-1").read_bytes()==before
    assert store.list_ids()==("night-1",)


def test_create_publishes_only_after_file_sync(tmp_path,monkeypatch):
    import os
    store=universal.DiskJobStore(tmp_path)
    sync=os.fsync
    observed=[]
    def check(fd):
        observed.append(store._path("night-1").exists())
        return sync(fd)
    monkeypatch.setattr(universal.os,"fsync",check)
    store.create(universal.PersistentJob(_night_job()))
    assert observed==[False,True]
    assert store.get("night-1").state=="QUEUED"
