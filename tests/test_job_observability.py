import json
from pathlib import Path
from urllib.request import urlopen

import job_observability as obs
import universal


def job(job_id="goal-a", objective="Deliver tested artifact"):
    return universal.Job(job_id, objective, "agent://test", ("file:///tmp",), ("inspect",), {})


def test_goal_continues_until_verified_and_survives_restart(tmp_path):
    store = universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(job()))
    outcomes = iter(["incomplete", "complete"])
    calls = []
    def executor(current):
        calls.append(current.iteration)
        return next(outcomes)
    def verifier(current, outcome):
        if outcome == "complete":
            return obs.StepVerdict("COMPLETE", evidence="local-test:artifact-checked")
        return obs.StepVerdict("CONTINUE", reason="acceptance criteria outstanding")
    first = universal.JobScheduler(universal.DiskJobStore(tmp_path), obs.GoalWorker(executor, verifier))
    assert first.tick() == 1
    assert store.get("goal-a").state == "REPLANNING"
    restarted = universal.JobScheduler(universal.DiskJobStore(tmp_path), obs.GoalWorker(executor, verifier))
    assert restarted.tick() == 1
    assert store.get("goal-a").state == "DONE"
    event = store.get("goal-a").events[-1]
    assert event["verification_basis"] == "verifier_reported"
    assert event["criteria_present"] is False
    assert restarted.tick() == 0
    assert calls == [1, 2]


def test_unverified_success_cannot_finish(tmp_path):
    store = universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(job()))
    worker = obs.GoalWorker(lambda _: "exit-zero", lambda *_: obs.StepVerdict("COMPLETE"))
    assert universal.JobScheduler(store, worker).tick() == 1
    assert store.get("goal-a").state == "REPLANNING"


def test_needs_human_stops_iteration(tmp_path):
    store = universal.DiskJobStore(tmp_path)
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(job()))
    worker = obs.GoalWorker(lambda _: None, lambda *_: obs.StepVerdict("NEEDS_YOU", reason="approval"))
    scheduler = universal.JobScheduler(store, worker)
    assert scheduler.tick() == 1
    assert scheduler.tick() == 0
    assert obs.job_rows(store)[0]["attention"] == "needs-you"


def test_journal_deduplicates_after_restart(tmp_path):
    store = universal.DiskJobStore(tmp_path / "jobs")
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(job()))
    journal_path = tmp_path / "events.jsonl"
    assert obs.JobJournal(store, journal_path).sync() == 1
    assert obs.JobJournal(store, journal_path).sync() == 0
    j = store.get("goal-a")
    j.transition("REPLANNING", "continue")
    store.put(j)
    assert obs.JobJournal(store, journal_path).sync() == 1
    rows = [json.loads(line) for line in journal_path.read_text().splitlines()]
    assert [r["index"] for r in rows] == [0, 1]


def test_separate_completion_proof_is_reported_not_claimed_independent(tmp_path):
    store = universal.DiskJobStore(tmp_path)
    spec = universal.Job("proof-a", "Observe proof", "agent://test", ("file:///tmp",), ("execute",), {},
                         verification_criteria=("artifact hash matches",))
    universal.PersistentRuntime(store).submit_job(universal.SubmittedJob(spec))
    evidence = "completion-proof-sha256:" + "a" * 64
    worker = obs.GoalWorker(lambda _: None, lambda *_: obs.StepVerdict("COMPLETE", evidence=evidence))
    assert universal.JobScheduler(store, worker).tick() == 1
    event = store.get("proof-a").events[-1]
    assert event["verification_basis"] == "separate_completion_check_reported"
    assert event["criteria_present"] is True
    assert event["evidence"] == evidence


def test_goal_verifier_cannot_overwrite_terminal_budget_stop(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    spec=universal.Job("budget-a","Deliver","agent://test",(),(),{},budget={"max_cost":1})
    store.create(universal.PersistentJob(spec))
    def execute(current):
        current.charge(2)
        return "complete"
    worker=obs.GoalWorker(execute,lambda *_:obs.StepVerdict("COMPLETE",evidence="test"))
    assert universal.JobScheduler(store,worker).tick()==1
    assert store.get("budget-a").state=="BUDGET_EXHAUSTED"


def test_executor_done_claim_does_not_skip_verifier(tmp_path):
    store=universal.DiskJobStore(tmp_path)
    store.create(universal.PersistentJob(job()))
    def execute(current):
        current.transition("DONE","executor_claim")
        return "unverified"
    worker=obs.GoalWorker(execute,lambda *_:obs.StepVerdict("CONTINUE"))
    assert universal.JobScheduler(store,worker).tick()==1
    assert store.get("goal-a").state=="REPLANNING"
