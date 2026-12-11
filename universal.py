from dataclasses import dataclass, field
from contextlib import contextmanager, nullcontext
from pathlib import Path
import json, os, tempfile, threading, fcntl

@dataclass(frozen=True)
class Job:
    job_id: str
    objective: str
    agent_uri: str
    allowed_resources: tuple[str, ...]
    allowed_capabilities: tuple[str, ...]
    authority_context: dict
    expected_outputs: tuple[str, ...] = ()
    verification_criteria: tuple[str, ...] = ()
    budget: dict | None = None
    deadline: str | None = None

JOB_STATES={"QUEUED","PLANNING","EXECUTING","VERIFYING","REPLANNING","DONE","BLOCKED","BUDGET_EXHAUSTED","DEADLINE","AUTHORITY_REQUIRED","UNKNOWN_EFFECT","FAILED"}
TERMINAL_JOB_STATES={"DONE","BLOCKED","BUDGET_EXHAUSTED","DEADLINE","AUTHORITY_REQUIRED","UNKNOWN_EFFECT","FAILED"}

@dataclass
class PersistentJob:
    spec: Job
    state: str = "QUEUED"
    iteration: int = 0
    max_iterations: int = 50
    spent: float = 0.0
    events: list[dict] | None = None
    artifacts: list[str] | None = None
    effects: list[str] | None = None
    resolved_contexts: tuple = field(default=(), init=False, repr=False)

    def __post_init__(self):
        self.events=[] if self.events is None else self.events
        self.artifacts=[] if self.artifacts is None else self.artifacts
        self.effects=[] if self.effects is None else self.effects

    def checkpoint(self, event: str, **data):
        self.events.append({"iteration":self.iteration,"state":self.state,"event":event,**data})

    def transition(self, state: str, event: str, **data):
        if state not in JOB_STATES:
            raise ValueError(f"invalid job state: {state}")
        self.state=state
        self.checkpoint(event,**data)

    def can_continue(self) -> bool:
        return self.state not in TERMINAL_JOB_STATES and self.iteration < self.max_iterations

    def charge(self, amount: float):
        self.spent += amount
        limit=(self.spec.budget or {}).get("max_cost")
        if limit is not None and self.spent > limit:
            self.transition("BUDGET_EXHAUSTED","budget_exhausted",spent=self.spent,limit=limit)

    def next_iteration(self):
        if self.iteration >= self.max_iterations:
            self.transition("BLOCKED","max_iterations")
            return False
        self.iteration += 1
        return True

def runtime_action(job: PersistentJob, action: str, **data):
    transitions={
      "plan":("PLANNING","plan"),
      "execute":("EXECUTING","execute"),
      "verify":("VERIFYING","verify"),
      "replan":("REPLANNING","replan"),
      "done":("DONE","done"),
      "blocked":("BLOCKED","blocked"),
      "authority_required":("AUTHORITY_REQUIRED","authority_required"),
      "unknown_effect":("UNKNOWN_EFFECT","unknown_effect"),
      "failed":("FAILED","failed"),
    }
    if action not in transitions:
        raise ValueError(f"unsupported runtime action: {action}")
    state,event=transitions[action]
    job.transition(state,event,**data)
    return job

def resume_policy(job: PersistentJob) -> str:
    if job.state=="UNKNOWN_EFFECT":
        return "OBSERVE_ONLY"
    if job.state=="AUTHORITY_REQUIRED":
        return "WAIT_FOR_AUTHORITY"
    if job.state in TERMINAL_JOB_STATES:
        return "STOP"
    return "CONTINUE"


@dataclass(frozen=True)
class ContextRef:
    provider: str
    ref: str
    version: str | None = None

@dataclass(frozen=True)
class SubmittedJob:
    job: Job
    context_refs: tuple[ContextRef, ...] = ()

def resolve_contexts(job: PersistentJob, resolver):
    """Resolve explicit references before dispatch; None means unavailable."""
    submitted = next((event for event in job.events if event.get("event") == "submitted"), None)
    refs = (submitted or {}).get("context_refs", [])
    if not refs:
        return ()
    if resolver is None:
        return None
    contexts = []
    try:
        for ref in refs:
            context = resolver(ContextRef(**ref))
            if context is None:
                return None
            contexts.append(context)
    except (LookupError, ValueError, OSError, TypeError):
        return None
    return tuple(contexts)


class JobStore:
    """Persistence boundary; daemon implementations must durably store snapshots/events."""
    def put(self, job: PersistentJob) -> None:
        raise NotImplementedError
    def get(self, job_id: str) -> PersistentJob:
        raise NotImplementedError
    def append_event(self, job_id: str, event: dict) -> None:
        raise NotImplementedError

class MemoryJobStore(JobStore):
    def __init__(self):
        self.jobs={}
    def put(self, job):
        self.jobs[job.spec.job_id]=job
    def get(self, job_id):
        if job_id not in self.jobs: raise KeyError(job_id)
        return self.jobs[job_id]
    def append_event(self, job_id,event):
        self.get(job_id).events.append(event)

class PersistentRuntime:
    def __init__(self, store: JobStore, context_resolver=None):
        self.store=store
        self.context_resolver=context_resolver

    def submit_job(self, submitted: SubmittedJob) -> dict:
        job=PersistentJob(submitted.job)
        job.checkpoint("submitted",context_refs=[vars(x) for x in submitted.context_refs])
        if hasattr(self.store, "create"):
            self.store.create(job)
        else:
            try:
                self.store.get(submitted.job.job_id)
            except (KeyError, FileNotFoundError):
                self.store.put(job)
            else:
                raise ValueError("job_id already exists")
        return self.status(job.spec.job_id)

    def get_job(self, job_id: str) -> dict:
        return self.status(job_id)

    def resume_job(self, job_id: str) -> dict:
        # Share the scheduler's claim lock; never write an active job's snapshot.
        claim = self.store.claim(job_id) if hasattr(self.store, "claim") else nullcontext(True)
        with claim as acquired:
            if not acquired:
                return self.status(job_id) | {"resume_policy": "BUSY"}
            job = self.store.get(job_id)
            if job.state == "EXECUTING":
                job.transition("UNKNOWN_EFFECT", "interrupted_iteration")
                self.store.put(job)
            policy = resume_policy(job)
            if policy != "CONTINUE":
                return self.status(job_id) | {"resume_policy": policy}
            contexts = resolve_contexts(job, self.context_resolver)
            if contexts is None:
                return self.status(job_id) | {"resume_policy": "WAIT_FOR_CONTEXT"}
            job.checkpoint("resumed")
            self.store.put(job)
            return self.status(job_id) | {"resume_policy": "CONTINUE", "contexts": list(contexts)}

    def status(self, job_id: str) -> dict:
        job=self.store.get(job_id)
        return {
          "job_id":job.spec.job_id,
          "state":job.state,
          "iteration":job.iteration,
          "spent":job.spent,
          "events":len(job.events),
          "artifacts":tuple(job.artifacts),
          "effects":tuple(job.effects),
          "support_report":terminal_support_report(job),
        }


def terminal_support_report(job: PersistentJob) -> dict | None:
    """Evidence-only terminal analysis; never grants authority or executes effects."""
    if job.state not in TERMINAL_JOB_STATES:
        return None
    events = job.events or []
    tools = []
    for index, event in enumerate(events):
        name = event.get("tool") or event.get("capability")
        if isinstance(name, str) and name and name not in tools:
            tools.append(name)
    return {
        "schema": "world-commander.support-report.v1",
        "job_id": job.spec.job_id,
        "state": job.state,
        "event_count": len(events),
        "event_refs": [{"index": i, "event": str(e.get("event", "UNKNOWN"))} for i, e in enumerate(events)],
        "tools_observed": tools,
        "tool_selection_rationale": "NOT_RECORDED",
        "effects": list(job.effects or []),
        "artifacts": list(job.artifacts or []),
        "verification": "TERMINAL_STATE_ONLY_NOT_INDEPENDENTLY_VERIFIED",
        "human_intervention": "REQUIRED_NOT_PROVEN" if job.state == "AUTHORITY_REQUIRED" else "NOT_PROVEN",
        "uncertainty": "EFFECT_OUTCOME_UNKNOWN" if job.state == "UNKNOWN_EFFECT" else "NOT_EVALUATED",
        "authorization": "NOT_GRANTED",
        "analysis_only": True,
    }


def _job_to_dict(job: PersistentJob) -> dict:
    return {
      "spec":vars(job.spec),
      "state":job.state,"iteration":job.iteration,"max_iterations":job.max_iterations,"spent":job.spent,
      "events":job.events,"artifacts":job.artifacts,"effects":job.effects,
      "support_report":terminal_support_report(job),
    }

def _job_from_dict(data: dict) -> PersistentJob:
    s=dict(data["spec"])
    for k in ("allowed_resources","allowed_capabilities","expected_outputs","verification_criteria"):
        s[k]=tuple(s.get(k) or ())
    spec=Job(**s)
    return PersistentJob(spec,data["state"],data["iteration"],data["max_iterations"],data["spent"],data["events"],data["artifacts"],data["effects"])

class DiskJobStore(JobStore):
    """Atomic JSON snapshots; survives chat/process restart without external services."""
    def __init__(self, root=None):
        self.root=Path(root or os.getenv("WC_JOB_DIR",os.getenv("TC_JOB_DIR",Path.home()/".world-commander"/"jobs"))).expanduser()
        self.root.mkdir(parents=True,exist_ok=True)
        self.lock=threading.Lock()

    def _path(self,job_id):
        safe="".join(ch for ch in job_id if ch.isalnum() or ch in "-_.")
        if not safe or safe!=job_id: raise ValueError("invalid job_id")
        return self.root/f"{safe}.json"

    @contextmanager
    def claim(self, job_id):
        lock_path = self._path(job_id).with_suffix(".lock")
        with open(lock_path, "a+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def _sync_directory(self):
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _write_snapshot(self, job, *, create=False):
        path = self._path(job.spec.job_id)
        payload = json.dumps(_job_to_dict(job), sort_keys=True, separators=(",", ":"))
        with self.lock:
            fd, tmp = tempfile.mkstemp(prefix=path.name+".", dir=self.root)
            try:
                with os.fdopen(fd, "w") as out:
                    out.write(payload)
                    out.flush()
                    os.fsync(out.fileno())
                if create:
                    # Publish a complete snapshot without replacing an existing job.
                    try:
                        os.link(tmp, path)
                    except FileExistsError as exc:
                        raise ValueError("job_id already exists") from exc
                else:
                    os.replace(tmp, path)
                self._sync_directory()
            finally:
                if os.path.exists(tmp):
                    os.unlink(tmp)

    def put(self, job):
        """Replace snapshot; concurrent read-modify-write callers must hold claim()."""
        self._write_snapshot(job)

    def create(self, job):
        self._write_snapshot(job, create=True)

    def get(self,job_id):
        with self.lock:
            return _job_from_dict(json.loads(self._path(job_id).read_text()))

    def append_event(self,job_id,event):
        with self.claim(job_id) as acquired:
            if not acquired:
                raise RuntimeError("job busy; event not appended")
            job=self.get(job_id); job.events.append(event); self.put(job)

    def list_ids(self):
        return tuple(p.stem for p in sorted(self.root.glob("*.json")))

class JobScheduler:
    """Restart-safe bounded scheduler. Worker callback performs one governed iteration."""
    def __init__(self, store: DiskJobStore, worker, poll_seconds=1.0, *, context_resolver=None):
        self.store=store; self.worker=worker; self.poll_seconds=poll_seconds; self.stop_event=threading.Event()
        self.context_resolver=context_resolver

    def tick(self):
        progressed=0
        for job_id in self.store.list_ids():
            with self.store.claim(job_id) as acquired:
                if not acquired:
                    continue
                job = self.store.get(job_id)
                if resume_policy(job) != "CONTINUE":
                    continue
                if job.state == "EXECUTING":
                    job.transition("UNKNOWN_EFFECT", "interrupted_iteration")
                    self.store.put(job)
                    continue
                contexts = resolve_contexts(job, self.context_resolver)
                if contexts is None:
                    continue
                job.resolved_contexts = contexts
                if not job.next_iteration():
                    self.store.put(job)
                    continue
                job.transition("EXECUTING", "iteration_claimed")
                self.store.put(job)
                try:
                    self.worker(job)
                except Exception as exc:
                    job.transition("UNKNOWN_EFFECT", "worker_exception", error=str(exc))
                else:
                    if job.state == "EXECUTING":
                        job.transition("UNKNOWN_EFFECT", "worker_outcome_missing")
                self.store.put(job)
                progressed += 1
        return progressed

    def run_forever(self):
        while not self.stop_event.is_set():
            self.tick()
            self.stop_event.wait(self.poll_seconds)

    def stop(self):
        self.stop_event.set()


