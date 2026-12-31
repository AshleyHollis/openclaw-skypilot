"""One durable SkyPilot submission per lease, independent of any agent runtime."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import time
from typing import Callable, Protocol


class Failure(Exception):
    def __init__(self, code: str, stage: str = "verify", *, unsubmitted: bool = False):
        super().__init__(code)
        self.code, self.stage = code, stage
        self.unsubmitted = unsubmitted


@dataclass
class Lease:
    id: str
    spec: dict
    contexts: dict[str, str]
    tag: str = field(default_factory=lambda: secrets.token_hex(16))
    launch: str | None = None
    identity: dict[str, str] | None = None
    cleanup_identity: dict[str, str] | None = None
    stopping: bool = False
    down: str | None = None
    pending_down: bool = False
    failed_down: list[str] = field(default_factory=list)
    closed: bool = False

    def digest(self) -> str:
        data = json.dumps(self.spec, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(data.encode()).hexdigest()

    def bind_cleanup(self, pod: dict[str, str]):
        # A failed launch might never have supplied a complete receipt. Only
        # unknown runtime IDs may fill in. An authenticated receipt never changes.
        if self.identity:
            if self.identity != pod:
                raise Failure("conflict")
            return
        if self.cleanup_identity:
            known = self.cleanup_identity
            if known.keys() != pod.keys() or any(
                pod[key] != value and (value or key not in {"imageId", "containerId"})
                for key, value in known.items()
            ):
                raise Failure("conflict")
        self.cleanup_identity = pod.copy()


@dataclass
class Observation:
    environment: bool
    pod: dict[str, str] | None
    services: bool

    @property
    def absent(self) -> bool:
        return not (self.environment or self.pod or self.services)


class Backend(Protocol):
    def admit(self, spec: dict) -> dict[str, str]: ...
    def requests(self, lease: Lease, verb: str) -> list[str]: ...
    def prepare(self, lease: Lease) -> Callable[[], str]: ...
    def request_state(self, request: str) -> str: ...
    def settle(self, request: str) -> str: ...
    def untracked_absent(self, name: str) -> bool: ...
    def observe(self, lease: Lease, *, verify: bool = False) -> Observation: ...
    def down(self, lease: Lease) -> str: ...


class Journal:
    """Linux-local state on the persistent SkyPilot volume. No bootstrap grants."""
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(mode=0o700, parents=True, exist_ok=True)

    @contextmanager
    def lock(self, name: str, *, wait: bool = False):
        with (self.root / (name + ".lock")).open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Failure("busy") from None
            yield

    def read(self, name: str) -> Lease | None:
        path = self.root / (name + ".json")
        if not path.exists():
            return None
        lease = Lease(**json.loads(path.read_text()))
        if lease.id != name:
            raise Failure("conflict")
        return lease

    def save(self, lease: Lease):
        temporary = self.root / (lease.id + ".tmp")
        with temporary.open("w") as handle:
            json.dump(asdict(lease), handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.root / (lease.id + ".json"))
        fd = os.open(self.root, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def reserve(self, lease: Lease, limit: int):
        if type(limit) is not int or limit < 1:
            raise Failure("invalid_config", "preflight")
        with self.lock("admission", wait=True):
            used = sum(not json.loads(p.read_text())["closed"] for p in self.root.glob("oc-*.json"))
            if used >= limit:
                raise Failure("capacity", "preflight")
            # An interruption after this fsync is always ambiguous, even without
            # a request ID. A replay must never submit again.
            self.save(lease)


class Manager:
    def __init__(self, journal: Journal, backend: Backend):
        self.db, self.sky = journal, backend

    def execute(self, op: dict, start=None) -> dict:
        name = op["id"]
        if not re.fullmatch("oc-[0-9a-f]{26}", name):
            raise Failure("conflict")
        with self.db.lock(name):
            lease = self.db.read(name)
            action, prior = op["action"], op.get("prior")
            if prior is not None and (not lease or prior != lease.identity):
                raise Failure("conflict")
            if action == "allocate":
                if lease is None:
                    spec = op["spec"]
                    try:
                        lease = Lease(name, spec, self.sky.admit(spec))
                        if self.sky.requests(lease, "launch") or not self.sky.observe(lease).absent:
                            raise Failure("conflict")
                        # Only the actual POST is ambiguous on interruption. Resource
                        # construction and local SDK validation cannot own a slot.
                        submit = self.sky.prepare(lease)
                        self.db.reserve(lease, op["maxActive"])
                    except Failure as error:
                        if error.code in ("capacity", "offline", "invalid_config"):
                            raise Failure(error.code, "preflight", unsubmitted=True) from None
                        raise
                    try:
                        lease.launch = submit()
                    except Exception:
                        # The remote server may have accepted the POST.
                        self.recover(lease)
                    self.db.save(lease)
                if lease.closed or lease.stopping:
                    raise Failure("closed" if lease.closed else "cleanup")
                if lease.spec != op["spec"]:
                    raise Failure("conflict")
                if not lease.identity:
                    self.recover(lease)
                    if self.sky.settle(lease.launch) != "SUCCEEDED":
                        raise Failure("launch_failed", "submit")
                return self.active(lease)
            if lease is None:
                if action == "inspect":
                    return {"status": "unknown"}
                if action == "destroy" and self.sky.untracked_absent(name):
                    # An interrupted preflight never got as far as reservation.
                    # Close under the same lock so a late replay cannot launch.
                    self.db.save(Lease(name, {}, {}, stopping=True, closed=True))
                    return {"status": "destroyed"}
                raise Failure("uncertain")
            if lease.closed:
                return {"status": "destroyed"}
            if action == "destroy":
                return self.destroy(lease)
            if lease.stopping:
                return {"status": "unknown"}
            if not lease.identity:
                # A host can inspect after an interrupted POST, before it has
                # received any receipt. Never resubmit or wait during inspection.
                if action != "inspect":
                    raise Failure("conflict")
                self.recover(lease)
                if self.sky.request_state(lease.launch) != "SUCCEEDED":
                    return {"status": "unknown"}
                return self.active(lease)
            if action == "start" and prior:
                active = self.active(lease)
                start(lease.identity, op["input"])
                return active
            if action == "inspect":
                observed = self.sky.observe(lease, verify=True)
                if observed.absent:
                    lease.closed = True
                    self.db.save(lease)
                    return {"status": "destroyed"}
                if observed.environment and observed.pod == lease.identity:
                    return {"status": "active", "identity": observed.pod}
                return {"status": "unknown"}
            raise Failure("conflict")

    def recover(self, lease: Lease):
        if lease.launch:
            return
        matches = self.sky.requests(lease, "launch")
        if len(matches) != 1:
            raise Failure("uncertain", "submit")
        lease.launch = matches[0]
        self.db.save(lease)

    def active(self, lease: Lease) -> dict:
        observed = self.sky.observe(lease, verify=True)
        if not observed.environment or not observed.pod:
            raise Failure("uncertain", "status")
        if lease.identity and lease.identity != observed.pod:
            raise Failure("conflict")
        if not lease.identity:
            lease.identity = observed.pod
            self.db.save(lease)
        return {"status": "active", "identity": observed.pod}

    def observe_cleanup(self, lease: Lease) -> Observation:
        observed = self.sky.observe(lease)
        if observed.pod:
            # A pod can first appear during teardown, and its container
            # identifiers can arrive later. Fence every retry with what we saw.
            previous = lease.cleanup_identity
            lease.bind_cleanup(observed.pod)
            if lease.cleanup_identity != previous:
                self.db.save(lease)
        return observed

    def destroy(self, lease: Lease) -> dict:
        lease.stopping = True
        self.db.save(lease)
        if not lease.identity:
            self.recover(lease)
            # A SkyPilot cancellation becomes visible before its child exits.
            # Let an accepted launch settle within the client's destroy budget.
            if self.sky.settle(lease.launch) not in ("SUCCEEDED", "FAILED"):
                raise Failure("cleanup", "submit")
        observed = self.observe_cleanup(lease)
        if observed.environment:
            if not lease.down:
                existing = [r for r in self.sky.requests(lease, "down")
                            if r not in lease.failed_down]
                if len(existing) > 1 or (lease.pending_down and not existing):
                    raise Failure("cleanup", "destroy")
                if existing:
                    lease.down = existing[0]
                else:
                    lease.pending_down = True
                    self.db.save(lease)
                    lease.down = self.sky.down(lease)
                lease.pending_down = False
                self.db.save(lease)
            state = self.sky.settle(lease.down)
            observed = self.observe_cleanup(lease)
            if state == "FAILED" and observed.environment:
                lease.failed_down.append(lease.down)
                lease.down = None
                self.db.save(lease)
            if state != "SUCCEEDED" and not observed.absent:
                raise Failure("cleanup", "destroy")
        deadline = time.monotonic() + 45
        while not observed.absent:
            if time.monotonic() >= deadline:
                raise Failure("cleanup", "absent")
            time.sleep(1)
            observed = self.observe_cleanup(lease)
        lease.closed = True
        self.db.save(lease)
        return {"status": "destroyed"}
