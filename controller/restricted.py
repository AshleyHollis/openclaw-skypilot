"""One stdio request, no caller-supplied executable, context or image."""
from contextlib import contextmanager
from functools import cache
import os
import fcntl
import http.client
import json
import re
from decimal import Decimal
from pathlib import Path
import signal
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent / "bridge"))
sys.path.insert(0, str(ROOT))
from main import Failure, Journal, serve
from controller_settings import load


@cache
def settings():
    try:
        return load(Path.home() / ".sky/openclaw-controller.json")
    except (OSError, ValueError):
        raise Failure("invalid_config", "preflight") from None


# Charge transient SDK work separately from worker requests. The running
# API and its executor pool occupy about 1.5 GiB. A cold launch adds a
# client, API subprocesses, kubectl and a provisioning subprocess tree.
STANDING = 1536 << 20
CHARGE = {k: mib << 20 for k, mib in dict(capacity=128, inspect=320, start=320,
                                           destroy=640, allocate=1024).items()}


def memory():
    cg = Path("/sys/fs/cgroup")
    limit = (cg / "memory.max").read_text().strip()
    return (int(limit) if limit != "max" else None), int((cg / "memory.current").read_text())


def headroom(journal):
    # Caller holds controller.lock. The OS drops each file lock even if
    # the command channel dies. Ignore and remove any abandoned records.
    reserved = STANDING
    for path in journal.root.glob("control-*"):
        with path.open() as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                reserved += CHARGE[f.read()]
            else:
                path.unlink()
    limit, used = memory()
    free = max(0, limit - max(used, reserved)) if limit is not None else None
    return dict(freeBytes=free, launchBytes=CHARGE["allocate"], extraBytes=max(0, used - STANDING))


@contextmanager
def budget(journal, request):
    def sample():
        with journal.lock("controller", wait=True):
            return headroom(journal)

    action = request["action"]
    deadline = time.monotonic() + request["budgetSeconds"]
    while True:
        with journal.lock("controller", wait=True):
            free = headroom(journal)["freeBytes"]
            if free is None or free >= CHARGE[action]:
                f = tempfile.NamedTemporaryFile(mode="w", prefix="control-", dir=journal.root)
                fcntl.flock(f, fcntl.LOCK_EX)
                f.write(action)
                f.flush()
                break
        # A new operation can queue again. Replays, inspection and cleanup
        # always retain ownership and wait for the existing deadline.
        if action == "allocate" and request.get("prior") is None:
            name = request["id"]
            if not isinstance(name, str) or not re.fullmatch("oc-[0-9a-f]{26}", name):
                raise Failure("conflict")
            with journal.lock(name):
                if journal.read(name) is None:
                    raise Failure("capacity", "preflight", unsubmitted=True)
        if time.monotonic() + 1 >= deadline:
            raise Failure("busy", "preflight")
        time.sleep(0.25)
    try:
        yield sample
    finally:
        with journal.lock("controller", wait=True):
            f.close()


def valid_size(n):
    if type(n) not in (float, int) or not 0 < n <= 9007199254740.991:
        return False
    return Decimal(str(n)).as_tuple().exponent >= -3


def valid_resources(spec):
    return (isinstance(spec, dict) and not spec.keys() - {"cpus", "memoryGb", "scratchGb"}
            and valid_size(spec.get("cpus")) and valid_size(spec.get("memoryGb"))
            and ("scratchGb" not in spec or
                 (type(spec["scratchGb"]) is int and 1 <= spec["scratchGb"] < 2**53)))


def valid_allocation(op):
    # Only numeric sizes cross this boundary. The ordered sites, namespace,
    # credentials, image and security context belong to the controller.
    spec = op.get("spec")
    mode = op.get("maxActive")
    return (((type(mode) is int and mode > 0) or
             mode == "capacity")
            and isinstance(spec, dict)
            and spec.get("image") == settings()["workerImage"]
            and valid_resources({k: v for k, v in spec.items() if k != "image"}))


def restricted(stream):
    signal.alarm(15)
    raw = stream.read(131073)
    if len(raw) > 131072:
        raise Failure("invalid_config", "preflight")
    op = json.loads(raw)
    if op.get("action") == "capacity":
        if (set(op) - {"version", "action", "budgetSeconds", "jobs", "leaseIds", "starting"}
                or not isinstance(op.get("jobs"), list) or not all(map(valid_resources, op["jobs"]))):
            raise Failure("invalid_config", "preflight")
        if "starting" in op:
            if not isinstance(op["starting"], list) or "leaseIds" in op:
                raise Failure("invalid_config", "preflight")
            for record in op["starting"]:
                if (not isinstance(record, dict) or type(record.get("sinceMs")) is not int
                        or not 0 < record["sinceMs"] < 2**53
                        or not valid_resources({k: v for k, v in record.items() if k != "sinceMs"})):
                    raise Failure("invalid_config", "preflight")
        if "leaseIds" in op:
            ids = op["leaseIds"]
            if (not isinstance(ids, list) or len(ids) != len(op["jobs"])
                    or any(not isinstance(i, str) or not re.fullmatch("oc-[0-9a-f]{26}", i) for i in ids)
                    or len(set(ids)) != len(ids)):
                raise Failure("invalid_config", "preflight")
        return op
    if op.get("action") not in ("allocate", "start", "inspect", "destroy"):
        raise Failure("invalid_config", "preflight")
    if op["action"] == "allocate":
        if not valid_allocation(op):
            raise Failure("invalid_config", "preflight")
        # A command channel can succeed while forwarding is unavailable.
        # Refuse new work in that case. Keep inspect and teardown available.
        conn = http.client.HTTPConnection("127.0.0.1", settings()["readyPort"], timeout=3)
        try:
            conn.request("GET", "/readyz")
            if conn.getresponse().status != 200:
                raise Failure("offline", "entry")
        except (OSError, http.client.HTTPException):
            raise Failure("offline", "entry") from None
        finally:
            conn.close()
    return op


def dispatch(request, start):
    journal = Journal(Path.home() / ".oc-leases")
    with budget(journal, request) as control:
        from placement import execute
        from sdk_client import session
        with session(journal) as channel:
            return execute(request, start, settings()["sites"], control, channel)


if __name__ == "__main__":
    if not os.getuid() or os.getuid() != os.geteuid():
        raise PermissionError("Use the dedicated, unprivileged controller account")
    serve(restricted, handler=dispatch)
