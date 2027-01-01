"""One private stdio exchange. Never put credentials in a SkyPilot task."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from leases import Failure, Journal, Manager


def start(identity: dict, payload: dict, deadline: float):
    # The image owns the bootstrap program. It checks its Downward API UID
    # before reading a single byte of the grant.
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise Failure("timeout", "entry")
    result = subprocess.run([
        "kubectl", "--context", identity["context"], "-n", identity["namespace"],
        "exec", "-i", identity["pod"], "-c", "ray-node", "--",
        "/usr/bin/setpriv", "--reuid=1000", "--regid=1000", "--clear-groups",
        "--no-new-privs", "/usr/bin/python3", "-I", "/opt/oc-node/bootstrap.py",
        identity["uid"],
    ], input=json.dumps(payload).encode(), capture_output=True, timeout=remaining)
    phase = result.stdout.decode("ascii", errors="replace").strip()
    if result.returncode or phase != "started":
        raise Failure("bootstrap", phase if phase in {
            "verify", "download", "archive", "runtime", "plugins", "codex", "connect",
        } else "entry")


def arm_deadline(seconds: int):
    # A dead Gateway can no longer cancel its detached stdio child. Bound
    # the process even inside an SDK poll or a blocked port-forward.
    if type(seconds) is not int or seconds < 1 or seconds > 86400:
        raise Failure("invalid_config")
    if os.getpgrp() != os.getpid():
        os.setpgid(0, 0)
    signal.signal(signal.SIGALRM, lambda *_: os.killpg(os.getpid(), signal.SIGKILL))
    signal.alarm(seconds + 1)
    return time.monotonic() + seconds


def execute(request, start_node) -> dict:
    from sky_backend import SkyBackend
    return Manager(Journal(Path.home() / ".oc-leases"), SkyBackend()).execute(request, start_node)


def run(read_request, handler=execute) -> dict:
    os.umask(0o077)
    request = read_request(sys.stdin)
    if request.get("version") != 1:
        raise Failure("invalid_config")
    timeout = request["budgetSeconds"]
    deadline = arm_deadline(timeout)
    return handler(request, lambda identity, payload: start(identity, payload, deadline))


def serve(read_request=json.load, *, handler=execute):
    # The SDK can print status to stdout and include server output in errors.
    # Keep a separate, close-on-exec protocol descriptor.
    response = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)
    try:
        result = run(read_request, handler)
    except Failure as error:
        result = {"error": error.code, "stage": error.stage, "unsubmitted": error.unsubmitted}
    except Exception:
        result = {"error": "uncertain", "stage": "status"}
    with response:
        json.dump({"version": 1, **result}, response)


if __name__ == "__main__":
    serve()
