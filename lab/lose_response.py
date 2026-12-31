"""Terminate after a real SkyPilot acceptance, before saving its request ID."""
import json
import os
from pathlib import Path
import secrets
import sys

ROOT = Path(__file__).resolve().parent.parent
assert Path.home() == ROOT / "skyhome"
sys.path.insert(0, str(ROOT / "gateway/sky-plugin/bridge"))
from leases import Journal, Manager
from sky_backend import SkyBackend


class LostResponse(SkyBackend):
    def submit(self, lease, task):
        request_id = super().submit(lease, task)
        print(json.dumps({"accepted": request_id}), flush=True)
        os._exit(77)


if __name__ == "__main__":
    os.umask(0o077)
    cfg = json.loads((ROOT / "oc-state/openclaw.json").read_text())
    plugin = cfg["plugins"]["entries"]["skypilot"]["config"]
    op = {"id": "oc-" + secrets.token_hex(13), "action": "allocate",
          "maxActive": plugin["maxActive"],
          "spec": {**cfg["cloudWorkers"]["profiles"]["local"]["settings"],
                   "image": plugin["workerImage"]}}
    (ROOT / "setup/lost.json").write_text(json.dumps(op))
    Manager(Journal(Path.home() / ".oc-leases"), LostResponse()).execute(op)
    raise AssertionError("Expected abrupt process exit")
