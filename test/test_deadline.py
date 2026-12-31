"""Reproduce a detached bridge that outlives its original Gateway."""
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

BRIDGE = Path(__file__).resolve().parents[1] / "bridge"
sys.path.insert(0, str(BRIDGE))
import main
from leases import Journal


class BridgeDeadline(unittest.TestCase):
    def test_unbounded_deadline_rejected(self):
        for seconds in (None, True, -1, 0, 86401, 0.5):
            with self.assertRaises(main.Failure):
                main.arm_deadline(seconds)

    def test_gateway_death_during_pending_request_releases_lock(self):
        # The child inherits a pipe to this supervisor. The pipe and the
        # flock must close after the direct parent has exited.
        with TemporaryDirectory() as d:
            code = """
import os, sys, time, subprocess
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import main
from leases import Journal
if os.fork():
    os._exit(77)
os.setsid()
main.arm_deadline(1)
with Journal(Path(sys.argv[2])).lock("test"):
    subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(12)"])
    print("pending", flush=True)
    time.sleep(12)
"""
            result = subprocess.run([sys.executable, "-I", "-B", "-c", code, str(BRIDGE), d],
                                    capture_output=True, timeout=6)
            self.assertEqual(result.returncode, 77)
            self.assertEqual(result.stdout, b"pending\n")
            with Journal(Path(d)).lock("test"):
                pass
