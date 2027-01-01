"""Host and Gateway CLI accounting tests. No network or writes."""
import json
import io
from contextlib import redirect_stdout
from pathlib import Path
import unittest
from unittest import mock
import subprocess
import tempfile
import hashlib
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import capacity
from capacity_reporter import amount, reservations, snapshot, worker_requests
from capacity import size

SUMMARY = """Non-terminated Pods:          (61 in total)
  Namespace                 Name     CPU Requests
  Omitted                   Omitted  5192m (74%)
Allocated resources:
  (Total limits may be over 100 percent, i.e., overcommitted.)
  Resource           Requests          Limits
  --------           --------          ------
  cpu                5192m (74%)       39450m (563%)
  memory             20807Mi (41%)     77781Mi (154%)
  ephemeral-storage  3Gi (0%)          3Gi (0%)
  hugepages-2Mi      0 (0%)            0 (0%)
"""


class OperatorTests(unittest.TestCase):
    def test_preview_explains_why_two_kinds_of_jobs_are_queued(self):
        jobs = [dict(machineClass="one", site="pool-b", possible=True),
                dict(machineClass="two", site=None, possible=True, plannedSite="pool-a", wait="controller"),
                dict(machineClass="three", site=None, possible=True),
                dict(machineClass="four", site=None, possible=False)]
        with redirect_stdout(io.StringIO()) as text:
            capacity.print_report(dict(sites={}, jobs=jobs, controller=dict(freeBytes=1200000000, launchBytes=1073741824)))
        self.assertIn("one -> pool-b", text.getvalue())
        self.assertIn("two -> waiting for startup memory (pool-a)", text.getvalue())
        self.assertIn("three -> waiting for site capacity", text.getvalue())
        self.assertIn("four -> exceeds all sites", text.getvalue())

    def test_queued_requests_cancel_once_and_never_duplicate_a_lost_dispatch(self):
        row = {"key": "agent:main:dashboard:queue", "sessionId": "controlled", "placement": {"state":"local"}}
        name = "cpu-0.875-ram-4.5-scratch-6"
        with tempfile.TemporaryDirectory() as root, mock.patch.object(capacity, "QUEUE", Path(root)), \
             mock.patch.object(capacity, "sync_dir", create=True), \
             mock.patch.object(capacity, "queue_lock", create=True, return_value=mock.MagicMock()):
            key = row["key"]
            ticket = capacity.enqueue(row, name)
            self.assertEqual(ticket, capacity.enqueue(row, name))
            self.assertTrue(ticket.name.startswith(hashlib.sha256(key.encode()).hexdigest()))
            self.assertEqual(capacity.report_ticket(ticket)["dispatchStatus"], "queued")
            with self.assertRaises(ValueError):
                capacity.enqueue(row, "profile")
            self.assertTrue(capacity.cancel(ticket))
            self.assertFalse(capacity.cancel(ticket))
            next_ticket = capacity.enqueue(row, name)
            self.assertNotEqual(next_ticket, ticket)
            (next_ticket/"queued.json").rename(next_ticket/"sending.json")
            self.assertFalse(capacity.cancel(next_ticket))
            self.assertIsNone(capacity.report_ticket(next_ticket)["submitted"])
            self.assertEqual(capacity.enqueue(row, name), next_ticket)
            (next_ticket/"result.json").write_text('{"submitted":true,"dispatchStatus":"active"}')
            row["placement"].update(state="reclaimed",generation=8)
            third = capacity.enqueue(row, "profile")
            self.assertNotEqual(next_ticket, third)
            self.assertEqual(capacity.latest(key), third)

    def test_cli_only_needs_session_reads(self):
        with mock.patch.object(capacity.shutil, "which", return_value=str(Path.cwd() / "openclaw")), \
             mock.patch.object(capacity.subprocess, "run") as call:
            call.return_value.stdout = b'{"ok":true}'
            params = {"key": "agent:main:dashboard:test"}
            self.assertTrue(capacity.gateway("sessions.describe", params, 45)["ok"])
            cmd = call.call_args.args[0]
            self.assertEqual(cmd[:4], [str(Path.cwd() / "openclaw"), "gateway", "call", "sessions.describe"])
            self.assertEqual(json.loads(cmd[-1]), params)
            self.assertNotIn("--admin", cmd)
            for method in ("sessions.dispatch", "sessions.delete", "sessions.patch"):
                with self.assertRaises(ValueError):
                    capacity.gateway(method, params, 45)
            call.assert_called_once()

    def test_gateway_timeout_is_never_repeated(self):
        with mock.patch.object(capacity.shutil, "which", return_value=str(Path.cwd() / "openclaw")), \
             mock.patch.object(capacity.subprocess, "run", side_effect=subprocess.TimeoutExpired("gateway", 45)) as call:
            with self.assertRaises(subprocess.TimeoutExpired):
                capacity.gateway("sessions.describe", {"key": "test"}, 45)
            call.assert_called_once()

    def test_host_accounting(self):
        requests = reservations(SUMMARY)
        self.assertEqual(requests, dict(cpu=5192, memory=21817720832, pods=61, **{"ephemeral-storage":3221225472}))
        self.assertEqual(reservations(SUMMARY.replace("20807Mi", "5955423488"))["memory"], 5955423488)
        self.assertEqual(reservations(SUMMARY.replace("3Gi", "6400047Ki"))["ephemeral-storage"], 6400047 * 1024)
        for b in [SUMMARY.replace("5192m (74%)", "?"), SUMMARY.replace("20807Mi", "-1Mi"), SUMMARY[:120], SUMMARY + SUMMARY]:
            with self.assertRaises(ValueError):
                reservations(b)

    def test_headroom_and_readiness(self):
        total = 1000 * 10**9
        def resources(cpu, gb, disk, pods):
            return {"cpu": cpu, "memory": gb*10**9, "ephemeral-storage": disk*10**9, "pods": pods}
        r = dict(at=100, ready=1, allocatable=resources(8000, 64, 900, 100),
                 available=resources(6000, 48, 500, 90), requests=resources(2000, 16, 100, 10),
                 filesystemFree=600*10**9, filesystemReserved=100*10**9)
        node = {"status": {"conditions": [{"type": "Ready", "status": "True"}],
                           "allocatable": {k: str(v) + ("m" if k == "cpu" else "")
                                           for k,v in r["allocatable"].items()},
                           "capacity": {"ephemeral-storage": str(total)}}, "spec": {}}
        def probe(free=r["filesystemFree"],vol=total):
            return snapshot(node, r["requests"], vol, free, r["at"])
        self.assertEqual(probe(), {**r, "pool": r["available"]})
        pod = dict(metadata=dict(uid="ephemeral"), status=dict(phase="Running"), spec=dict(
            containers=[dict(resources=dict(requests={"cpu": "875m", "memory": "4500M", "ephemeral-storage": "6G"}))]))
        worker = worker_requests([pod])
        combined = dict(r["requests"])
        for key, value in worker["ephemeral"].items():
            combined[key] += value
        actual = snapshot(node, combined, total, r["filesystemFree"], r["at"], worker)
        self.assertEqual(actual["available"]["cpu"], r["available"]["cpu"] - 875)
        self.assertEqual(actual["pool"], r["available"])
        self.assertNotIn("ephemeral\"", json.dumps(actual))
        with self.assertRaises(ValueError):
            snapshot(node, dict(r["requests"], pods=0), total, r["filesystemFree"], r["at"], worker)
        pod["spec"]["initContainers"] = [{}]
        with self.assertRaises(ValueError):
            worker_requests([pod])
        self.assertEqual(probe(r["filesystemReserved"]-1)["available"]["ephemeral-storage"], 0)
        self.assertEqual(probe(r["filesystemReserved"]+1)["available"]["ephemeral-storage"], 1)
        with self.assertRaises(ValueError):
            probe(vol=total+1)
        node["spec"]["unschedulable"] = True
        self.assertEqual(probe()["ready"], 0)
        node["spec"].clear()
        node["spec"]["taints"] = [{"effect":"NoSchedule"}]
        self.assertEqual(probe()["ready"], 0)
        node["spec"].clear()
        node["status"]["conditions"].append({"type":"DiskPressure","status":"True"})
        self.assertEqual(probe()["ready"], 0)

    def test_scale(self):
        for qty,expect in [("1000m",1000),("875m",875),("0.0005",1),("0.001",1),("7",7000)]:
            self.assertEqual(amount(qty,"cpu",True),expect)
        for qty,expect in [("7000000000",7000000000),("2Gi",2<<30),("4G",4*10**9),("1Ki",1024),("0",0)]:
            self.assertEqual(amount(qty,"memory",True),expect)

    def test_cli(self):
        defaults = dict(cpus=1,memoryGb=3)
        self.assertEqual(size("profile",defaults),defaults)
        self.assertEqual(size("ram-8",defaults),dict(cpus=1,memoryGb=8))
        self.assertEqual(size("cpu-0.875-ram-4.5-scratch-6",defaults),dict(cpus=.875,memoryGb=4.5,scratchGb=6))
        for s in ["", "pool-a","cpu-0","scratch--1","scratch-1.1","cpu-0.0001","cpu-2-ram-nan","cpu-2-cpu-3","cpu-3-","ram-3-cpu-1","cpu-01","ram-1e2","ram-4\n","scratch-0","cpu-1-ssh-example"]:
            with self.assertRaises(ValueError):
                size(s,defaults)
        self.assertEqual(defaults,dict(cpus=1,memoryGb=3))

if __name__ == "__main__":
    unittest.main()
