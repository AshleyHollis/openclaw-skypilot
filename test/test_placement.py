"""Run with the controller's Python and the provider bridge alongside this module."""
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import io
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "controller"))
import restricted as guard
from leases import Failure, Journal, Lease
import placement as p

SMALL = dict(cpus=0.875, memoryGb=4.5, scratchGb=6)
LARGE = dict(cpus=2.5, memoryGb=6, scratchGb=14)
A, B = "oc-" + "a" * 26, "oc-" + "b" * 26
SETTINGS = {"pool-a": dict(uid="q0", diskRequest=8 << 30, diskLimit=20 << 30),
            "pool-b": dict(uid="q1", local=True, diskRequest=0, diskLimit=0)}


def reports():
    snapshots = {}
    for (site, conf), cpu, memory, disk in zip(SETTINGS.items(), (6240, 1808),
                                               (19926867968, 30958836736), (62, 1419)):
        available = dict(cpu=cpu, memory=memory, pods=27, **{"ephemeral-storage": disk * 10**9})
        sample = dict(at=int(time.time()), ready=1, available=available, pool=available,
                      allocatable=dict(available, cpu=7000, pods=110))
        hard = {}
        for kind in ("requests", "limits"):
            hard.update({kind + "." + k: v for k, v in
                         (("cpu", "7"), ("memory", "50Gi"), ("ephemeral-storage", "1450G"))})
        snapshots[site] = dict(metadata=dict(uid=conf["uid"], annotations={p.TAG: json.dumps(sample)}),
                               spec=dict(hard=hard), status=dict(hard=hard, used=dict.fromkeys(hard, "0")))
    return snapshots


class PlannerTest(unittest.TestCase):
    def setUp(self):
        self.data = reports()
        self.sites = {k: p.site(q, SETTINGS[k], int(time.time())) for k, q in self.data.items()}

    def test_physical_headroom_packs_both_sites_and_defers_only_excess(self):
        plan = p.match(dict.fromkeys(range(8), SMALL), self.sites)
        self.assertEqual([plan[i]["site"] for i in range(8)],
                         ["pool-a"] * 4 + ["pool-b"] * 2 + [None, None])
        self.assertEqual(self.sites["pool-a"]["memoryBytes"], 19926867968)

    def test_place_constrained_job_even_when_smaller_was_first(self):
        for keys in ((A, B), (B, A)):
            jobs = {k: SMALL if k == A else dict(LARGE, cpus=5.5) for k in keys}
            r = p.match(jobs, self.sites, 2)
            self.assertEqual(list(r), [B, A])
            self.assertEqual(r[B], dict(eligible=["pool-a"], site="pool-a"))
            self.assertEqual(r[A], dict(eligible=list(SETTINGS), site="pool-b"))

    def test_largest_demand_gets_preferred_site_then_fifo_on_tie(self):
        r = p.match({A: SMALL, B: dict(cpus=1.25, memoryGb=16, scratchGb=20)}, self.sites, 2)
        self.assertEqual(r[B]["site"], "pool-a")
        self.assertEqual(r[A]["site"], "pool-b")
        self.assertEqual(p.match({A: SMALL, B: SMALL}, self.sites, 2)[A]["site"], "pool-a")

    def test_job_restriction_never_disappears_or_spreads_to_other_jobs(self):
        for restricted, other in ((A, B), (B, A)):
            for selected, alternate in (("pool-a", "pool-b"), ("pool-b", "pool-a")):
                jobs = {A: SMALL, B: SMALL}
                r = p.match(jobs, self.sites, 2, eligibility={restricted: {selected: "key"}})
                self.assertEqual(r[restricted]["site"], selected)
                self.assertEqual(r[other]["site"], "pool-a")
                self.assertEqual(r[other]["eligible"], list(SETTINGS))
                blocked = p.match(jobs, self.sites, 2, eligibility={restricted: {}})
                self.assertIsNone(blocked[restricted]["site"])
                self.assertEqual(blocked[other]["site"], "pool-a")

    def test_limits_and_capacity_exhaustion(self):
        storage_job = dict(cpus=1.808, memoryGb=30.958, scratchGb=1419)
        r = p.match({A: storage_job, B: LARGE}, self.sites, 2)
        self.assertEqual(r[A]["site"], "pool-b")
        self.assertEqual(r[B]["site"], "pool-a")
        for change in (dict(cpus=1.809), dict(memoryGb=30.959), dict(scratchGb=1420)):
            self.assertFalse(p.match({A: {**storage_job, **change}}, self.sites, 2)[A]["eligible"])
        self.assertIsNone(p.match({A: SMALL}, self.sites, 0)[A]["site"])
        self.assertIsNone(p.match({A: SMALL, B: LARGE}, self.sites, 1)[A]["site"])

    def test_failures_and_defaults(self):
        q = self.data["pool-a"]
        conf, now = SETTINGS["pool-a"], int(time.time())
        q["status"]["used"]["limits.ephemeral-storage"] = "1438G"
        site = p.site(q, conf, now)
        self.assertFalse(site["defaultDiskFits"])
        self.assertEqual(site["scratchBytes"], 12 * 10**9)
        self.assertIsNone(p.match({A: dict(cpus=1, memoryGb=3)}, {"x": site}, 1)[A]["site"])
        self.assertEqual(p.match({A: SMALL}, {"x": site}, 1)[A]["site"], "x")
        q["status"]["hard"]["pods"] = q["spec"]["hard"]["pods"] = "1"
        q["status"]["used"]["pods"] = "1"
        self.assertEqual(p.site(q, conf, now)["state"], "busy")
        self.assertEqual(p.site(q, conf, now + 100)["state"], "stale")
        self.assertEqual(p.site(q, conf, now - 100)["state"], "stale")
        q["metadata"]["annotations"].clear()
        self.assertEqual(p.site(q, conf, now)["state"], "missing")
        with self.assertRaisesRegex(Failure, "invalid_config"):
            p.site(q, SETTINGS["pool-b"], now)

    def test_reservation_released_on_exit_and_durable_lease_counted_once(self):
        with tempfile.TemporaryDirectory() as root:
            j = Journal(Path(root))
            with p.waiting(j, A, SMALL) as (f, ticket):
                with p.waiting(j, B, LARGE):
                    q, slots = p.inventory(j, self.sites, 2)
                    self.assertEqual(q, {A: SMALL, B: LARGE})
                    self.assertEqual(slots, 2)
                    p.write_ticket(f, dict(ticket, site="pool-b"))
                    q, slots = p.inventory(j, self.sites, 2)
                    self.assertEqual((q, slots), ({B: LARGE}, 1))
                    self.assertEqual(self.sites["pool-b"]["cpuMillis"], 933)
                    j.save(Lease(A, SMALL, {"pool-b": "x"}))
                    self.assertEqual(p.inventory(j, self.sites, 2), ({B: LARGE}, 1))
                    self.assertEqual(self.sites["pool-b"]["cpuMillis"], 933)
            self.assertEqual(list(p.pending(j)), [])
            # Simulate a process killed with a partial temporary file.
            (j.root / ("placing-" + B)).write_text("{")
            self.assertEqual(p.inventory(j, self.sites, 2), ({}, 1))
            j.save(Lease(A, SMALL, {"pool-b": "x"}, closed=True))
            self.assertEqual(p.inventory(j, self.sites, 2), ({}, 2))
            self.assertEqual(self.sites["pool-b"]["cpuMillis"], 1808)

    def test_ticket_journal_pod_and_quota_count_once(self):
        ctx = "pool-a"
        q = self.data[ctx]
        with tempfile.TemporaryDirectory() as root:
            j = p.ResourceJournal(Path(root))
            with p.waiting(j, A, SMALL) as (f, ticket):
                p.write_ticket(f, dict(ticket, site=ctx))
                lease = Lease(A, SMALL, {ctx: "key"})
                j.reserve(lease, "capacity")
            resources = {"cpu": "875m", "memory": "4500M", "ephemeral-storage": "6G"}
            pod = {"metadata": {"labels": {"oc-lease": A, "oc-run": lease.tag}},
                   "spec": {"containers": [{"resources": dict(requests=resources, limits=resources)}]},
                   "status": {"phase": "Running"}}
            for prefix in ("requests", "limits"):
                for key, value in resources.items():
                    q["status"]["used"][prefix + "." + key] = value
            for observed in ([pod], []):
                self.sites[ctx] = p.site(q, SETTINGS[ctx], int(time.time()), observed)
                p.inventory(j, self.sites)
                self.assertEqual(self.sites[ctx]["cpuMillis"], 5365)
                self.assertEqual(self.sites[ctx]["podHeadroom"], 26)
                self.assertEqual(self.sites[ctx]["scratchBytes"], 56 * 10**9)
            with p.waiting(j, B, LARGE) as (f, ticket):
                p.write_ticket(f, dict(ticket, site=ctx))
                p.inventory(j, self.sites)
                self.assertEqual(self.sites[ctx]["cpuMillis"], 2865)
            pod["metadata"]["labels"]["oc-run"] = "different"
            self.sites[ctx] = p.site(q, SETTINGS[ctx], int(time.time()), [pod])
            p.inventory(j, self.sites)
            self.assertEqual(self.sites[ctx]["cpuMillis"], 4490)

    def test_default_and_explicit_disk_and_pod_headroom(self):
        primary = self.data["pool-a"]
        for kind in ("requests", "limits"):
            primary["spec"]["hard"][kind + ".ephemeral-storage"] = "62G"
        state = p.site(primary, SETTINGS["pool-a"], int(time.time()))
        jobs = dict.fromkeys(range(5), dict(cpus=0.25, memoryGb=1))
        plan = p.match(jobs, {"one": state})
        self.assertEqual([x["site"] for x in plan.values()], ["one", "one", None, None, None])
        jobs = dict.fromkeys(range(5), dict(cpus=0.25, memoryGb=1, scratchGb=15))
        self.assertEqual(sum(v["site"] is not None for v in p.match(jobs, {"one": state}).values()), 4)
        small = dict.fromkeys(range(100), dict(cpus=.001, memoryGb=.001, scratchGb=1))
        self.assertEqual(sum(v["site"] is not None for v in p.match(small, self.sites).values()), 54)

    def test_real_admission_uses_headroom_and_picks_other_site(self):
        with tempfile.TemporaryDirectory() as root, ExitStack() as stack:
            b = p.PlacementBackend.__new__(p.PlacementBackend)
            b.journal, b.stack, b.name, b.limit = Journal(Path(root)), stack, A, 2
            b.contexts, b.namespace, b.sites = list(SETTINGS), "workers", SETTINGS
            def read(ctx, ns, kind):
                if kind == "pods":
                    return []
                self.assertEqual(kind, "resourcequota")
                return [self.data[ctx]]
            with patch("placement.read", read), patch("sky_backend.read", read), p.waiting(b.journal, B, dict(LARGE, cpus=5.5)):
                self.assertEqual(list(b.admit(SMALL)), ["pool-b"])

    def test_storage_only_disk_request_keeps_primary_available_to_other_claims(self):
        # This job's scratch request exceeds the first pool's hard quota. Removing
        # the first pool from the survey would give both jobs only one option.
        disk = dict(cpus=0.5, memoryGb=3, scratchGb=100)
        primary = self.data["pool-a"]
        for group in ("requests", "limits"):
            primary["spec"]["hard"][group + ".ephemeral-storage"] = "62G"
        for name, own, other, expected in ((B, disk, SMALL, "pool-b"),
                                           (A, SMALL, disk, "pool-a")):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as root, ExitStack() as stack:
                b = p.PlacementBackend.__new__(p.PlacementBackend)
                b.journal, b.stack, b.name, b.limit = Journal(Path(root)), stack, name, 2
                b.contexts, b.namespace, b.sites = list(SETTINGS), "workers", SETTINGS
                def read(ctx, ns, kind):
                    if kind == "pods":
                        return []
                    self.assertEqual(kind, "resourcequota")
                    return [self.data[ctx]]
                with patch("placement.read", read), patch("sky_backend.read", read), \
                        p.waiting(b.journal, A if name == B else B, other):
                    self.assertEqual(list(b.admit(own)), [expected])

    def test_capacity_wire_disallows_external_controls(self):
        query = dict(action="capacity", version=1, jobs=[SMALL], budgetSeconds=40)
        with patch.object(guard, "settings", return_value={"workerImage": "worker:1"}), patch.object(guard.signal, "alarm"):
            self.assertEqual(guard.restricted(io.StringIO(json.dumps(query))), query)
            req = dict(query, leaseIds=[A])
            self.assertEqual(guard.restricted(io.StringIO(json.dumps(req))), req)
            held = dict(SMALL, sinceMs=1700000000000)
            self.assertEqual(guard.restricted(io.StringIO(json.dumps(dict(query, starting=[held]))))["starting"], [held])
            self.assertTrue(guard.valid_allocation(dict(maxActive="capacity", spec=dict(SMALL, image="worker:1"))))
            for extra in (dict(context="abc"), dict(jobs=[dict(SMALL, image="custom")]),
                          dict(starting=[held], leaseIds=[A]), dict(starting=[dict(held, context="pool-b")]),
                          dict(starting=[dict(held, sinceMs=True)]), dict(starting=[dict(held, image="m")]),
                          dict(starting=[dict(held, memoryGb=0)]), dict(starting=[None]), dict(starting="x"),
                          dict(leaseIds=["../../other"]), dict(leaseIds=[B, A]), dict(leaseIds=[False]),
                          dict(jobs=[dict(SMALL, cpus=False)]), dict(jobs=[dict(SMALL, contexts=[])]),
                          dict(jobs=[dict(SMALL, scratchGb=0.5)]), dict(prior={})):
                with self.assertRaisesRegex(Failure, "invalid_config"):
                    guard.restricted(io.StringIO(json.dumps({**query, **extra})))

    def test_controller_budget_is_released_on_exit_and_drops_stale_pids(self):
        with tempfile.TemporaryDirectory() as root, patch.object(guard, "memory", return_value=(6 << 30, 1700 << 20)) as mem:
            j = Journal(Path(root))
            (j.root / "control-orphan").write_text("{")
            with guard.budget(j, dict(action="capacity", budgetSeconds=45)) as observe:
                self.assertEqual(observe()["freeBytes"] // observe()["launchBytes"], 4)
                self.assertFalse((j.root / "control-orphan").exists())
                with ExitStack() as stack:
                    for i in range(4):
                        stack.enter_context(guard.budget(j, dict(action="allocate", id="oc-" + format(i, "026x"), budgetSeconds=10)))
                    self.assertLess(observe()["freeBytes"], observe()["launchBytes"])
                    with self.assertRaisesRegex(Failure, "capacity") as refused:
                        stack.enter_context(guard.budget(j, dict(action="allocate", id=A, budgetSeconds=10)))
                    self.assertTrue(refused.exception.unsubmitted)
                self.assertEqual(observe()["freeBytes"] // observe()["launchBytes"], 4)
                mem.return_value = (6 << 30, 5800 << 20)
                self.assertLess(observe()["freeBytes"], observe()["launchBytes"])
                mem.return_value = (9 << 30, 2000 << 20)
                self.assertGreater(observe()["freeBytes"] // observe()["launchBytes"], 4)
            self.assertFalse(list(j.root.glob("control-*")))

    def test_startup_only_charges_and_unconfirmed_sends_during_a_rescan(self):
        with tempfile.TemporaryDirectory() as root, patch.object(p.Path, "home", return_value=Path(root)), \
                patch("placement.PlacementBackend") as sky:
            b = sky.return_value
            b.contexts, b.namespace = list(SETTINGS), "workers"
            journal = p.ResourceJournal(Path(root) / ".oc-leases")
            def read(ctx, ns, kind):
                return [] if kind == "pods" else [self.data[ctx]]
            def plan(holds, space):
                with patch("placement.read", read):
                    return p.execute(dict(action="capacity", jobs=[SMALL] * 8, starting=holds),
                                     None, SETTINGS, lambda: dict(freeBytes=space << 30, launchBytes=1 << 30))
            prior = dict(SMALL, sinceMs=int(time.time()*1000)-200)
            paused = plan([], 0)
            self.assertFalse(any(x["site"] for x in paused["jobs"]))
            self.assertEqual(sum(x.get("wait")=="controller" for x in paused["jobs"]), 6)
            self.assertEqual(sum(bool(x["site"]) for x in plan([], 4)["jobs"]), 4)
            self.assertEqual(sum(bool(x["site"]) for x in plan([prior]*3, 4)["jobs"]), 1)
            for i in range(3):
                journal.save(Lease("oc-"+format(i, "026x"), SMALL, {"pool-a":"key"}))
            # The controller has now seen all three submissions. The same
            # three holds must no longer debit either site a second time.
            with_receipts = plan([prior]*3, 4)
            self.assertEqual(sum(bool(x["site"]) for x in with_receipts["jobs"]), 3)
            self.assertEqual(sum(bool(x["site"]) for x in plan([], 4)["jobs"]), 3)
            later = dict(prior, sinceMs=int(time.time()*1000)+1000)
            self.assertEqual(sum(bool(x["site"]) for x in plan([later], 4)["jobs"]), 2)
            self.assertNotIn("sinceMs", json.dumps(with_receipts))

    def test_capacity_import_does_not_load_sky_launch_sdk(self):
        import subprocess
        subprocess.run([sys.executable, "-B", "-c",
                        "import sys,restricted,placement;assert not {'sky','kubernetes'} & sys.modules.keys()"],
                       cwd=Path(p.__file__).parent, check=True)

    def test_concurrent_admissions_use_locked_requests_before_quota_catches_up(self):
        with tempfile.TemporaryDirectory() as root:
            journal = p.ResourceJournal(Path(root))
            barrier = Barrier(12)
            def read(ctx, ns, kind):
                if kind == "pods":
                    if ctx == "pool-b":
                        barrier.wait(timeout=15)
                    return []
                return [self.data[ctx]]
            def claim(i):
                with ExitStack() as stack:
                    b = p.PlacementBackend.__new__(p.PlacementBackend)
                    b.journal, b.stack, b.name = journal, stack, "oc-" + format(i, "026x")
                    b.limit, b.contexts, b.namespace = "capacity", list(SETTINGS), "workers"
                    b.sites = SETTINGS
                    try:
                        contexts = b.admit(SMALL)
                        journal.reserve(Lease(b.name, SMALL, contexts), "capacity")
                        return next(iter(contexts))
                    except Failure as e:
                        return e.code
            with patch("placement.read", read), patch("sky_backend.read", read), ThreadPoolExecutor(12) as threads:
                placed = list(threads.map(claim, range(12)))
            self.assertCountEqual(placed, ["pool-a"] * 4 + ["pool-b"] * 2 + ["capacity"] * 6)
            self.assertFalse(list(p.pending(journal)))
            self.assertEqual(len(list(journal.root.glob("oc-*.json"))), 6)

    def test_each_ssh_operation_still_checks_the_local_api_before_accessing_a_lease(self):
        with tempfile.TemporaryDirectory() as root, patch.object(p.Path, "home", return_value=Path(root)), \
                patch.object(p.SkyBackend, "__init__", side_effect=Failure("invalid_config", "preflight")) as validate:
            for _ in range(2):
                with self.assertRaisesRegex(Failure, "invalid_config"):
                    p.execute(dict(action="inspect", id=A), None, SETTINGS, channel=object())
            self.assertEqual(validate.call_count, 2)
            self.assertTrue(all(c.kwargs == {"preview": True} for c in validate.call_args_list))

    def test_connected_backend_keeps_the_entire_manager_and_bootstrap_local(self):
        from threading import Thread
        from sdk_client import connection
        from sdk_service import Server
        from leases import Observation

        class Fake:
            running = False
            posts = []

            def admit(self, spec):
                return {"pool-a": "key"}

            def observe(self, lease, *, verify=False):
                pod = dict(uid=lease.tag, context="pool-a") if self.running else None
                return Observation(self.running, pod, False)

            def requests(self, lease, verb):
                return []

            def request_state(self, request):
                return "SUCCEEDED"

            def prepare(self, lease):
                def submit():
                    self.posts.append(("launch", lease.id))
                    self.running = True
                    return "launch"
                return submit

            def down(self, lease):
                self.running = False
                self.posts.append(("down", lease.id))
                return "down"

        fake = Fake()
        starts = []
        config = patch.object(guard, "settings", return_value={"workerImage": "worker:1"})
        config.start()
        self.addCleanup(config.stop)
        with tempfile.TemporaryDirectory() as root, patch.object(p.Path, "home", return_value=Path(root)), \
                patch.object(p.SkyBackend, "__init__", return_value=None):
            journal = p.ResourceJournal(Path(root) / ".oc-leases")
            endpoint = Path(root) / "private"
            with Server(endpoint, journal, SETTINGS, lambda: fake) as server:
                server.survey = lambda: self.sites
                thread = Thread(target=server.serve_forever, args=(0.05,))
                thread.start()
                def call(action, **kwargs):
                    req = dict(action=action, id=A, **kwargs)
                    with connection(endpoint) as channel:
                        return p.execute(req, lambda *args: starts.append(args), SETTINGS, channel=channel)
                try:
                    self.assertEqual(call("capacity", jobs=[SMALL])["jobs"][0]["site"], "pool-a")
                    self.assertIsNone(server.client)
                    spec = dict(SMALL, image="worker:1")
                    first = call("allocate", spec=spec, maxActive="capacity")
                    self.assertEqual(first["status"], "active")
                    prior = first["identity"]
                    self.assertEqual(call("allocate", spec=spec, maxActive="capacity"), first)
                    self.assertEqual(call("inspect", prior=prior), first)
                    # This sentinel cannot cross a JSON socket.
                    payload = object()
                    self.assertEqual(call("start", prior=prior, input=payload), first)
                    self.assertEqual(starts, [(prior, payload)])
                    for _ in range(2):
                        self.assertEqual(call("destroy", prior=prior)["status"], "destroyed")
                    self.assertEqual(fake.posts, [("launch", A), ("down", A)])
                    self.assertTrue(journal.read(A).closed)
                finally:
                    server.shutdown()
                    thread.join(3)

    def test_capacity_replay_skips_existing_demand_and_redacts_owner_data(self):
        with tempfile.TemporaryDirectory() as root, patch.object(p.Path, "home", return_value=Path(root)), \
                patch("placement.PlacementBackend") as sky:
            b = sky.return_value
            b.contexts, b.namespace = list(SETTINGS), "workers"
            journal = p.ResourceJournal(Path(root) / ".oc-leases")
            a = Lease(A, SMALL, {"pool-a": "key"})
            journal.save(a)
            def read(ctx, ns, kind):
                return [] if kind == "pods" else [self.data[ctx]]
            req = dict(action="capacity", jobs=[SMALL] * 7 + [dict(LARGE, cpus=8)],
                       leaseIds=[A] + ["oc-" + format(i, "026x") for i in range(7)])
            with patch("placement.read", read):
                reply = p.execute(req, None, SETTINGS)
            self.assertTrue(reply["jobs"][0]["replay"])
            self.assertEqual(sum(bool(j["site"]) for j in reply["jobs"]), 5)
            self.assertFalse(reply["jobs"][-1]["possible"])
            self.assertTrue(reply["jobs"][-2]["possible"])
            self.assertNotIn(A, json.dumps(reply))
            self.assertNotIn(a.tag, json.dumps(reply))


if __name__ == "__main__":
    unittest.main()
