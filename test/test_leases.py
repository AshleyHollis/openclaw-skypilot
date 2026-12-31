"""Crash and concurrency tests use the same fsynced journal as real launches."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bridge"))
from leases import Failure, Journal, Lease, Manager, Observation


def operation(action="allocate", n=1, **options):
    return dict(id=f"oc-{n:026x}", action=action, maxActive=2, spec={"cpus": 1}, **options)


class SimulatedSky:
    def __init__(self):
        self.launches = {}
        self.terminations = []
        self.environment = {}
        self.drop = False
        self.statuses = {}
        self.observation_error = None

    def admit(self, spec):
        return {"swift": "one", "spare": "two"}

    def requests(self, lease, verb):
        return self.launches.get(lease.id, []) if verb == "launch" else self.terminations

    def submit(self, lease):
        self.launches.setdefault(lease.id, []).append("create1")
        self.environment[lease.id] = {"uid": lease.tag, "cloudName": lease.id + "-cloud"}
        if self.drop:
            raise ConnectionError()
        return "create1"

    def prepare(self, lease):
        return lambda: self.submit(lease)

    def settle(self, request):
        return self.statuses.get(request, "SUCCEEDED")

    request_state = settle

    def observe(self, lease, *, verify=False):
        if self.observation_error and lease.id in self.environment:
            raise self.observation_error
        exists = lease.id in self.environment
        return Observation(exists, self.environment.get(lease.id), exists)

    def untracked_absent(self, name):
        return name not in self.environment and name not in self.launches

    def down(self, lease):
        request = "down" + str(len(self.terminations) + 1)
        self.terminations.append(request)
        if self.settle(request) == "SUCCEEDED":
            self.environment.pop(lease.id)
        return request


class JournalTests(unittest.TestCase):
    def setUp(self):
        path = TemporaryDirectory()
        self.addCleanup(path.cleanup)
        self.db = Journal(Path(path.name) / "state")
        self.sky = SimulatedSky()
        self.run_op = Manager(self.db, self.sky).execute
        self.name = operation()["id"]

    def test_crash_after_post_before_response(self):
        submit = self.sky.submit

        def crash(lease):
            submit(lease)
            raise SystemExit(77)

        with patch.object(self.sky, "submit", side_effect=crash):
            with self.assertRaises(SystemExit):
                self.run_op(operation())
        self.assertIsNone(self.db.read(self.name).launch)
        restarted = Manager(Journal(self.db.root), self.sky)
        self.sky.statuses["create1"] = "RUNNING"
        self.assertEqual(restarted.execute(operation("inspect")), {"status": "unknown"})
        self.sky.statuses["create1"] = "SUCCEEDED"
        checked = restarted.execute(operation("inspect"))
        restored = restarted.execute(operation())
        self.assertEqual(checked, restored)
        self.assertEqual(restored, restarted.execute(operation()))
        self.assertEqual(self.sky.launches[self.name], ["create1"])
        self.assertEqual(self.db.read(self.name).launch, "create1")
        prior = restored["identity"]
        with self.assertRaisesRegex(Failure, "conflict"):
            self.run_op(operation("destroy", prior={**prior, "uid": "other"}))
        for _ in range(2):
            self.assertEqual(self.run_op(operation("destroy", prior=prior)), {"status": "destroyed"})
        self.assertEqual(len(self.sky.terminations), 1)
        with self.assertRaisesRegex(Failure, "closed"):
            self.run_op(operation())

    def test_lost_response_in_same_process(self):
        self.sky.drop = True
        self.assertEqual(self.run_op(operation())["status"], "active")
        self.assertEqual(self.sky.launches[self.name], ["create1"])

    def test_local_validation_error_never_occupies_the_only_slot(self):
        with patch.object(self.sky, "prepare", side_effect=Failure("invalid_config", "preflight")):
            with self.assertRaisesRegex(Failure, "invalid_config") as problem:
                self.run_op({**operation(), "maxActive": 1})
        self.assertTrue(problem.exception.unsubmitted)
        self.assertIsNone(self.db.read(self.name))
        self.assertFalse(self.sky.launches)
        self.assertEqual(self.run_op({**operation(n=2), "maxActive": 1})["status"], "active")

    def test_interrupted_launch_pins_cleanup_identity_before_failed_down(self):
        self.sky.statuses.update(create1="FAILED", down1="FAILED")
        with self.assertRaisesRegex(Failure, "launch_failed"):
            self.run_op(operation())
        self.assertIsNone(self.db.read(self.name).identity)
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation("destroy"))
        original = self.sky.environment[self.name]
        self.assertEqual(self.db.read(self.name).cleanup_identity, original)
        self.sky.environment[self.name] = {**original, "uid": "replacement"}
        with self.assertRaisesRegex(Failure, "conflict"):
            Manager(self.db, self.sky).execute(operation("destroy"))
        self.assertEqual(self.sky.terminations, ["down1"])

    def test_first_sighting_after_failed_down_is_durable(self):
        self.sky.statuses.update(create1="FAILED", down1="FAILED")
        with self.assertRaisesRegex(Failure, "launch_failed"):
            self.run_op(operation())
        pod = self.sky.environment[self.name]
        with patch.object(self.sky, "observe", side_effect=[
            Observation(True, None, True), Observation(True, pod, True),
        ]):
            with self.assertRaisesRegex(Failure, "cleanup"):
                self.run_op(operation("destroy"))
        self.assertEqual(self.db.read(self.name).cleanup_identity, pod)
        pod["uid"] = "replacement"
        with self.assertRaisesRegex(Failure, "conflict"):
            Manager(self.db, self.sky).execute(operation("destroy"))
        self.assertEqual(self.sky.terminations, ["down1"])

    def test_cleanup_accepts_only_newly_available_runtime_ids(self):
        self.sky.statuses.update(create1="FAILED", down1="FAILED", down2="FAILED")
        with self.assertRaisesRegex(Failure, "launch_failed"):
            self.run_op(operation())
        pod = self.sky.environment[self.name]
        pod.update(imageId="", containerId="")
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation("destroy"))
        pod.update(imageId="sha256:abc", containerId="containerd://abc")
        with self.assertRaisesRegex(Failure, "cleanup"):
            Manager(self.db, self.sky).execute(operation("destroy"))
        self.assertEqual(self.db.read(self.name).cleanup_identity, pod)
        for key in ("imageId", "containerId"):
            with patch.dict(pod, {key: "different"}):
                with self.assertRaisesRegex(Failure, "conflict"):
                    self.run_op(operation("destroy"))
        self.assertEqual(self.sky.terminations, ["down1", "down2"])
        self.assertEqual(self.run_op(operation("destroy")), {"status": "destroyed"})

    def test_ambiguous_journal_does_not_resubmit_or_free_capacity(self):
        self.db.save(Lease(self.name, {"cpus": 1}, {"swift": "one"}))
        for history in ([], ["one", "two"]):
            self.sky.launches[self.name] = history
            for action in ("allocate", "destroy"):
                with self.assertRaisesRegex(Failure, "uncertain"):
                    self.run_op(operation(action))
                self.assertEqual(self.sky.launches[self.name], history)
            record = self.db.read(self.name)
            record.stopping = False
            self.db.save(record)
        with self.assertRaisesRegex(Failure, "capacity") as error:
            self.run_op({**operation(n=2), "maxActive": 1})
        self.assertTrue(error.exception.unsubmitted)

    def test_failure_after_post_is_not_preflight(self):
        self.sky.observation_error = Failure("offline", "status")
        with self.assertRaisesRegex(Failure, "offline") as error:
            self.run_op(operation())
        self.assertFalse(error.exception.unsubmitted)
        self.assertIsNotNone(self.db.read(self.name).launch)
        with self.assertRaisesRegex(Failure, "offline"):
            self.run_op(operation("destroy"))
        self.assertFalse(self.db.read(self.name).closed)
        self.sky.observation_error = None
        self.assertEqual(self.run_op(operation("destroy"))["status"], "destroyed")
        self.assertEqual(self.sky.launches[self.name], ["create1"])

    def test_prior_receipt_never_recreates_missing_journal(self):
        with self.assertRaisesRegex(Failure, "conflict"):
            self.run_op(operation(prior={"uid": "previous"}))
        self.assertEqual(self.sky.launches, {})

    def test_credential_delivery_is_bound_to_verified_pod_and_not_persisted(self):
        active = self.run_op(operation())
        identity = active["identity"]
        op = operation("start", prior=identity, input={"setupCode": "test-sentinel"})
        called = []
        self.run_op(op, lambda pod, grant: called.append(pod))
        self.assertEqual(called, [identity])
        self.assertNotIn("test-sentinel", (self.db.root / (self.name + ".json")).read_text())
        self.sky.environment[self.name] = {**identity, "uid": "replacement"}
        for action in ("allocate", "start", "destroy"):
            with self.assertRaisesRegex(Failure, "conflict"):
                self.run_op({**op, "action": action}, lambda *_: self.fail("unexpected enrollment"))
        self.assertFalse(self.sky.terminations)

    def test_two_independent_admissions_overlap_and_third_is_refused(self):
        entered, resume = Event(), Event()
        save = self.db.save

        def pause_inside_admission(lease):
            if lease.id == self.name and not lease.launch:
                entered.set()
                self.assertTrue(resume.wait(5))
            save(lease)

        with patch.object(self.db, "save", side_effect=pause_inside_admission):
            with ThreadPoolExecutor(max_workers=2) as pool:
                one = pool.submit(self.run_op, operation())
                self.assertTrue(entered.wait(5))
                with self.assertRaisesRegex(Failure, "busy"):
                    self.run_op(operation())
                two = pool.submit(self.run_op, operation(n=2))
                try:
                    with self.assertRaises(TimeoutError):
                        two.result(timeout=0.1)
                finally:
                    resume.set()
                self.assertNotEqual(one.result()["identity"], two.result()["identity"])
        with self.assertRaisesRegex(Failure, "capacity"):
            self.run_op(operation(n=3))
        self.assertEqual(len(self.sky.launches), 2)
        self.run_op(operation("destroy"))
        self.assertEqual(self.run_op(operation(n=3))["status"], "active")

    def test_failed_teardown_retries_only_on_exact_surviving_identity(self):
        self.run_op(operation())
        self.sky.statuses["down1"] = "FAILED"
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation("destroy"))
        self.assertFalse(self.db.read(self.name).closed)
        self.assertEqual(self.db.read(self.name).failed_down, ["down1"])
        pod = self.sky.environment[self.name]
        self.sky.environment[self.name] = {**pod, "uid": "other"}
        with self.assertRaisesRegex(Failure, "conflict"):
            self.run_op(operation("destroy"))
        self.assertEqual(self.sky.terminations, ["down1"])
        self.sky.environment[self.name] = pod
        self.assertEqual(self.run_op(operation("destroy"))["status"], "destroyed")
        self.assertEqual(self.sky.terminations, ["down1", "down2"])

    def test_lost_teardown_response_is_recovered_without_repeat(self):
        self.run_op(operation())

        def lost(_):
            self.sky.terminations.append("down1")
            raise ConnectionError()

        with patch.object(self.sky, "down", side_effect=lost):
            with self.assertRaises(ConnectionError):
                self.run_op(operation("destroy"))
        self.assertTrue(self.db.read(self.name).pending_down)
        with patch.object(self.sky, "requests", return_value=[]):
            with self.assertRaisesRegex(Failure, "cleanup"):
                self.run_op(operation("destroy"))
        self.sky.statuses["down1"] = "FAILED"
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation("destroy"))
        self.assertEqual(self.sky.terminations, ["down1"])

    def test_cancelled_request_cannot_confirm_absence_before_child_exits(self):
        self.sky.statuses["create1"] = "CANCELLED"
        with self.assertRaisesRegex(Failure, "launch_failed"):
            self.run_op(operation())
        late = self.sky.environment.pop(self.name)
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation("destroy"))
        self.assertFalse(self.db.read(self.name).closed)
        self.sky.environment[self.name] = late
        self.assertEqual(self.run_op(operation("inspect"))["status"], "unknown")
        with self.assertRaisesRegex(Failure, "cleanup"):
            self.run_op(operation())
        self.assertEqual(self.sky.launches[self.name], ["create1"])

    def test_cancel_before_admission_requires_absence_and_closes_the_id(self):
        self.assertEqual(self.run_op(operation("inspect")), {"status": "unknown"})
        self.sky.launches[self.name] = ["ambiguous"]
        with self.assertRaisesRegex(Failure, "uncertain"):
            self.run_op(operation("destroy"))
        self.sky.launches.clear()
        self.assertEqual(self.run_op(operation("destroy")), {"status": "destroyed"})
        with self.assertRaisesRegex(Failure, "closed"):
            self.run_op(operation())
        self.assertFalse(self.sky.launches)

    def test_conflicting_intent_and_path_rejected(self):
        self.run_op(operation())
        with self.assertRaisesRegex(Failure, "conflict"):
            self.run_op({**operation(), "spec": {"cpus": 2}})
        with self.assertRaisesRegex(Failure, "conflict"):
            self.run_op({**operation(), "id": "../../outside"})
        self.assertEqual(self.sky.launches[self.name], ["create1"])
