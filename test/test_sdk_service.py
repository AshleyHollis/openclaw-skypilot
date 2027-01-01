"""The restricted transport uses one SDK owner, even across distinct SSH operations."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "controller"))
import restricted
from leases import Failure, Journal, Lease, Observation
from sdk_client import connection, Client, private_directory
from sdk_service import Server


class Backend:
    contexts = ["pool-a", "pool-b"]
    namespace = "workers"

    def __init__(self):
        self.launches = []

    def requests(self, lease, verb):
        return [lease.id + "-" + verb]

    def prepare(self, lease):
        def submit():
            self.launches.append((lease.id, lease.spec))
            return "launch-id"
        return submit

    def down(self, lease):
        return "down-" + lease.id

    def observe(self, lease, *, verify=False):
        return Observation(True, {"uid": lease.tag, "name": lease.id, "verified": verify}, True)

    def request_state(self, request):
        return "RUNNING" if request == "first" else "SUCCEEDED"

    def untracked_absent(self, name):
        return True


class ServiceTests(unittest.TestCase):
    def setUp(self):
        config = patch.object(restricted, "settings", return_value={"workerImage": "worker:1"})
        config.start()
        self.addCleanup(config.stop)
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.journal = Journal(self.root / "leases")
        self.endpoint = self.root / "api.sock"
        self.created = []
        def create():
            self.created.append(Backend())
            return self.created[-1]
        self.server = Server(self.endpoint, self.journal, {"pool-a": {}, "pool-b": {}}, create)
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.05,))
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()
        self.assertFalse(self.thread.is_alive())

    def test_simultaneous_sessions_reuse_one_sdk_and_keep_their_ids(self):
        names = ["oc-" + format(i, "026x") for i in range(12)]
        barrier = threading.Barrier(12)
        def lookup(name):
            barrier.wait(5)
            with connection(self.endpoint) as channel:
                return Client(channel).requests(Lease(name, {}, {}), "launch")
        with ThreadPoolExecutor(12) as pool:
            answers = list(pool.map(lookup, names))
        self.assertEqual(answers, [[n + "-launch"] for n in names])
        self.assertEqual(len(self.created), 1)
        self.assertEqual(self.endpoint.stat().st_mode & 0o077, 0)

    def lease(self):
        return Lease("oc-" + "a" * 26, dict(image="worker:1", cpus=.5, memoryGb=3, scratchGb=10),
                     {"pool-a": "pinned-key"})

    def test_staged_launch_requires_matching_fsynced_intent_and_single_connection(self):
        lease = self.lease()
        with connection(self.endpoint) as channel:
            go = Client(channel).prepare(lease)
            self.assertEqual(self.created[0].launches, [])
            with self.assertRaisesRegex(Failure, "conflict"):
                go()
            self.assertEqual(self.created[0].launches, [])
        with connection(self.endpoint) as channel:
            go = Client(channel).prepare(lease)
            self.journal.save(lease)
            self.assertEqual(go(), "launch-id")
            with self.assertRaisesRegex(Failure, "conflict"):
                go()
        self.assertEqual(self.created[0].launches, [(lease.id, lease.spec)])

    def test_disconnected_preparation_cannot_be_committed_by_a_new_connection(self):
        lease = self.lease()
        with connection(self.endpoint) as channel:
            Client(channel).prepare(lease)
        self.journal.save(lease)
        with connection(self.endpoint) as channel:
            with self.assertRaisesRegex(Failure, "conflict"):
                Client(channel).call("commit")
        self.assertEqual(self.created[0].launches, [])

    def test_require_exact_durable_teardown_state_and_preserve_observations(self):
        lease = self.lease()
        lease.launch = "first"
        self.journal.save(lease)
        with connection(self.endpoint) as channel:
            client = Client(channel)
            self.assertEqual(client.request_state("first"), "RUNNING")
            self.assertTrue(client.untracked_absent(lease.id))
            self.assertEqual(client.observe(lease, verify=True).pod["uid"], lease.tag)
            with self.assertRaisesRegex(Failure, "conflict"):
                client.down(lease)
            lease.stopping = lease.pending_down = True
            with self.assertRaisesRegex(Failure, "conflict"):
                client.down(lease)
            self.journal.save(lease)
            self.assertEqual(client.down(lease), "down-" + lease.id)
            with self.assertRaisesRegex(Failure, "conflict"):
                client.down(lease)

    def test_private_socket_refuses_an_exposed_directory_and_an_alias(self):
        path = self.root / "client"
        private_directory(path)
        alias = self.root / "alias"
        alias.symlink_to(path)
        with self.assertRaisesRegex(Failure, "conflict"):
            private_directory(alias)
        path.chmod(0o755)
        with self.assertRaisesRegex(Failure, "conflict"):
            private_directory(path)

    def test_sky_launcher_only_sizes_the_local_api_start(self):
        from sdk_api import configure
        local = ["api", "start", "--foreground", "--host", "127.0.0.1"]
        with patch.dict(os.environ, {}, clear=True), patch.object(os, "geteuid", return_value=1000):
            for args in (["status"], ["api", "start"], local[:-1] + ["0.0.0.0"]):
                configure(args)
                self.assertFalse(os.environ)
            configure(local)
            self.assertEqual(set(os.environ), {"SKYPILOT_SERVER_SHORT_WORKERS", "SKYPILOT_SERVER_LONG_WORKERS"})
            self.assertEqual(os.environ["SKYPILOT_SERVER_SHORT_WORKERS"], "8")
            self.assertEqual(os.environ["SKYPILOT_SERVER_LONG_WORKERS"], "2")
            os.environ.update(SKYPILOT_SERVER_LONG_WORKERS="3", SKYPILOT_SERVER_SHORT_WORKERS="10")
            configure(local)
            self.assertEqual(os.environ["SKYPILOT_SERVER_LONG_WORKERS"], "3")
            self.assertEqual(os.environ["SKYPILOT_SERVER_SHORT_WORKERS"], "10")
        with patch.object(os, "geteuid", return_value=0), self.assertRaises(PermissionError):
            configure(local)

    def test_idle_retirement_waits_for_last_client_and_last_lease(self):
        lease = self.lease()
        with connection(self.endpoint) as channel:
            self.assertTrue(Client(channel).untracked_absent(lease.id))
            self.assertFalse(self.server.retire(0))
            self.journal.save(lease)
        end = time.monotonic() + 3
        while not self.server.idle(0) and time.monotonic() < end:
            time.sleep(0.01)
        self.assertFalse(self.server.retire(0))
        lease.closed = True
        self.journal.save(lease)
        self.assertFalse(self.server.retire(60))
        self.assertTrue(self.server.retire(0))
        self.assertFalse(self.endpoint.exists())

    def test_payloads_never_enter_the_client_and_replies_do_not_leak_exceptions(self):
        with connection(self.endpoint) as channel:
            client = Client(channel)
            with self.assertRaisesRegex(Failure, "conflict"):
                client.call("untracked", name=self.lease().id, input="extra")
            with patch.object(Backend, "requests", side_effect=ValueError("hidden detail")):
                with self.assertRaises(Failure) as e:
                    client.requests(self.lease(), "launch")
                self.assertEqual((e.exception.code, e.exception.stage), ("uncertain", "status"))

    def test_different_journal_intent_cannot_commit_or_escape_as_another_site(self):
        lease = self.lease()
        with connection(self.endpoint) as channel:
            go = Client(channel).prepare(lease)
            lease.contexts = {"pool-b": "other"}
            self.journal.save(lease)
            with self.assertRaisesRegex(Failure, "conflict"):
                go()
        self.assertEqual(self.created[0].launches, [])

    def test_client_does_not_accept_raw_bridge_requests_or_unapproved_resources(self):
        with connection(self.endpoint) as channel:
            client = Client(channel)
            for method in ("exec", "start", "dispatch", "launch", "arbitrary"):
                with self.assertRaises(Failure):
                    client.call(method, input={"untrusted": "ignored"})
            lease = self.lease()
            for key, value in (("image", "wrong:1"), ("cpus", -1), ("contexts", ["custom"]), ("command", "ignored")):
                with self.subTest(key=key), self.assertRaises(Failure):
                    other = self.lease()
                    other.spec[key] = value
                    client.prepare(other)
            lease.contexts = {"unknown": "no"}
            with self.assertRaises(Failure):
                client.prepare(lease)
