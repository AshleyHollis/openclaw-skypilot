"""Concurrent callers of the controller's read-only SkyPilot API."""
from concurrent.futures import ThreadPoolExecutor
import threading
from types import SimpleNamespace
import unittest

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "controller"))
from sdk_batch import StatusReader


class API:
    def __init__(self):
        self.calls = []
        self.version = 1

    def status(self, *, cluster_names):
        self.calls.append(cluster_names)
        return tuple(cluster_names)

    def get(self, request):
        return [{"name": k, "version": self.version} for k in request if k != "gone"]


class ReadTests(unittest.TestCase):
    def test_active_clients_join_after_the_first_collection_interval(self):
        api = API()
        cutoff = threading.Event()
        def peer_count():
            cutoff.set()
            return 3
        reader = StatusReader(api, peer_count=peer_count)
        with ThreadPoolExecutor(3) as pool:
            first = pool.submit(reader.clusters, "a")
            self.assertTrue(cutoff.wait(2))
            rest = list(pool.map(reader.clusters, ["b", "c"]))
            self.assertEqual(first.result()[0]["name"], "a")
            self.assertEqual([r[0]["name"] for r in rest], ["b", "c"])
        self.assertEqual(len(api.calls), 1)
        self.assertCountEqual(api.calls[0], ["a", "b", "c"])

    def test_solo_reads_skip_extra_wait_and_a_busy_peer_cannot_block_the_group(self):
        from unittest.mock import patch
        api = API()
        reader = StatusReader(api, peer_count=lambda: 1)
        with patch.object(threading.Condition, "wait", side_effect=AssertionError("extra wait")):
            self.assertEqual(reader.clusters("solo")[0]["name"], "solo")
        reader = StatusReader(api, peer_count=lambda: 4)
        with ThreadPoolExecutor(1) as pool:
            self.assertEqual(pool.submit(reader.clusters, "later").result(timeout=2)[0]["name"], "later")
        self.assertEqual(api.calls, [["solo"], ["later"]])

    def test_concurrent_status_uses_one_request_and_no_saved_answer(self):
        api = API()
        reader = StatusReader(api)
        names = ["a", "b", "gone", "b", "c", "a"]
        ready = threading.Barrier(len(names))
        def read(name):
            ready.wait(5)
            return reader.clusters(name)
        with ThreadPoolExecutor(len(names)) as pool:
            answers = list(pool.map(read, names))
        self.assertEqual(answers, [[{"name": k, "version": 1}] if k != "gone" else [] for k in names])
        self.assertEqual(len(api.calls), 1)
        self.assertCountEqual(api.calls[0], ["a", "b", "c", "gone"])
        api.version = 2
        self.assertEqual(reader.clusters("b"), [{"name": "b", "version": 2}])
        self.assertEqual(len(api.calls), 2)

    def test_request_polls_use_exact_ids_and_reject_unexpected_results(self):
        api = API()
        def poll(*, request_ids):
            api.calls.append(request_ids)
            return [SimpleNamespace(request_id=k, status="SUCCEEDED" if k == "one" else "RUNNING")
                    for k in reversed(request_ids)]
        api.api_status = poll
        reader = StatusReader(api)
        ready = threading.Barrier(4)
        def read(name):
            ready.wait(5)
            return reader.states(name)[0].status
        with ThreadPoolExecutor(4) as pool:
            answers = list(pool.map(read, ["one", "two", "two", "one"]))
        self.assertEqual(answers, ["SUCCEEDED", "RUNNING", "RUNNING", "SUCCEEDED"])
        self.assertEqual(len(api.calls), 1)
        self.assertCountEqual(api.calls[0], ["one", "two"])
        api.api_status = lambda **kwargs: [SimpleNamespace(request_id="other", status="SUCCEEDED")]
        with self.assertRaises(ValueError):
            reader.states("one")
        api.api_status = lambda **kwargs: []
        self.assertEqual(reader.states("one"), [])

    def test_a_later_observer_cannot_join_a_stale_inflight_read(self):
        api = API()
        sent, release = threading.Event(), threading.Event()
        def get(request):
            snapshot = api.version
            if snapshot == 1:
                sent.set()
                if not release.wait(4):
                    raise TimeoutError("second read blocked")
            return [{"name": request[0], "version": snapshot}]
        api.get = get
        reader = StatusReader(api)
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(reader.clusters, "a")
            try:
                self.assertTrue(sent.wait(3))
                api.version = 2
                self.assertEqual(reader.clusters("a")[0]["version"], 2)
            finally:
                release.set()
            self.assertEqual(first.result()[0]["version"], 1)
