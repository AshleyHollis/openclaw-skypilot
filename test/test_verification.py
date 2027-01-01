from copy import deepcopy
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bridge"))
from leases import Failure, Lease
import sky_backend as backend
import sky


def worker():
    return {
        "metadata": {"name": "oc-demo-suffix-head", "uid": "pod-uid", "labels": {
            "oc-lease": "oc-demo", "oc-run": "nonce", "ray-node-type": "head",
            "skypilot-cluster-name": "oc-demo-suffix"}},
        "spec": {
            "automountServiceAccountToken": False, "preemptionPolicy": "Never",
            "volumes": [{"name": "shm", "emptyDir": {"medium": "Memory"}}],
            "containers": [{
                "image": "worker:1", "name": "ray-node",
                "env": [{"name": "OC_RUNTIME_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}],
                "resources": {k: {"cpu": "1000m", "memory": "3G"} for k in ["limits", "requests"]},
                "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["NET_RAW"]}},
            }],
        },
        "status": {"phase": "Running", "containerStatuses": [{
            "ready": True, "containerID": "containerd://abc", "imageID": "sha256:abc"}]},
    }


def quota(used="0", identity="quota-id"):
    return {"metadata": {"uid": identity}, "spec": {}, "status": {
        "hard": {"pods": "2", "limits.cpu": "2", "limits.memory": "4G"},
        "used": {"pods": "0", "limits.cpu": "0", "limits.memory": used}}}


class PodTests(unittest.TestCase):
    spec = {"cpus": 1, "memoryGb": 3, "image": "worker:1"}

    def setUp(self):
        self.backend = backend.SkyBackend.__new__(backend.SkyBackend)
        self.backend.sky = sky
        self.backend.namespace = "dedicated"
        self.backend.contexts = ["swift", "spare"]

    def test_match_requires_exact_scratch_and_both_resource_vectors(self):
        spec = {**self.spec, "cpus": 0.875, "memoryGb": 4.5, "scratchGb": 8}
        pod = worker()
        resources = pod["spec"]["containers"][0]["resources"]
        for values in resources.values():
            values.update(cpu="875m", memory="4500M")
        self.assertFalse(backend.matches(pod, spec))
        for values in resources.values():
            values["ephemeral-storage"] = "8G"
        self.assertTrue(backend.matches(pod, spec))
        for values in resources.values():
            for key, wrong in [("ephemeral-storage", "8Gi"), ("memory", "5G"), ("cpu", "1")]:
                with patch.dict(values, {key: wrong}):
                    self.assertFalse(backend.matches(pod, spec))

    @patch.object(backend, "read")
    def test_filter_by_scratch_and_request_quota_before_scheduling(self, read):
        q = quota()
        hard = {"requests.ephemeral-storage": "8Gi", "limits.ephemeral-storage": "20Gi",
                "requests.cpu": "1500m", "requests.memory": "4G"}
        q["status"]["hard"].update(hard)
        q["status"]["used"].update(dict.fromkeys(hard, "0"))
        read.return_value = [q]
        request = {**self.spec, "scratchGb": 8}
        self.assertEqual(list(self.backend.admit(request)), self.backend.contexts)
        with self.assertRaisesRegex(Failure, "capacity"):
            self.backend.admit({**request, "scratchGb": 9})
        for key, used in [("requests.cpu", "600m"), ("requests.memory", "1.1G"),
                          ("requests.ephemeral-storage", "1G"), ("limits.ephemeral-storage", "14G")]:
            with patch.dict(q["status"]["used"], {key: used}):
                with self.assertRaisesRegex(Failure, "capacity"):
                    self.backend.admit(request)
        read.return_value = [quota()]
        with self.assertRaisesRegex(Failure, "invalid_config"):
            self.backend.admit(request)
        self.assertEqual(list(self.backend.admit(self.spec)), self.backend.contexts)

    @patch.object(backend, "read")
    def test_no_pod_count_needs_full_size_quota(self, read):
        q = quota()["status"]
        q["hard"].pop("pods")
        read.return_value = [dict(metadata={"uid": "pinned"}, spec={}, status=q)]
        with self.assertRaisesRegex(Failure, "invalid_config"):
            self.backend.admit(self.spec)
        for kind in ("requests", "limits"):
            for key, amount in (("cpu", "7"), ("memory", "20G"), ("ephemeral-storage", "62G")):
                q["hard"][kind + "." + key] = amount
                q["used"][kind + "." + key] = "0"
        self.assertEqual(list(self.backend.admit(self.spec)), self.backend.contexts)
        with self.assertRaisesRegex(Failure, "capacity"):
            self.backend.admit(dict(self.spec, scratchGb=63))

    @patch.object(sky, "launch")
    def test_real_sdk_receives_resources_for_every_site(self, launch):
        spec = {**self.spec, "cpus": 0.875, "memoryGb": 4.5, "scratchGb": 30}
        lease = Lease("oc-test", spec, {"swift": "first", "spare": "second"})
        self.backend.prepare(lease)()
        task, = launch.call_args.args
        self.assertEqual([r.region for r in task.resources], ["swift", "spare"])
        for r in task.resources:
            self.assertEqual(r.instance_type, "0.875CPU--4.5GB")
            self.assertEqual((float(r.cpus), float(r.memory), r.disk_size), (0.875, 4.5, 30))
            self.assertTrue(r.disk_size_specified)

    def test_workload_isolation(self):
        self.assertTrue(backend.matches(worker(), self.spec))
        for key, value in [
            ("automountServiceAccountToken", True), ("preemptionPolicy", "PreemptLowerPriority"),
            ("hostNetwork", True), ("hostPID", True), ("hostIPC", True), ("initContainers", [{}]),
            ("ephemeralContainers", [{}]), ("volumes", [{"hostPath": {"path": "/var/run/docker.sock"}}]),
        ]:
            pod = worker()
            pod["spec"][key] = value
            self.assertFalse(backend.matches(pod, self.spec), key)
        for key, value in [
            ("image", "other:latest"), ("envFrom", [{"secretRef": {}}]),
            ("env", [{"name": "OC_RUNTIME_UID", "value": "fake"}]),
            ("ports", [{"hostPort": 22}]), ("securityContext", {"privileged": True}),
            ("securityContext", {"allowPrivilegeEscalation": False, "capabilities": {"add": ["SYS_ADMIN"]}}),
        ]:
            pod = worker()
            pod["spec"]["containers"][0][key] = value
            self.assertFalse(backend.matches(pod, self.spec), key)
        pod = worker()
        pod["spec"]["containers"][0]["resources"]["requests"]["memory"] = "3Gi"
        self.assertFalse(backend.matches(pod, self.spec))

    @patch.object(backend, "read")
    def test_exhaustion_order_and_connectivity(self, read):
        read.side_effect = [Failure("offline"), [quota()]]
        self.assertEqual(list(self.backend.admit(self.spec)), ["spare"])
        read.side_effect = [[quota("2G")], [quota()]]
        self.assertEqual(list(self.backend.admit(self.spec)), ["spare"])
        read.side_effect = [[quota("2G")], [quota("3G")]]
        with self.assertRaisesRegex(Failure, "capacity"):
            self.backend.admit(self.spec)
        read.side_effect = Failure("offline")
        with self.assertRaisesRegex(Failure, "offline"):
            self.backend.admit(self.spec)
        with self.assertRaisesRegex(Failure, "invalid_config"):
            self.backend.admit({**self.spec, "contexts": ["cloud"]})
        read.side_effect = None
        read.return_value = []
        with self.assertRaisesRegex(Failure, "invalid_config"):
            self.backend.admit(self.spec)

    @patch.object(backend, "read")
    @patch.object(sky, "status")
    @patch.object(sky, "get")
    def test_status_is_correlated_with_live_kubernetes_objects(self, get, status, read):
        api = self.backend
        pod = worker()
        responses = {"pods": [pod], "services": [], "resourcequota": [quota()]}
        read.side_effect = lambda ctx, ns, kind: responses[kind]
        contexts = api.admit({**self.spec, "contexts": ["swift"]})
        lease = Lease("oc-demo", self.spec, contexts, tag="nonce", launch="request")
        resources = SimpleNamespace(region="swift", cloud="Kubernetes",
                                    labels={"oc-run": "nonce", "oc-lease": lease.id})
        handle = SimpleNamespace(launched_resources=resources, cluster_name_on_cloud="oc-demo-suffix")
        row = {"name": lease.id, "status": sky.ClusterStatus.UP, "autostop": -1, "handle": handle}
        get.return_value = [row]
        with patch.dict(pod["status"]["containerStatuses"][0], imageID=""):
            with self.assertRaisesRegex(Failure, "uncertain"):
                api.observe(lease, verify=True)
            self.assertIsNone(lease.identity)
        observation = api.observe(lease, verify=True)
        self.assertEqual(observation.pod["imageId"], "sha256:abc")
        self.assertEqual(observation.pod["uid"], "pod-uid")
        self.assertEqual(observation.pod["requestId"], "request")
        lease.identity = observation.pod
        status.assert_called_with(cluster_names=[lease.id])
        for key, new in [("region", "unapproved"), ("cloud", "AWS"), ("labels", {})]:
            with patch.object(resources, key, new):
                with self.assertRaisesRegex(Failure, "conflict"):
                    api.observe(lease)
        row["autostop"] = 5
        with self.assertRaisesRegex(Failure, "uncertain"):
            api.observe(lease, verify=True)
        row["autostop"] = -1
        for field in ("uid", "name", "labels"):
            other = deepcopy(pod)
            other["metadata"][field] = {} if field == "labels" else "other"
            responses["pods"] = [other]
            with self.assertRaisesRegex(Failure, "conflict"):
                api.observe(lease)
        responses["pods"] = [pod, pod]
        with self.assertRaisesRegex(Failure, "conflict"):
            api.observe(lease)
        responses["pods"] = []
        responses["resourcequota"] = [quota(identity="recreated")]
        with self.assertRaisesRegex(Failure, "conflict"):
            api.observe(lease)
        responses["resourcequota"] = [quota()]
        get.return_value = []
        responses["services"] = [{"metadata": {"name": "oc-demo-suffix-ssh"}}]
        self.assertFalse(api.observe(lease).absent)
        responses["services"] = []
        self.assertTrue(api.observe(lease).absent)
        lease.contexts["spare"] = contexts["swift"]
        def inventory(ctx, ns, kind):
            if ctx == "spare" and kind == "services":
                return [{"metadata": {"name": "other-name", "labels": {"oc-lease": lease.id}}}]
            return responses[kind]
        read.side_effect = inventory
        self.assertFalse(api.observe(lease, verify=True).absent)
        self.assertFalse(api.observe(lease).absent)

        def disconnected(ctx, ns, kind):
            if ctx == "spare":
                raise Failure("offline")
            return responses[kind]

        read.side_effect = disconnected
        responses["pods"] = [pod]
        get.return_value = [row]
        self.assertEqual(api.observe(lease).pod, lease.identity)
        lease.identity = None
        lease.stopping = True
        self.assertEqual(api.observe(lease).pod, observation.pod)
        get.return_value = []
        responses["pods"] = []
        with self.assertRaisesRegex(Failure, "offline"):
            api.observe(lease)

    @patch.object(sky, "Resources", side_effect=ValueError("local only"))
    def test_sdk_resource_errors_are_preflight(self, _):
        with self.assertRaisesRegex(Failure, "invalid_config") as error:
            self.backend.prepare(Lease("oc-demo", self.spec, {"swift": "one"}))
        self.assertEqual(error.exception.stage, "preflight")

    @patch.object(sky, "launch")
    def test_real_resource_construction_order_and_no_autostop(self, launch):
        lease = Lease("oc-demo", self.spec, {"swift": "one", "spare": "two"})
        launch.return_value = "accepted"
        self.assertEqual(self.backend.prepare(lease)(), "accepted")
        task, = launch.call_args.args
        self.assertEqual(task.num_nodes, 1)
        self.assertIsInstance(task.resources, list)
        self.assertEqual([r.region for r in task.resources], ["swift", "spare"])
        for r in task.resources:
            self.assertEqual(str(r.cloud).lower(), "kubernetes")
            self.assertFalse(r.disk_size_specified)
            self.assertEqual(r.labels, {"oc-lease": lease.id, "oc-run": lease.tag})
        self.assertEqual(launch.call_args.kwargs, {
            "cluster_name": lease.id, "down": False, "retry_until_up": False,
            "idle_minutes_to_autostop": None})
