"""SkyPilot 0.15 public SDK and read-only Kubernetes identity checks."""
import hashlib
import http.client
from importlib.metadata import version
import json
from pathlib import Path
import subprocess
import time
from typing import Callable

import yaml

from leases import Failure, Lease, Observation


def parse_quantity(value):
    # The restricted SSH process also imports the backend protocol. Only
    # the process reading Kubernetes needs its Python client dependencies.
    from kubernetes.utils.quantity import parse_quantity as parse
    return parse(value)


def read(context: str, namespace: str, kind: str) -> list[dict]:
    try:
        result = subprocess.run(
            ["kubectl", "--context", context, "-n", namespace, "--request-timeout=5s",
             "get", kind, "-o", "json"], check=True, capture_output=True, timeout=8)
        return json.loads(result.stdout)["items"]
    except (subprocess.SubprocessError, ValueError, KeyError):
        raise Failure("offline", "status") from None


def quantities(spec: dict) -> dict[str, str]:
    values = {"cpu": str(spec["cpus"]), "memory": str(spec["memoryGb"]) + "G"}
    if "scratchGb" in spec:
        if type(spec["scratchGb"]) is not int or spec["scratchGb"] < 1:
            raise Failure("invalid_config", "preflight")
        values["ephemeral-storage"] = str(spec["scratchGb"]) + "G"
    return values


def quota(context: str, namespace: str, spec: dict) -> tuple[str, bool]:
    quotas = read(context, namespace, "resourcequota")
    # Pin the namespace incarnation via its operator-owned quota objects. Removing
    # or replacing them requires an operator to reconcile outstanding receipts.
    key = hashlib.sha256(json.dumps(sorted(q["metadata"]["uid"] for q in quotas)).encode()).hexdigest()
    needs = {"pods": "1", **{prefix + "." + k: v for k, v in quantities(spec).items()
                            for prefix in ("requests", "limits")}}
    # Preserve the original limit-only contract on older, unsized namespaces.
    required = {"limits.cpu", "limits.memory"}
    if "scratchGb" in spec:
        required.update(("requests.ephemeral-storage", "limits.ephemeral-storage"))
    covered = set()
    fits = True
    for item in quotas:
        if item["spec"].get("scopes") or item["spec"].get("scopeSelector"):
            continue
        hard, used = item["status"]["hard"], item["status"]["used"]
        covered.update(hard)
        for resource, amount in needs.items():
            if resource in hard:
                if parse_quantity(hard[resource]) - parse_quantity(used[resource]) < parse_quantity(str(amount)):
                    fits = False
    # A fully sized pool can use actual scheduler pod headroom instead of
    # an independent count quota. Preserve the count check wherever set.
    if "pods" not in covered:
        required.update(kind + "." + resource for kind in ("limits", "requests")
                        for resource in ("cpu", "memory", "ephemeral-storage"))
    if not required.issubset(covered):
        raise Failure("invalid_config", "preflight")
    return key, fits


def matches(pod: dict, spec: dict) -> bool:
    runtime = pod["spec"]
    containers = runtime["containers"]
    if len(containers) != 1:
        return False
    container = containers[0]
    security = container.get("securityContext", {})
    resources = container["resources"]
    variables = container.get("env", [])
    uid_fields = [v.get("valueFrom", {}).get("fieldRef", {}).get("fieldPath")
                  for v in variables if v["name"] == "OC_RUNTIME_UID"]
    return (
        runtime.get("automountServiceAccountToken") is False
        and runtime.get("preemptionPolicy") == "Never"
        and uid_fields == ["metadata.uid"]
        and not container.get("envFrom")
        and not any("secretKeyRef" in var.get("valueFrom", {}) for var in variables)
        and not any(port.get("hostPort") for port in container.get("ports", []))
        and not any(runtime.get(k) for k in ("hostNetwork", "hostPID", "hostIPC", "initContainers", "ephemeralContainers"))
        and all("emptyDir" in volume for volume in runtime.get("volumes", []))
        and not security.get("privileged") and security.get("allowPrivilegeEscalation") is False
        and not security.get("capabilities", {}).get("add")
        and container["image"] == spec["image"] and container["name"] == "ray-node"
        and all(key in resources.get(vector, {}) and
                parse_quantity(resources[vector][key]) == parse_quantity(value)
                for key, value in quantities(spec).items() for vector in ("requests", "limits"))
    )


def related(metadata: dict, name: str) -> bool:
    labels = metadata.get("labels", {})
    return (metadata["name"].startswith(name + "-") or labels.get("oc-lease") == name
            or labels.get("skypilot-cluster-name", "").startswith(name + "-"))


class SkyBackend:
    def __init__(self, *, preview=False):
        # A preview uses only kubectl and the health endpoint. Do not
        # start an SDK client for every queue poll on a busy controller.
        if preview:
            sdk_version = version("skypilot")
        else:
            import sky
            self.sky = sky
            sdk_version = sky.__version__
        home = Path.home()
        settings = yaml.safe_load((home / ".sky/config.yaml").read_text())
        k = settings["kubernetes"]
        self.contexts = k["allowed_contexts"]
        self.namespace = k["namespace"]
        # This client intentionally supports a dedicated local API and no other
        # endpoints, cloud configs, workspace overrides or container daemons.
        if (set(settings) != {"allowed_clouds", "kubernetes"}
                or settings["allowed_clouds"] != ["kubernetes"]
                or not isinstance(self.contexts, list) or not self.contexts
                or not isinstance(self.namespace, str) or not self.namespace
                or k.get("context_configs") or k.get("enable_docker", False) is not False
                or k.get("remote_identity") != "NONE" or k.get("set_pod_resource_limits") is not True):
            raise Failure("invalid_config", "preflight")
        health = http.client.HTTPConnection("127.0.0.1", 46580, timeout=4)
        try:
            health.request("GET", "/api/health")
            data = json.load(health.getresponse())
            if data.get("status") != "healthy" or data.get("version") != sdk_version or sdk_version != "0.15.0":
                raise Failure("invalid_config", "preflight")
        finally:
            health.close()

    def admit(self, spec: dict) -> dict[str, str]:
        requested = spec.get("contexts", self.contexts)
        if not requested or not set(requested).issubset(self.contexts):
            raise Failure("invalid_config", "preflight")
        available = {}
        reachable = False
        for context in requested:
            try:
                key, fits = quota(context, self.namespace, spec)
            except Failure as error:
                if error.code != "offline":
                    raise
                continue
            reachable = True
            if fits:
                available[context] = key
        if not available:
            raise Failure("capacity" if reachable else "offline", "preflight")
        return available

    def requests(self, lease: Lease, verb: str) -> list[str]:
        history = self.sky.api_status(cluster_name=lease.id, all_status=True)
        return [r.request_id for r in history
                if r.cluster_name == lease.id and r.name == "sky." + verb]

    def clusters(self, name: str):
        return self.sky.get(self.sky.status(cluster_names=[name]))

    def untracked_absent(self, name: str) -> bool:
        # Used only for a cancelled preflight with no durable reservation or
        # host receipt. Any launch history makes a missing journal ambiguous.
        if self.requests(Lease(name, {}, {}), "launch") or self.clusters(name):
            return False
        for ctx in self.contexts:
            for kind in ("pods", "services"):
                for item in read(ctx, self.namespace, kind):
                    if related(item["metadata"], name):
                        return False
        return True

    def prepare(self, lease: Lease) -> Callable[[], str]:
        try:
            # SkyPilot 0.15's inferred Kubernetes name rounds to one decimal.
            # Its explicit virtual instance format preserves all millicores.
            instance = f'{lease.spec["cpus"]}CPU--{lease.spec["memoryGb"]}GB'
            resources = [self.sky.Resources(
                infra="kubernetes/" + context, instance_type=instance,
                image_id="docker:" + lease.spec["image"],
                **({"disk_size": lease.spec["scratchGb"]} if "scratchGb" in lease.spec else {}),
                labels={"oc-lease": lease.id, "oc-run": lease.tag},
            ) for context in lease.contexts]
            task = self.sky.Task(name=lease.id, num_nodes=1).set_resources(resources)
        except Exception:
            raise Failure("invalid_config", "preflight") from None
        return lambda: self.submit(lease, task)

    def submit(self, lease: Lease, task) -> str:
        return str(self.sky.launch(task, cluster_name=lease.id, retry_until_up=False,
                                   idle_minutes_to_autostop=None, down=False))

    def request_rows(self, request: str):
        return self.sky.api_status(request_ids=[request])

    def request_state(self, request: str) -> str:
        if not request:
            raise Failure("uncertain", "status")
        result = self.request_rows(request)
        if len(result) != 1 or result[0].request_id != request:
            raise Failure("uncertain", "status")
        return result[0].status

    def settle(self, request: str) -> str:
        while True:
            state = self.request_state(request)
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                return state
            time.sleep(1)

    def observe(self, lease: Lease, *, verify: bool = False) -> Observation:
        rows = self.clusters(lease.id)
        if len(rows) > 1:
            raise Failure("conflict")
        cloud_name = context = None
        if rows:
            row = rows[0]
            handle = row["handle"]
            resources = handle.launched_resources
            context, cloud_name = resources.region, handle.cluster_name_on_cloud
            labels = resources.labels or {}
            if (row["name"] != lease.id or str(resources.cloud).lower() != "kubernetes"
                    or context not in lease.contexts or labels.get("oc-run") != lease.tag
                    or labels.get("oc-lease") != lease.id or not cloud_name):
                raise Failure("conflict")
            if verify and (row["status"] != self.sky.ClusterStatus.UP or row["autostop"] != -1):
                raise Failure("uncertain", "status")
        expected = lease.identity or lease.cleanup_identity
        if expected:
            if rows and (cloud_name != expected["cloudName"] or context != expected["context"]):
                raise Failure("conflict")
        # A failed placement may leave a service on a different eligible
        # context. Always check the full launch set before certifying absence.
        # While the API owns a live environment, first verify and release
        # its exact target even if an unrelated context has gone offline.
        contexts = [context] if rows and (expected or lease.stopping) else list(lease.contexts)
        pod = None
        services = False
        for ctx in contexts:
            if ctx not in self.contexts or quota(ctx, self.namespace, lease.spec)[0] != lease.contexts[ctx]:
                raise Failure("conflict")
            for item in read(ctx, self.namespace, "pods"):
                meta = item["metadata"]
                labels = meta.get("labels", {})
                runtime = labels.get("skypilot-cluster-name", "")
                if (not related(meta, lease.id)
                        and (not expected or meta["uid"] != expected["uid"])):
                    continue
                if (pod or labels.get("oc-run") != lease.tag or labels.get("oc-lease") != lease.id
                        or labels.get("ray-node-type") != "head" or not runtime
                        or (rows and (runtime != cloud_name or ctx != context))):
                    raise Failure("conflict")
                if verify:
                    if not matches(item, lease.spec):
                        raise Failure("policy")
                    if meta.get("deletionTimestamp") or item["status"]["phase"] != "Running":
                        raise Failure("uncertain", "status")
                statuses = item["status"].get("containerStatuses") or [{}]
                status = statuses[0]
                if verify and (len(statuses) != 1 or not status.get("ready")
                               or not status.get("containerID") or not status.get("imageID")):
                    raise Failure("uncertain", "status")
                pod = {
                    "context": ctx, "namespace": self.namespace, "clusterKey": lease.contexts[ctx],
                    "cloudName": runtime, "pod": meta["name"], "uid": meta["uid"],
                    "containerId": status.get("containerID", ""), "imageId": status.get("imageID", ""),
                    "requestId": lease.launch, "tag": lease.tag, "intent": lease.digest(),
                }
                if lease.identity and pod != lease.identity:
                    raise Failure("conflict")
            services |= any(related(s["metadata"], lease.id)
                            for s in read(ctx, self.namespace, "services"))
        return Observation(bool(rows), pod, services)

    def down(self, lease: Lease) -> str:
        return str(self.sky.down(lease.id))
