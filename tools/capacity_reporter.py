"""Publish the scheduler's aggregate headroom for the worker pool."""
import argparse
import json
import os
import re
import subprocess
import time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR

ANNOTATION = "code.openclaw.local/capacity-v1"
KEYS = ("cpu", "memory", "ephemeral-storage")
SCALE = {"": 1, "m": Decimal("0.001"), "u": Decimal("0.000001"), "n": Decimal("0.000000001")}
for n, ch in enumerate("KMGTPE", 1):
    SCALE[ch + "i"] = 1024**n
    SCALE["k" if ch == "K" else ch] = 1000**n


def require(ok):
    if not ok:
        raise ValueError("unexpected node, quota or accounting")


def amount(value, resource, ceil):
    match = re.fullmatch(r"(\d+(?:\.\d+)?)([A-Za-z]*)", value)
    require(match and match[2] in SCALE)
    x = Decimal(match[1]) * SCALE[match[2]]
    if resource == "cpu":
        x *= 1000
    return int(x.to_integral_value(rounding=ROUND_CEILING if ceil else ROUND_FLOOR))


def reservations(description):
    # kubectl already accounts for init, sidecar and container requests. Use
    # only the totals after the workload table, never store workload names.
    (_, summary) = description.split("\nAllocated resources:\n")
    counts = re.findall(r"^Non-terminated Pods:\s+\((\d+) in total\)", description, re.M)
    require(len(counts) == 1)
    req = {"pods": int(counts[0])}
    for key in KEYS:
        values = re.findall(r"^\s*" + re.escape(key) + r"[ \t]+(\S+)[ \t]+\(\d+%\)", summary, re.M)
        require(len(values) == 1)
        req[key] = amount(values[0], key, True)
    return req


def worker_requests(pods):
    # Read only this namespace, only on this node. The controller allows
    # one ordinary container. Reject shapes with extra resource accounting.
    usage = {}
    for pod in pods:
        if pod["status"]["phase"] in ("Succeeded", "Failed"):
            continue
        spec = pod["spec"]
        require(len(spec["containers"]) == 1 and not any(spec.get(key) for key in
                ("overhead", "initContainers", "resources")))
        requests = spec["containers"][0]["resources"]["requests"]
        row = {k: amount(requests.get(k, "0"), k, True) for k in KEYS}
        usage[pod["metadata"]["uid"]] = dict(row, pods=1)
    return usage


def snapshot(node, requests, total, free, now, workers=None):
    status = node["status"]
    counts = {k: amount(status["allocatable"][k], k, False) for k in (*KEYS, "pods")}
    reserved = total - counts["ephemeral-storage"]
    require(total == amount(status["capacity"]["ephemeral-storage"], "ephemeral-storage", False)
            and 0 <= reserved <= total and 0 <= free <= total)
    conditions = {c["type"]: c["status"] for c in status["conditions"]}
    healthy = (conditions.get("Ready") == "True" and not node.get("spec", {}).get("unschedulable")
               and not any(t["effect"] in ("NoSchedule", "NoExecute") for t in node["spec"].get("taints", []))
               and all(conditions.get(k) != "True" for k in ("MemoryPressure", "DiskPressure", "PIDPressure")))
    def remainder(used):
        result = {k: max(0, counts[k] - used[k]) for k in counts}
        result["ephemeral-storage"] = min(result["ephemeral-storage"], max(0, free - reserved))
        return result
    other = {k: requests[k] - sum(row[k] for row in (workers or {}).values()) for k in counts}
    require(min(other.values()) >= 0)
    return dict(at=now, ready=int(healthy), available=remainder(requests), pool=remainder(other), allocatable=counts,
                requests=requests, filesystemFree=free, filesystemReserved=reserved)


def report(site, action):
    cli = ["kubectl", "--context=" + site.context]
    root, name = site.filesystem, site.node
    node_uid, quota_uid = site.node_uid, site.quota_uid
    def k(*args, payload=None):
        result = subprocess.run([*cli, "--request-timeout=8s", *args],
                                input=b"" if payload is None else json.dumps(payload).encode(),
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=16, check=True)
        return result.stdout
    at = int(time.time())
    node, = json.loads(k("get", "nodes", "-o", "json"))["items"]
    require(node["metadata"]["uid"] == node_uid and node["metadata"]["name"] == name)
    def workers():
        return worker_requests(json.loads(k("-n", site.namespace, "get", "pods", "--field-selector",
                                            "spec.nodeName=" + name, "-o", "json"))["items"])
    before = workers()
    used = reservations(k("describe", "node", name, "--show-events=false").decode())
    # Discard a sample spanning a worker start, resize or release. The next
    # pass publishes a coherent baseline. No pod identity leaves this host.
    require(workers() == before)
    stat = os.statvfs(root)
    data = snapshot(node, used, stat.f_blocks * stat.f_frsize, stat.f_bavail * stat.f_frsize, at, before)
    quota = json.loads(k("-n", site.namespace, "get", "resourcequota", site.quota, "-o", "json"))
    meta = quota["metadata"]
    require(meta["uid"] == quota_uid and not meta.get("deletionTimestamp")
            and all(kind + "." + key in quota["spec"]["hard"]
                    for kind in ("requests", "limits") for key in KEYS)
            and int(time.time()) - at <= 20)
    if action == "read":
        return data
    value = json.dumps(data, sort_keys=True, separators=(",", ":"))
    patch = [{"op": "test", "path": "/metadata/uid", "value": quota_uid},
             {"op": "test", "path": "/metadata/resourceVersion", "value": meta["resourceVersion"]}]
    if meta.get("annotations") is None:
        patch.append({"op": "add", "path": "/metadata/annotations", "value": {}})
    patch.append({"op": "add", "path": "/metadata/annotations/" + ANNOTATION.replace("/", "~1"), "value": value})
    flags = ["--dry-run=server"] if action == "preview" else []
    edited = json.loads(k("-n", site.namespace, "patch", "resourcequota", site.quota,
                          "--type=json", "--patch-file=/dev/stdin", *flags, "-o", "json", payload=patch))
    require(edited["metadata"]["uid"] == quota_uid and edited["spec"] == quota["spec"]
            and edited["metadata"]["annotations"] == {**(meta.get("annotations") or {}), ANNOTATION: value})
    return data


def main(site, action):
    require(action in ("read", "preview", "serve"))
    if action != "serve":
        print(json.dumps(report(site, action)))
        return
    ok = True
    while True:
        start = time.monotonic()
        try:
            report(site, action)
            if not ok:
                print("Capacity reporting recovered", flush=True)
            ok = True
        except Exception as error:
            if ok:
                print("Capacity sample unavailable", type(error).__name__, flush=True)
            ok = False
        time.sleep(max(1, 20 - (time.monotonic() - start)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["read", "preview", "serve"])
    for key in ["context", "namespace", "node", "node-uid", "quota", "quota-uid", "filesystem"]:
        parser.add_argument("--" + key, required=True)
    args = parser.parse_args()
    main(args, args.action)
