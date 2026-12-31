"""Read lab infrastructure directly. Output deliberately excludes pod environments and request bodies."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

import sky

ROOT = Path(__file__).resolve().parent.parent
CONTEXTS = ["k3d-oc-swift", "k3d-oc-spare"]


def command(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=20).stdout


def namespace(context):
    def get(resource):
        return json.loads(command("kubectl", "--context", context, "-n", "oc-sky-lab",
                                  "--request-timeout=8s", "get", resource, "-o", "json"))["items"]
    pods = []
    for p in get("pods"):
        container = p["spec"]["containers"][0]
        pods.append({"name": p["metadata"]["name"], "uid": p["metadata"]["uid"],
                     "lease": p["metadata"]["labels"].get("oc-lease"),
                     "image": container["image"], "resources": container["resources"],
                     "state": p["status"]["phase"]})
    return {"pods": pods, "services": [s["metadata"]["name"] for s in get("services")],
            "quotaUsed": [q["status"]["used"] for q in get("resourcequotas")]}


def usage(unit):
    values = command("systemctl", "show", unit, "-p", "MemoryCurrent", "-p", "MemoryPeak",
                     "-p", "CPUUsageNSec", "-p", "ActiveState")
    return dict(row.split("=", 1) for row in values.splitlines())


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--clean", action="store_true", help="Require both namespaces and server to be empty")
    params = args.parse_args()
    if Path.home() != ROOT / "skyhome":
        raise RuntimeError("Use the isolated lab home")
    namespaces = {context: namespace(context) for context in CONTEXTS}
    active = [{"name": item["name"], "status": str(item["status"]),
               "region": item["handle"].launched_resources.region}
              for item in sky.get(sky.status())]
    leases = [json.loads(p.read_bytes()) for p in sorted((Path.home() / ".oc-leases").glob("oc-*.json"))]
    requests = [{"id": r.request_id, "lease": r.cluster_name, "name": r.name, "status": r.status}
                for r in sky.api_status(all_status=True) if r.name in ("sky.launch", "sky.down")]
    pending = [r["id"] for r in requests if r["status"] not in ("SUCCEEDED", "FAILED", "CANCELLED")]
    unresolved = [lease["id"] for lease in leases if not lease["closed"]]
    clean = (not (active or pending or unresolved)
             and all(not (ns["pods"] or ns["services"]) for ns in namespaces.values()))
    print(json.dumps(dict(time=datetime.now(timezone.utc).isoformat(), namespaces=namespaces,
                          active=active, unresolved=unresolved, pending=pending, requests=requests,
                          closed=sum(r["closed"] for r in leases), clean=clean,
                          units={u: usage(u) for u in ("oc-qualification-api", "oc-test-gateway")})))
    if params.clean and not clean:
        sys.exit(1)


if __name__ == "__main__":
    main()
