"""Exercise the lab's egress rule against a disposable listener on the Gateway."""
import ipaddress
import json
from pathlib import Path
import socket
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
CODE = """
import json, os, socket, sys
assert os.getuid() == 1000 and os.environ['OC_RUNTIME_UID'] == sys.argv[1]
def reachable(port):
    try:
        with socket.create_connection((sys.argv[2], port), timeout=3):
            return True
    except OSError:
        return False
print(json.dumps(dict(uid=sys.argv[1], gateway=reachable(18789), other=reachable(int(sys.argv[3])),
    token=os.path.exists('/var/run/secrets/kubernetes.io/serviceaccount/token'),
    socket=os.path.exists('/var/run/docker.sock'),
    admin=os.access('/root/.kube/config', os.R_OK), kube=os.access('/home/node/.kube/config', os.R_OK))))
"""


def main():
    ip = str(ipaddress.IPv4Address(sys.argv[1]))
    ctx = sys.argv[2]
    if ctx not in ("k3d-oc-swift", "k3d-oc-spare"):
        raise ValueError("Disposable context required")
    cmd = ["kubectl", "--kubeconfig", str(ROOT / "skyhome/.kube/config"),
           "--context", ctx, "-n", "oc-sky-lab"]
    items = json.loads(subprocess.check_output(cmd + ["get", "pods", "-o", "json"]))["items"]
    pod, = items
    name = pod["metadata"]["name"]
    uid = pod["metadata"]["uid"]
    with socket.socket() as server:
        server.bind((ip, 0))
        port = server.getsockname()[1]
        server.listen()
        with socket.create_connection((ip, port), timeout=2):
            pass
        result = json.loads(subprocess.check_output(cmd + [
            "exec", name, "-c", "ray-node", "--", "setpriv", "--reuid=1000", "--regid=1000",
            "--clear-groups", "--no-new-privs", "python3", "-I", "-c", CODE, uid, ip, str(port),
        ], timeout=25))
    print(json.dumps(result))
    if result["uid"] != uid or not result["gateway"] or any(
            result[k] for k in ("other", "token", "socket", "admin", "kube")):
        raise SystemExit("Unexpected access in worker")


if __name__ == "__main__":
    main()
