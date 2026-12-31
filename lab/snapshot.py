"""Cross-check the real node against an active placement in the synthetic lab."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import secrets
import subprocess

ROOT = Path(__file__).resolve().parent.parent
PROBE = r"""
import json, os, signal, subprocess, sys, time
from pathlib import Path
state = Path("/home/node/.oc-session")
pid, started = (state / "node.pid").read_text().split()
uid, workspace, action, nonce = sys.argv[1:]
work = Path(workspace).resolve()
proc = Path("/proc") / pid
assert os.getuid() == proc.stat().st_uid == 1000
assert os.environ["OC_RUNTIME_UID"] == uid
assert work.is_relative_to(state / "node-host")
assert "workspaces" in work.parts and (work / "sum.test.cjs").is_file()
with_pid = os.pidfd_open(int(pid))
assert (proc / "stat").read_text().rsplit(")", 1)[1].split()[19] == started
content = (work / "sum.cjs").read_text()
marker = work / "interrupted.txt"
if action == "interrupt":
    assert content.endswith("a + b;\n")
    assert nonce and not marker.exists()
    for _ in range(600):
        if marker.exists() and marker.stat().st_size:
            assert marker.read_text() == "uncheckpointed-" + nonce + "\n"
            signal.pidfd_send_signal(with_pid, signal.SIGKILL)
            print(json.dumps(dict(time=time.time(), uid=uid, nodeTerminated=int(pid),
                                  probeWrites=1, previous=content)))
            break
        time.sleep(.1)
    else:
        raise SystemExit("No interruption marker observed")
else:
    names = sorted(x.split(b"=")[0].decode() for x in (proc / "environ").read_bytes().split(b"\0") if x)
    exported = ["HOME", "LANG", "LOGNAME", "OPENCLAW_STATE_DIR", "PATH", "USER"]
    git = subprocess.check_output(["git", "-C", workspace, "status", "--short"], text=True,
                                  env={"HOME": "/home/node", "PATH": "/usr/local/bin:/usr/bin:/bin"})
    print(json.dumps(dict(time=time.time(), uid=uid, node_uid=proc.stat().st_uid, names=names,
        setup_file=(state / "setup-code").exists(), token=Path("/var/run/secrets/kubernetes.io/serviceaccount/token").exists(),
        socket=Path("/var/run/docker.sock").exists(), kubeconfig=Path("/home/node/.kube/config").exists(),
        memory_peak=int(Path("/sys/fs/cgroup/memory.peak").read_text()),
        cpu_usec=int(Path("/sys/fs/cgroup/cpu.stat").read_text().split()[1]),
        contents=content, git=git, marker=marker.exists())), flush=True)
    assert names == exported
"""


def main():
    if not __debug__:
        raise RuntimeError("The lab checks require Python assertions")
    args = argparse.ArgumentParser()
    args.add_argument("dispatch", type=Path)
    args.add_argument("context", choices=["k3d-oc-swift", "k3d-oc-spare"])
    args.add_argument("--interrupt", metavar="PREVIOUS_SNAPSHOT", type=Path,
                      help="Terminate the previously observed lab node while its interruption probe runs")
    args = args.parse_args()
    dispatch = json.loads(args.dispatch.read_bytes())
    placement = dispatch["placement"]
    assert placement["state"] == "active" and placement["providerId"] == "skypilot"
    # The Gateway's managed path encodes the current environment, session and
    # epoch. Compare all three before inspecting the actual checked-out tree.
    path = Path(placement["remoteWorkspaceDir"])
    assert path.parts[-4:] == ("workspaces", sha256(placement["environmentId"].encode()).hexdigest()[:16],
                               sha256(dispatch["sessionId"].encode()).hexdigest()[:32],
                               str(placement["activeOwnerEpoch"]))
    command = ["kubectl", "--kubeconfig", str(ROOT / "skyhome/.kube/config"),
               "--context", args.context, "-n", "oc-sky-lab"]
    pod, = json.loads(subprocess.check_output(command + ["get", "pods", "-o", "json"]))["items"]
    meta, spec = pod["metadata"], pod["spec"]
    lease = meta["labels"]["oc-lease"]
    assert spec["containers"][0]["image"].startswith("oc-sky-lab:")
    receipt = json.loads((ROOT / "skyhome/.oc-leases" / (lease + ".json")).read_bytes())
    exact = receipt["identity"]
    assert not receipt["closed"] and not receipt["stopping"] and receipt["id"] == lease
    assert exact["uid"] == meta["uid"] and exact["pod"] == meta["name"]
    assert exact["context"] == args.context and exact["namespace"] == "oc-sky-lab"
    assert exact["tag"] == meta["labels"]["oc-run"]
    assert exact["containerId"] == pod["status"]["containerStatuses"][0]["containerID"]
    nonce = ""
    if args.interrupt:
        previous = json.loads(args.interrupt.read_bytes())
        assert previous["observed"]["uid"] == meta["uid"]
        assert not previous["observed"]["marker"] and previous["lease"] == lease
        assert previous["environmentId"] == placement["environmentId"]
        nonce = previous["nonce"]
    observed = json.loads(subprocess.check_output(command + [
        "exec", meta["name"], "-c", "ray-node", "--", "setpriv", "--reuid=1000", "--regid=1000",
        "--clear-groups", "--no-new-privs", "python3", "-I", "-c", PROBE, meta["uid"],
        placement["remoteWorkspaceDir"], "interrupt" if args.interrupt else "inspect", nonce,
    ], timeout=90))
    print(json.dumps(dict(lease=lease, context=args.context, pod=meta["name"], nonce=nonce or secrets.token_hex(16),
                          environmentId=placement["environmentId"], observed=observed)))
    if not args.interrupt:
        assert not any(observed[k] for k in ("setup_file", "token", "socket", "kubeconfig"))


if __name__ == "__main__":
    main()
