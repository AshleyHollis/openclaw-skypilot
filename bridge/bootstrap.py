"""Run inside one ephemeral worker, as UID 1000. Only a stage name goes back."""
import fcntl
from hashlib import sha256
import http.client
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
from urllib.parse import urlsplit

HOME = Path("/home/node")
NODE = "/usr/local/bin/node"
STATE = HOME / ".oc-session"
STAGE = "verify"


def require(condition):
    if not condition:
        raise ValueError("bootstrap verification failed")


def download(artifact: dict, destination: Path):
    url = urlsplit(artifact["url"])
    require(url.scheme == "https" and url.hostname and not
            (url.username or url.password or url.query or url.fragment))
    pin = artifact.get("tlsFingerprint")
    if pin:
        pin = re.sub(r"^sha256:?", "", pin.lower()).replace(":", "")
        require(re.fullmatch(r"[0-9a-f]{64}", pin))
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE  # Authenticate the exact leaf below before sending a bearer.
    else:
        context = ssl.create_default_context()
    conn = http.client.HTTPSConnection(url.hostname, url.port, context=context, timeout=45)
    try:
        conn.connect()
        if pin:
            require(sha256(conn.sock.getpeercert(binary_form=True)).hexdigest() == pin)
        conn.request("GET", url.path, headers={"Authorization": "Bearer " + artifact["token"]})
        response = conn.getresponse()
        require(response.status == 200)
        digest = sha256()
        count = 0
        with destination.open("xb") as out:
            while chunk := response.read(1024 * 1024):
                count += len(chunk)
                require(count <= artifact["bytes"])
                digest.update(chunk)
                out.write(chunk)
        require(count == artifact["bytes"] and digest.hexdigest() == artifact["sha256"])
    finally:
        conn.close()


def unpack(archive: Path, root: Path):
    seen = set()
    with tarfile.open(archive, "r|gz") as contents:
        for item in contents:
            path = PurePosixPath(item.name)
            require(path.parts and path.parts[0] == "package" and ".." not in path.parts
                    and "\\" not in item.name and path not in seen)
            seen.add(path)
            dest = root.joinpath(*path.parts[1:])
            if item.isdir():
                dest.mkdir(mode=0o700, parents=True, exist_ok=True)
                continue
            require(item.isfile() and not item.issparse())
            dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with contents.extractfile(item) as src, dest.open("xb") as output:
                shutil.copyfileobj(src, output)
            dest.chmod(0o700 if item.mode & 0o111 else 0o600)


def verify(root: Path, artifact: dict):
    package = json.loads((root / "package.json").read_text())
    version = artifact["openclawVersion"]
    require(package["name"] == "openclaw" and package["version"] == version)
    inventory = (root / "node-runtime.manifest.json").read_bytes()
    require(sha256(inventory).hexdigest() == artifact["manifestSha256"])
    build = json.loads((root / "node-runtime.json").read_bytes())
    require(build["buildId"] == artifact["buildId"] and build["openclawVersion"] == version
            and build.get("install", "bundle") == "bundle")
    require(platform.machine() == "x86_64" and sys.platform == "linux")
    require(any(t["platform"] == "linux" and t["arch"] == "x64" and not t.get("prefix")
                for t in build["platforms"]))
    result = subprocess.run([NODE, str(root / "openclaw.mjs"), "--version"], check=True,
                            capture_output=True, text=True, timeout=60)
    require(result.stdout.split()[:2] == ["OpenClaw", version])


def boot(uid: str):
    require(os.environ.get("OC_RUNTIME_UID") == uid and os.getuid() == 1000)
    os.umask(0o077)
    os.environ.clear()
    os.environ.update(HOME=str(HOME), USER="node", LOGNAME="node", LANG="C.UTF-8",
                      PATH="/usr/local/bin:/usr/bin:/bin", OPENCLAW_STATE_DIR=str(STATE))
    os.chdir(HOME)
    payload = json.load(sys.stdin)
    artifact = payload["artifact"]
    require(re.fullmatch("[a-f0-9]{64}", artifact["sha256"]))
    STATE.mkdir(mode=0o700, exist_ok=True)
    with (STATE / "bootstrap.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        install_and_connect(payload, artifact)


def process_start(pid: int) -> str:
    # The CLI may change its process title. Use the kernel start time to
    # distinguish the original process from a reused PID.
    proc = Path("/proc") / str(pid)
    require(pid > 1 and proc.stat().st_uid == os.getuid())
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    require(fields[0] != "Z")
    return fields[19]


def install_and_connect(payload: dict, artifact: dict):
    global STAGE
    runtime = STATE / "runtime"
    package = runtime / "node_modules/openclaw"
    cli = str(package / "openclaw.mjs")
    marker = STATE / "bootstrap-sha256"
    pid = STATE / "node.pid"
    if marker.exists():
        require(marker.read_text() == artifact["sha256"])
        if pid.exists():
            # A response may have been lost after connect. Only the Gateway can
            # decide if this device is authenticated, never this process check.
            fields = pid.read_text().split()
            require(len(fields) == 2 and all(field.isdecimal() for field in fields))
            original, started = fields
            try:
                if process_start(int(original)) == started:
                    return
            except FileNotFoundError:
                pass
        require(payload["mode"] == "resume")
    else:
        require(payload["mode"] == "connect" and not runtime.exists())
        with tempfile.TemporaryDirectory(dir=STATE) as temp:
            archive, stage = Path(temp) / "runtime.tgz", Path(temp) / "runtime"
            root = stage / "node_modules/openclaw"
            STAGE = "download"
            download(artifact, archive)
            STAGE = "archive"
            unpack(archive, root)
            STAGE = "runtime"
            verify(root, artifact)
            stage.rename(runtime)
        STAGE = "plugins"
        plugins = artifact["enabledPluginIds"]
        if plugins:
            subprocess.run([NODE, cli, "plugins", "enable", *plugins], timeout=60 * len(plugins),
                           check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        # The node only hosts the Codex exec-server. App-server settings and
        # all provider login helpers stay on the Gateway.
        marker.write_text(artifact["sha256"])
    STAGE = "connect"
    os.environ["PATH"] += ":" + str(package / "dist/worker-tools/bin")
    if payload["mode"] == "connect":
        target = STATE / "setup-code"
        with target.open("x") as f:
            f.write(payload["setupCode"] + "\n")
        arguments = ["connect", "--target-file", str(target)]
    else:
        require(payload["mode"] == "resume")
        arguments = ["node", "run", "--resume-device", payload["deviceId"]]
    with (STATE / "node.log").open("ab") as log:
        # A killed launcher releases its lock even if the node has started.
        # A pending or incomplete PID record cannot authorize another start.
        pid.write_text("pending")
        child = subprocess.Popen([NODE, cli, *arguments, "--ephemeral", "--display-name",
                                  payload["displayName"]], stdin=subprocess.DEVNULL,
                                 stdout=log, stderr=log, start_new_session=True, cwd=runtime)
    pid.write_text(f"{child.pid} {process_start(child.pid)}")


if __name__ == "__main__":
    try:
        boot(sys.argv[1])
    except Exception:
        print(STAGE)
        sys.exit(1)
    print("started")
