"""Preview, queue and monitor prepared OpenClaw sessions. Run on the Gateway host."""
from contextlib import contextmanager
import hashlib
import tempfile
import time
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

ROOT = Path(os.environ.get("OPENCLAW_STATE_DIR", Path(os.environ.get("OPENCLAW_HOME", Path.home())) / ".openclaw"))
CONFIG = Path(os.environ.get("OPENCLAW_CONFIG_PATH", ROOT / "openclaw.json"))
QUEUE: Path | None = None
SSH: Path
NUMBER = r"(?:0|[1-9][0-9]*)(?:\.[0-9]{1,3})?"


def size(name, defaults):
    fields = dict(defaults)
    if name == "profile":
        return fields
    parts = name.split("-")
    for label, field in [("cpu", "cpus"), ("ram", "memoryGb"), ("scratch", "scratchGb")]:
        if parts and parts[0] == label:
            if len(parts) < 2:
                raise ValueError()
            raw = parts[1]
            pattern = "[1-9][0-9]*" if label == "scratch" else NUMBER
            if not re.fullmatch(pattern, raw) or float(raw) <= 0:
                raise ValueError()
            fields[field] = float(raw) if "." in raw else int(raw)
            parts = parts[2:]
    if parts or len(name) > 128:
        raise ValueError()
    return fields


def capacity(jobs):
    packet = dict(version=1, action="capacity", budgetSeconds=45, jobs=jobs)
    p = subprocess.run([
        "/usr/bin/ssh", "-F", str(SSH), "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
        "-oIdentitiesOnly=yes", "-oForwardAgent=no", "-oConnectTimeout=8",
        "-oServerAliveInterval=15", "-oServerAliveCountMax=2", "-oClearAllForwardings=yes",
        "skypilot", "bridge"], cwd="/", env={"PATH": "/usr/bin:/bin"},
        input=json.dumps(packet).encode(), capture_output=True, timeout=56, check=True)
    reply = json.loads(p.stdout)
    if (reply.get("version") != 1 or reply.get("status") != "capacity"
            or len(reply["jobs"]) != len(jobs) or not isinstance(reply["sites"], dict) or not reply["sites"]):
        raise ValueError()
    return reply


def gateway(method, params, seconds):
    # This CLI only reads the selected session. The Gateway service owns dispatch.
    if method != "sessions.describe":
        raise ValueError("Unsupported session request")
    program = shutil.which("openclaw")
    if not program or not Path(program).is_absolute():
        raise OSError("Check the OpenClaw CLI on the Gateway PATH")
    p = subprocess.run([program, "gateway", "call", method, "--json",
                        "--timeout", str(seconds * 1000), "--params", json.dumps(params)],
                       check=True, capture_output=True, timeout=seconds + 35)
    return json.loads(p.stdout)


def sync_dir(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def queue_lock():
    # Serialize publishers, including a repeated command from another chat.
    # Dispatch and cancellation arbitrate by rename of the same source file.
    import fcntl
    fd = os.open(QUEUE, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def key_hash(key):
    return hashlib.sha256(key.encode()).hexdigest()


def latest(key):
    prefix = key_hash(key) + "-"
    return max((p for p in QUEUE.glob(prefix + "*") if p.name[len(prefix):].isdigit()
                and p.is_dir() and not p.is_symlink()),
               key=lambda p: int(p.name[len(prefix):]), default=None)


def cancel(path):
    try:
        os.rename(path / "queued.json", path / "cancelled.json")
    except FileNotFoundError:
        return False
    sync_dir(path)
    return True


def ticket_data(path):
    for state in ("queued", "sending", "cancelled"):
        try:
            return state, json.loads((path / (state + ".json")).read_bytes())
        except FileNotFoundError:
            continue
    raise ValueError("No matching request")


def report_ticket(path):
    state, data = ticket_data(path)
    reply = dict(ticket=path.name, machineClass=data["machineClass"], sessionId=data["sessionId"],
                 queued=state == "queued", submitted=None if state == "sending" else False, dispatchStatus=state)
    if state == "sending" and (path / "result.json").is_file():
        reply.update(json.loads((path / "result.json").read_bytes()))
    return reply


def enqueue(row, machine):
    place = row.get("placement") or {}
    obj = dict(key=row["key"], sessionId=row["sessionId"], state=place.get("state") or "local",
               generation=place.get("generation"), environmentId=place.get("environmentId"), machineClass=machine)
    if not obj["key"] or not obj["sessionId"] or obj["state"] not in ("local", "failed", "reclaimed"):
        raise ValueError("Check placement")
    with queue_lock():
        old = latest(row["key"])
        now = time.time_ns() // 1000
        if old:
            status, prev = ticket_data(old)
            now = max(now, prev.pop("submittedAt") + 1)
            reply = report_ticket(old)
            if status != "cancelled" and (prev == obj or reply["queued"] or reply["submitted"] is None):
                if prev == obj:
                    return old
                raise ValueError("Check the previous ticket")
        dest = QUEUE / (key_hash(row["key"]) + "-" + str(now))
        temp = Path(tempfile.mkdtemp(dir=QUEUE, prefix=".submit-"))
        try:
            body = json.dumps(dict(obj, submittedAt=now), separators=(",", ":")).encode()
            if len(body) >= 8192:
                raise ValueError("Check the session key")
            with (temp / "queued.json").open("xb") as f:
                os.chmod(f.name, 0o600)
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            sync_dir(temp)
            os.rename(temp, dest)
            sync_dir(QUEUE)
        finally:
            if temp.is_dir():
                (temp / "queued.json").unlink(missing_ok=True)
                temp.rmdir()
        return dest


def describe(key):
    row = gateway("sessions.describe", {"key": key}, 45)["session"]
    if (row.get("key") != key or not row.get("sessionId") or
            (row.get("placement") or {}).get("state") not in (None, "local", "reclaimed", "failed")):
        raise ValueError("Check session placement")
    return row


def print_report(report):
    for ctx, site in report["sites"].items():
        text = f"{ctx}  {site['state']}"
        if "cpuMillis" in site:
            text += (f"  {site['cpuMillis']/1000:g} cores"
                     f"  {site['memoryBytes']//10**6/1000:g} GB RAM"
                     f"  {site['scratchBytes']//10**9} GB scratch"
                     f"  {site['podHeadroom']} physical pod positions")
        if "ageSeconds" in site:
            text += f"  sample age {site['ageSeconds']}s"
        print(text, flush=True)
    controller = report.get("controller", {})
    if controller.get("freeBytes") is not None:
        print("SkyPilot can start", controller["freeBytes"] // controller["launchBytes"],
              "more launches now, subject to site capacity", flush=True)
    for job in report["jobs"]:
        outcome = job["site"]
        if job.get("wait") == "controller":
            outcome = f"waiting for startup memory ({job['plannedSite']})"
        elif not outcome:
            outcome = "waiting for site capacity" if job["possible"] else "exceeds all sites"
        print(job["machineClass"], "->", outcome, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sizes", nargs="*", help="profile, cpu-2-ram-8-scratch-20 or a subset in that order")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--dispatch", metavar="KEY", help="queue one prepared session and wait if it currently fits")
    actions.add_argument("--enqueue", action="append", metavar=("KEY", "SIZE"), nargs=2,
                         help="queue one or more prepared sessions without waiting. Repeat for a batch")
    actions.add_argument("--status", metavar="KEY", help="show the latest dispatch and current native placement")
    actions.add_argument("--cancel", metavar="KEY", help="cancel only a waiting request")
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    args = parser.parse_args()
    if args.dispatch and len(args.sizes) != 1:
        parser.error("Provide exactly one size or profile with --dispatch.")
    if (args.enqueue or args.status or args.cancel) and args.sizes:
        parser.error("Use --enqueue KEY SIZE for each member of a batch. Status and cancel take only KEY.")
    global QUEUE, SSH
    if not os.getuid() or os.getuid() != os.geteuid():
        raise SystemExit("Run as the unprivileged Gateway user.")
    conf = json.loads(CONFIG.read_bytes())
    settings = conf["plugins"]["entries"]["skypilot"]["config"]
    profile = conf["cloudWorkers"]["profiles"]["skypilot"]
    SSH = Path(settings["sshConfig"])
    QUEUE = Path(settings["queueDirectory"])
    if (not SSH.is_absolute() or profile["provider"] != "skypilot" or settings["maxActive"] != "capacity"
            or not QUEUE.is_dir() or QUEUE == ROOT or not QUEUE.is_relative_to(ROOT)
            or QUEUE.resolve(strict=True) != QUEUE or QUEUE.stat().st_uid != os.getuid()
            or QUEUE.stat().st_mode & 0o077):
        raise SystemExit("Check the Gateway transport and private queue. No request sent.")
    if args.status or args.cancel:
        key = args.status or args.cancel
        path = latest(key)
        if path is None:
            raise SystemExit("No queue entry for that session.")
        cancelled = bool(args.cancel and cancel(path))
        result = report_ticket(path)
        if args.cancel:
            result["cancelled"] = cancelled
        if args.status:
            try:
                row = gateway("sessions.describe", {"key": key}, 45)["session"]
                if row["sessionId"] == result["sessionId"] and row["key"] == key:
                    p = row.get("placement") or {}
                    result["current"] = {k: p.get(k) for k in ("state", "environmentId", "generation", "profileId")}
                else:
                    result["current"] = "changed"
            except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
                result["current"] = "unavailable"
        print(json.dumps(result))
        return 0 if not args.cancel or cancelled else 3
    keys = [args.dispatch] if args.dispatch else [x[0] for x in args.enqueue or []]
    names = [x[1] for x in args.enqueue] if args.enqueue else args.sizes
    if len(set(keys)) != len(keys):
        parser.error("Use a different session for each job.")
    try:
        jobs = [size(name, profile["settings"]) for name in names]
    except (ValueError, OverflowError):
        parser.error("Expected positive CPU cores, decimal GB RAM and whole GB scratch in that order.")
    try:
        rows = [describe(key) for key in keys]
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        raise SystemExit("Check the selected session identities and placements. No queue changes made.") from None
    try:
        report = capacity(jobs)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        raise SystemExit("Site capacity unavailable. No queue changes made.") from None
    for job, name in zip(report["jobs"], names):
        job["machineClass"] = name
    if not args.json:
        print_report(report)
    code = 0
    if keys:
        receipts = [None] * len(keys)
        for i in sorted(range(len(rows)), key=lambda i: report["jobs"][i]["rank"]):
            choice = report["jobs"][i]
            if not choice["possible"]:
                receipts[i] = dict(submitted=False, queued=False, dispatchStatus="oversized", sessionId=rows[i]["sessionId"])
                code = 3
                continue
            try:
                dest = enqueue(rows[i], names[i])
                receipt = report_ticket(dest)
                if args.dispatch and choice["site"]:
                    end = time.monotonic() + 1200
                    while time.monotonic() < end and receipt["dispatchStatus"] in ("queued", "sending"):
                        time.sleep(2)
                        receipt = report_ticket(dest)
                receipts[i] = receipt
                if receipt["dispatchStatus"] in ("changed", "oversized", "unconfirmed"):
                    code = 3
            except (OSError, ValueError, KeyError):
                receipts[i] = dict(submitted=None, dispatchStatus="check-status", sessionId=rows[i]["sessionId"])
                code = 3
        if args.dispatch:
            report.update(receipts[0])
        else:
            report["tickets"] = receipts
        if not args.json:
            print(json.dumps(receipts))
    if args.json:
        print(json.dumps(report))
    return code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        raise SystemExit("Gateway state unavailable. Check the original session and queue before retrying.") from None
