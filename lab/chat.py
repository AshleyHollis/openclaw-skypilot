"""Drive one synthetic chat via supported Gateway RPCs. Leave all approvals to the operator."""
from argparse import ArgumentParser
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

ROOT = Path(__file__).resolve().parent.parent
SERVICE = ROOT / "lab/services.sh"
PROJECT = ROOT / "calculator"


def call(method, **params):
    start = time.monotonic()
    result = subprocess.run(["bash", str(SERVICE), "cli", "gateway", "call", method,
                             "--admin", "--timeout", "1200000", "--json", "--params", json.dumps(params)],
                            capture_output=True, timeout=1250)
    response = json.loads(result.stdout)
    if result.returncode:
        problem = response.get("error", {})
        raise RuntimeError(f"{method} {problem.get('code', 'failed')}")
    return response, round(time.monotonic() - start, 2)


def event(action, **params):
    print(json.dumps(dict(action=action, at=datetime.now(timezone.utc).isoformat(), **params)), flush=True)


def create(name, profile):
    params = dict(agentId="main", cwd=str(PROJECT), worktree=True, worktreeBaseRef="main",
                  label=name, worktreeName=name)
    if profile != "codex":
        params.update(agentRuntime="openclaw", model="fixture/fixture-model")
    reply, elapsed = call("sessions.create", **params)
    item = dict(key=reply["key"], sessionId=reply["sessionId"], profile=profile,
                worktree=reply["entry"]["spawnedCwd"])
    event("create", seconds=elapsed, **item)
    return item


def inspect(item):
    result, _ = call("sessions.describe", key=item["key"])
    row = result["session"]
    if row["sessionId"] != item["sessionId"]:
        raise RuntimeError("Session identity changed")
    return row.get("placement") or {}


def send(item, action, nonce=None):
    prompts = {
        "repair": "LAB_REPAIR Read sum.cjs, fix the error, run the supplied Node test. Keep edits uncommitted.",
        "verify": "LAB_VERIFY Read the saved edit and retest it. Confirm our previous result.",
        "codex": "LAB_CODEX Inspect sum.cjs using the shell, fix subtraction and run the Node test.",
        "interrupt": f"LAB_INTERRUPT {nonce} Run the interruption probe once.",
    }
    reply, elapsed = call("chat.send", sessionKey=item["key"], message=prompts[action],
                          idempotencyKey="lab-" + secrets.token_hex(16), deliver=False)
    event(action, seconds=elapsed, status=reply["status"], runId=reply["runId"])


def history(item):
    response, _ = call("chat.history", sessionKey=item["key"], limit=20)
    rows = []
    for msg in response["messages"]:
        if msg.get("role") not in ("toolResult", "assistant"):
            continue
        parts = [x["text"] for x in msg.get("content", []) if x.get("type") == "text"]
        if parts:
            rows.append(dict(role=msg["role"], tool=msg.get("toolName"),
                             text=" ".join(parts)[:1500], stop=msg.get("stopReason")))
    event("history", messages=rows)


def main():
    os.umask(0o077)
    parser = ArgumentParser()
    parser.add_argument("name", type=str)
    parser.add_argument("action", choices=["create", "dispatch", "repair", "verify", "resume", "codex", "history",
                                           "interrupt", "show", "swift", "spare", "reclaim"])
    parser.add_argument("--snapshot", type=Path, help="Snapshot from this worker for interruption only")
    args = parser.parse_args()
    if not re.fullmatch("[a-z][a-z0-9-]{0,39}", args.name):
        raise ValueError("Use a short lower-case lab name")
    profile = os.environ.get("PROFILE", "oc")
    if profile not in ("oc", "codex", "paired"):
        raise ValueError("Expected an isolated lab profile")
    if Path.home() != ROOT or not (PROJECT / "sum.test.cjs").is_file():
        raise RuntimeError("Use the isolated lab user and calculator project")
    file = ROOT / "setup" / ("chat-" + args.name + ".json")
    action = args.action
    if action == "create":
        with file.open("x") as output:
            json.dump(create(args.name, profile), output)
        return
    item = json.loads(file.read_bytes())
    if item["profile"] != profile:
        raise RuntimeError("Wrong lab profile")
    if action == "history":
        history(item)
        return
    current = inspect(item)
    if action == "resume":
        if current.get("state") != "reclaimed":
            raise RuntimeError("Wait for the idle release")
        # Manual reclaim also displays as reclaimed and can run locally. Only
        # send a wake probe when the Gateway recorded this idle transition.
        since = "@" + str(current["terminalAtMs"] // 1000 - 3)
        log = subprocess.check_output(["sudo", "journalctl", "-b", "-u", "oc-test-gateway",
                                       "-o", "cat", "--since", since], text=True)
        if "auto-suspended " + item["key"] + " after " not in log:
            raise RuntimeError("No matching Gateway auto-suspension")
        send(item, "verify")
        return
    if action in ("repair", "verify", "codex", "interrupt"):
        if current.get("state") != "active" or current.get("providerId") != "skypilot":
            raise RuntimeError("Expected an active SkyPilot worker")
        nonce = None
        if action == "interrupt":
            previous = json.loads(args.snapshot.read_bytes())
            if previous["environmentId"] != current["environmentId"] or previous["observed"]["marker"]:
                raise RuntimeError("Take a fresh snapshot of the active worker")
            nonce = previous["nonce"]
        send(item, action, nonce)
        return
    elapsed = 0
    if action in ("dispatch", "reclaim", "swift", "spare"):
        params = dict(key=item["key"])
        method = action
        if action in ("swift", "spare"):
            method = "move"
            params.update(expected=dict(generation=current["generation"], environmentId=current["environmentId"],
                                        ownerEpoch=current["activeOwnerEpoch"]),
                          target=dict(kind="profile", profileId=action))
        reply, elapsed = call("sessions." + method, **params)
        current = reply.get("placement") or {}
    item.update(placement=current)
    file.write_text(json.dumps(item))
    event(action, seconds=elapsed, **item)


if __name__ == "__main__":
    main()
