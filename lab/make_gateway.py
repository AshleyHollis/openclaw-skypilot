"""Create a synthetic lab Gateway in the disposable VM, never in a user's profile."""
import json
import os
from pathlib import Path
import secrets
import subprocess

ROOT = Path(__file__).resolve().parent.parent
STATE = ROOT / "oc-state"
PROJECT = ROOT / "calculator"


def profile(contexts=None):
    settings = {"cpus": 1, "memoryGb": 3}
    if contexts:
        settings["contexts"] = contexts
    return {"provider": "skypilot", "settings": settings, "install": "bundle",
            "readyWorkers": 0, "suspendAfter": "1m"}


def main():
    os.umask(0o077)
    STATE.mkdir(exist_ok=True)
    (ROOT / "oc-home").mkdir(exist_ok=True)
    PROJECT.mkdir()
    git = ["git", "-C", str(PROJECT)]
    subprocess.run(git + ["init", "-b", "main"], check=True)
    (PROJECT / "sum.cjs").write_text("module.exports = (a, b) => a - b;\n")
    (PROJECT / "sum.test.cjs").write_text(
        "require('node:assert/strict').equal(require('./sum.cjs')(19, 23), 42);\n")
    subprocess.run(git + ["add", "."], check=True)
    subprocess.run(git + ["-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                          "commit", "-m", "Synthetic arithmetic fixture"], check=True)
    subprocess.run(git + ["remote", "add", "origin",
                          "https://git.example.invalid/acme/calculator.git"], check=True)
    with (STATE / "openclaw.json").open("x") as f:
        json.dump(lab_config(), f, indent=2)
    paired = ROOT / "paired-state"
    paired.mkdir(exist_ok=True)
    (ROOT / "paired-home").mkdir(exist_ok=True)
    settings = lab_config()
    # A separate empty home lets us repeat a release check with the same project.
    with (paired / "openclaw.json").open("x") as f:
        json.dump(settings, f, indent=2)


def lab_config():
    return {
        "gateway": {
            "mode": "local", "bind": "lan", "port": 18789,
            "auth": {"mode": "token", "token": secrets.token_hex(32)},
            "tls": {"enabled": True, "autoGenerate": True},
            "controlUi": {"enabled": False},
            "nodes": {"commands": {"allow": ["codex.exec-server.stdio.v1"]}},
        },
        "plugins": {
            "load": {"paths": [str(ROOT / "gateway/sky-plugin")]},
            "entries": {"skypilot": {"enabled": True, "config": {
                "python": str(ROOT / "skyenv/bin/python"),
                "skyHome": str(ROOT / "skyhome"), "workerImage": "oc-sky-lab:0.5",
                "maxActive": 1,
            }}},
        },
        "cloudWorkers": {
            "preparedPool": {"maxTotal": 0},
            "projectProfiles": {"git.example.invalid/acme/calculator": "local"},
            "profiles": {
                "local": profile(), "swift": profile(["k3d-oc-swift"]),
                "spare": profile(["k3d-oc-spare"]),
            },
        },
        "agents": {"defaults": {"workspace": str(PROJECT), "skipBootstrap": True,
                                "model": {"primary": "fixture/fixture-model"}}},
        "models": {"providers": {"fixture": {
            "api": "openai-completions", "baseUrl": "http://127.0.0.1:18444/v1",
            "auth": "none", "models": [{"id": "fixture-model", "name": "Fixture"}],
        }}},
    }


if __name__ == "__main__":
    main()
