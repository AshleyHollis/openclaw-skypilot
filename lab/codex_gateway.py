"""Configure the separately installed, official harness in a fresh lab home."""
import json
import os
from pathlib import Path
import secrets

ROOT = Path(__file__).resolve().parent.parent


def main():
    os.umask(0o077)
    path = ROOT / "codex-state/openclaw.json"
    config = json.loads(path.read_bytes())
    if not config["plugins"]["entries"]["codex"]["enabled"] or (
        "gateway" in config and config["agents"]["defaults"]["workspace"] != str(ROOT / "calculator")
    ):
        raise RuntimeError("Start with the isolated Codex installation only")
    base = json.loads((ROOT / "oc-state/openclaw.json").read_bytes())
    if base["agents"]["defaults"]["workspace"] != str(ROOT / "calculator"):
        raise RuntimeError("Not the disposable fixture")
    for key in ("agents", "gateway", "cloudWorkers"):
        config[key] = base[key]
    config["gateway"]["auth"] = {"mode": "token", "token": secrets.token_hex(32)}
    config["plugins"]["load"] = base["plugins"]["load"]
    config["plugins"]["entries"]["skypilot"] = base["plugins"]["entries"]["skypilot"]
    config["plugins"]["entries"]["codex"]["config"] = {"sessionCatalog": {"enabled": False}, "appServer": {
        "args": ["app-server", "--listen", "stdio://", "-c",
                 'openai_base_url="http://127.0.0.1:18444/v1"', "-c", "analytics.enabled=false",
                 "-c", "feedback.enabled=false"]}}
    config["agents"]["defaults"]["model"] = {"primary": "openai/gpt-5.4"}
    config["agents"]["defaults"]["models"] = {"openai/gpt-5.4": {"agentRuntime": {"id": "codex"}}}
    # OpenClaw's native harness fixture uses the standard route descriptor and
    # directs the actual app-server transport to loopback. services.sh also
    # restricts the transient Gateway to loopback and disposable lab networks.
    config["models"] = {"mode": "replace", "providers": {"openai": {
        "api": "openai-responses", "baseUrl": "https://api.openai.com/v1",
        "apiKey": "local-synthetic-placeholder",
        "models": [{"id": "gpt-5.4", "name": "Local fixture"}]}}}
    path.write_text(json.dumps(config, indent=2))


if __name__ == "__main__":
    main()
