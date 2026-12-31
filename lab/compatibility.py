"""Load one packed candidate and the same profile through each isolated SDK."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent.parent


def check(host: Path, archive: Path):
    core = host / "node_modules/openclaw"
    build = json.loads((core / "dist/build-info.json").read_bytes())
    package = json.loads((core / "package.json").read_bytes())
    if build["version"] != package["version"]:
        raise ValueError("Host package version differs from its build record")
    with TemporaryDirectory(dir=host) as tmp:
        location = Path(tmp)
        plugin = location / "package"
        with tarfile.open(archive) as stream:
            stream.extractall(location, filter="data")
        path = location / "openclaw.json"
        base = json.loads((ROOT / "oc-state/openclaw.json").read_bytes())
        path.write_text(json.dumps({
            "plugins": {"load": {"paths": [str(plugin)]},
                        "entries": {"skypilot": base["plugins"]["entries"]["skypilot"]}},
            "cloudWorkers": base["cloudWorkers"],
        }))
        env = dict(PATH="/usr/local/bin:/usr/bin:/bin", HOME=tmp,
                   OPENCLAW_STATE_DIR=tmp, OPENCLAW_CONFIG_PATH=str(path))

        def cli(*args):
            result = subprocess.run(["node", str(core / "openclaw.mjs"), *args, "--json"],
                                    cwd=host, env=env, capture_output=True, timeout=180)
            if result.returncode:
                raise RuntimeError(f"{package['version']} {args[0]} {args[1]} failed with {result.returncode}")
            return json.loads(result.stdout)

        validated = cli("config", "validate")
        inspector = cli("plugins", "inspect", "skypilot", "--runtime")
        capable = {"kind": "worker-provider", "ids": ["skypilot"]} in inspector["capabilities"]
        if not validated["valid"] or inspector["plugin"]["status"] != "loaded" or not capable:
            raise RuntimeError("Capability check failed")
        probe = subprocess.run(["node", "--input-type=module", "-e", """
            import plugin from './package/dist/index.js';
            import { WorkerProviderError } from 'openclaw/plugin-sdk/plugin-entry';
            import { readFileSync } from 'node:fs';
            const pluginConfig = JSON.parse(readFileSync('openclaw.json')).plugins.entries.skypilot.config;
            let provider;
            plugin.register({pluginConfig, registerWorkerProvider: p => { provider = p; }});
            if (provider.id !== 'skypilot' || typeof WorkerProviderError.cleanupComplete !== 'function')
              throw Error('SDK mismatch');
            const lease = await provider.resolveAllocation({cpus: 1, memoryGb: 3}, 'compat');
            console.log(JSON.stringify({ ...lease, modes: provider.supportedExecutionModes }));
        """], cwd=location, env=env, text=True, check=True, capture_output=True, timeout=90)
        return {"version": package["version"], "commit": build["commit"],
                "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
                "valid": True, "status": "loaded", "workerProvider": "skypilot",
                "diagnostics": [r["level"] for r in inspector.get("diagnostics", [])],
                "probe": json.loads(probe.stdout)}


if __name__ == "__main__":
    os.umask(0o077)
    for location in sys.argv[2:]:
        print(json.dumps(check(Path(location).resolve(), Path(sys.argv[1]).resolve())), flush=True)
