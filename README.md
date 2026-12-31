# SkyPilot for OpenClaw

Run an OpenClaw coding session on a disposable Kubernetes worker. OpenClaw keeps the chat, model credentials and workspace checkpoints. A self-hosted [SkyPilot](https://github.com/skypilot-org/skypilot) API chooses a cluster from the contexts you allow. This community plugin connects them through OpenClaw’s native worker provider API.

[Download v0.1.1](https://github.com/AshleyHollis/openclaw-skypilot/releases/tag/v0.1.1) · [Operator guide](docs/operations.md) · [Disposable lab](https://github.com/AshleyHollis/openclaw-skypilot/tree/v0.1.1/lab) · [Design](docs/decision.md) · [MIT license](LICENSE)

## How a session runs

1. Dispatch a managed Git worktree to a worker profile. A project default can choose the profile for you.
2. SkyPilot launches a pod. The plugin checks its identity and resource limits, then enrolls an OpenClaw node. The Gateway supplies the matching runtime.
3. OpenClaw transfers the workspace. File edits, commands and tests run on the worker. For native Codex, review the placement approval before starting execution.
4. After an idle period, OpenClaw saves the workspace and releases the worker. The plugin checks that the pod and its services are gone.

If a worker disconnects, edits after the last accepted checkpoint can be lost. The plugin retains the lease for reconciliation when a launch or teardown is uncertain. It never substitutes local execution for a failed allocation.

## Before installing

**v0.1.1 is an early release for one interactive worker at a time.** Use a trusted, single-operator environment. This release targets OpenClaw **2026.12.22** on Linux x64 and SkyPilot **0.15.0**. Both `worker-turn` and `remote-exec` are supported.

You need a Gateway that can build the native worker bundle, a self-hosted SkyPilot API, scoped Kubernetes access, a preloaded worker image and a private TLS route back to the Gateway. A minimal Gateway container can omit required build files. Check the [infrastructure requirements](docs/operations.md#infrastructure-contract) first. The [lab](https://github.com/AshleyHollis/openclaw-skypilot/blob/v0.1.1/lab/README.md) walks through a disposable two-cluster setup with synthetic data.

The example uses one CPU, 3 GB of memory and zero prepared workers. It restricts placement to the configured Kubernetes contexts. Use only contexts you have approved. The plugin does not provision your control plane or activate a paid cloud account.

## Install the release

For a fresh installation, choose **one** source on the Gateway host. All three distribute the same v0.1.1 archive. Use an interactive terminal, review the source and capabilities when prompted, and leave the plugin disabled until you configure it.

**Already using v0.1.0?** Follow the [upgrade steps](https://github.com/AshleyHollis/openclaw-skypilot/releases/tag/v0.1.1) before replacing an existing installation. On an existing install, `--no-enable` preserves the previous enablement state.

### npm

The `npm:` prefix selects the [npm package](https://www.npmjs.com/package/openclaw-skypilot/v/0.1.1). Without it, OpenClaw looks on ClawHub first.

```sh
openclaw plugins install npm:openclaw-skypilot@0.1.1 --no-enable
```

### ClawHub

OpenClaw 2026.12.22 can report `provenance-invalid` for a direct [ClawHub install](https://clawhub.ai/ashleyhollis/plugins/skypilot). The lookup needs the publisher prefix, while the archive records the unscoped package name. Use the ClawHub CLI to download the archive into an empty directory and verify its checksum before installing it locally.

```sh
clawhub package download @ashleyhollis/openclaw-skypilot --version 0.1.1 \
  --output ./openclaw-skypilot-0.1.1.tgz &&
echo '1ea9e0c31d0bcffcf8140ed27150768a3191112d0591b06371e677218475744c  ./openclaw-skypilot-0.1.1.tgz' | sha256sum -c - &&
  openclaw plugins install ./openclaw-skypilot-0.1.1.tgz --no-enable
```

OpenClaw records this as a local archive, so expect a source confirmation prompt even though ClawHub verified the download.

### GitHub

Download the plugin and checksum into an empty directory. Use the packaged `.tgz` asset. GitHub’s source archives require a build.

```sh
gh release download v0.1.1 --repo AshleyHollis/openclaw-skypilot \
  --pattern 'openclaw-skypilot-0.1.1.tgz' --pattern SHA256SUMS
sha256sum -c SHA256SUMS
```

After verifying the checksum, install the local archive.

```sh
openclaw plugins install ./openclaw-skypilot-0.1.1.tgz --no-enable
```

### Configure the worker provider

The package is named `openclaw-skypilot`. Its plugin and provider ID is `skypilot`. OpenClaw may point out this difference during installation. The original GitHub v0.1.0 archive used the package name `openclaw-skypilot-worker` and the same plugin ID. Use one installation at a time to avoid duplicate registrations.

[Prepare the Python adapter](docs/operations.md#prepare-the-local-adapter) on the SkyPilot host. Merge the [configuration example](examples/openclaw.json) into an isolated Gateway first. Set the Python interpreter, SkyPilot home, image and project mapping for your installation. For a separate controller, follow the [SSH instructions](docs/operations.md#separate-controller). Keep private keys and cluster credentials outside the configuration example.

```sh
openclaw plugins enable skypilot
openclaw config validate --json
openclaw plugins inspect skypilot --runtime --json
```

Apply changes using your normal Gateway restart procedure. In the dashboard, choose **New session → What → Local projects** and select a small repository. Under **Where → Cloud**, choose **local**, the name of the example SkyPilot profile. You can also [dispatch an existing session](docs/operations.md#configuration-and-session-flow) from the CLI.

Confirm the starting branch and ask the worker to report `hostname` and `git status --short --branch`. Confirm the pod and branch before requesting an edit. Check the saved diff and worker cleanup after suspension.

## Build and test

From a clean source checkout on Linux x64 with Node.js 24.24.0, npm and Python 3.12 with `venv`, run the same packaging script as the manual GitHub Actions workflow.

```sh
out="$(mktemp -d)"
bash scripts/package.sh "$out"
ls -l "$out"
```

The script installs dependencies, builds the TypeScript plugin, runs the Node and Python tests and produces a tarball with a SHA-256 checksum. It does not launch workers. Build the worker image with `bridge/` as the Docker build context so the Dockerfile can copy `bootstrap.py`.

```sh
docker build -f lab/worker.Dockerfile -t oc-sky-lab:0.5 bridge
```

See [failure handling and rollback](docs/operations.md#failure-handling) before testing interruptions. Concurrent workers and heavy builds need separate capacity testing. [Managed background jobs](docs/background-jobs.md) are a design proposal.
