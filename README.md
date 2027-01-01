# SkyPilot for OpenClaw

Run an OpenClaw coding session on a disposable Kubernetes worker. OpenClaw keeps the chat, model credentials and workspace checkpoints. A self-hosted [SkyPilot](https://github.com/skypilot-org/skypilot) API chooses a cluster from the contexts you allow. This community plugin connects them through OpenClaw’s native worker provider API.

[ClawHub](https://clawhub.ai/ashleyhollis/plugins/skypilot) · [npm](https://www.npmjs.com/package/openclaw-skypilot) · [GitHub release](https://github.com/AshleyHollis/openclaw-skypilot/releases/tag/v0.2.0) · [Operator guide](docs/operations.md) · [Disposable lab](https://github.com/AshleyHollis/openclaw-skypilot/tree/v0.2.0/lab) · [Design](docs/decision.md) · [MIT license](LICENSE)

## How a session runs

1. Dispatch a managed Git worktree to a worker profile. A project default can choose the profile for you.
2. SkyPilot launches a pod. The plugin checks its identity and resource limits, then enrolls an OpenClaw node. The Gateway supplies the matching runtime.
3. OpenClaw transfers the workspace. File edits, commands and tests run on the worker. For native Codex, review the placement approval before starting execution.
4. After an idle period, OpenClaw saves the workspace and releases the worker. The plugin checks that the pod and its services are gone.

If a worker disconnects, edits after the last accepted checkpoint can be lost. The plugin retains the lease for reconciliation when a launch or teardown is uncertain. It never substitutes local execution for a failed allocation.

## Before installing

**Version 0.2.0 can run multiple sessions in parallel.** Each session has its own worker, managed worktree and checkpoint. Use [capacity mode](docs/capacity.md) to choose CPU, RAM and temporary storage per job, preview available sites and queue work until resources become available. The existing fixed-count setup continues to work.

Use a trusted, single-operator environment. Worker execution was tested on OpenClaw **2026.12.22** on Linux x64 with SkyPilot **0.15.0** in both `worker-turn` and `remote-exec` modes.

You need a Gateway that can build the native worker bundle, a self-hosted SkyPilot API, scoped Kubernetes access, a preloaded worker image and a private TLS route back to the Gateway. A minimal Gateway container can omit required build files. Check the [infrastructure requirements](docs/operations.md#infrastructure-contract) first. The [lab](https://github.com/AshleyHollis/openclaw-skypilot/blob/v0.2.0/lab/README.md) walks through a disposable two-cluster setup with synthetic data.

The example uses one CPU, 3 GB of memory and zero prepared workers. It restricts placement to the configured Kubernetes contexts. Use only contexts you have approved. The plugin does not provision your control plane or activate a paid cloud account.

## Install the release

Choose **one** source on the Gateway host. Review the source and requested worker-provider capability in an interactive terminal. The commands below leave a fresh installation disabled until you configure it.

### ClawHub

Install directly from [ClawHub](https://clawhub.ai/ashleyhollis/plugins/skypilot). Keep the publisher prefix so OpenClaw can verify the package identity.

```sh
openclaw plugins install clawhub:@ashleyhollis/openclaw-skypilot@0.2.0 --no-enable
```

The command above pins v0.2.0. To install the latest release from the catalog, use `openclaw plugins install @ashleyhollis/openclaw-skypilot`. On a fresh install, OpenClaw leaves the plugin disabled until you configure it.

The v0.2.0 packages target OpenClaw **2026.12.22 through 2026.12.26** for installation and provider registration. The ClawHub package uses the same JavaScript and Python as npm and GitHub.

### npm

Use the `npm:` prefix to select the [npm package](https://www.npmjs.com/package/openclaw-skypilot/v/0.2.0). OpenClaw does not fall back to npm when a ClawHub lookup fails.

```sh
openclaw plugins install npm:openclaw-skypilot@0.2.0 --no-enable
```

### GitHub

Download the plugin and checksum into an empty directory. Use the packaged `.tgz` asset. GitHub’s source archives require a build.

```sh
gh release download v0.2.0 --repo AshleyHollis/openclaw-skypilot \
  --pattern 'openclaw-skypilot-0.2.0.tgz' --pattern SHA256SUMS
sha256sum -c SHA256SUMS
```

After verifying the checksum, install the local archive.

```sh
openclaw plugins install ./openclaw-skypilot-0.2.0.tgz --no-enable
```

### Existing installations

All three sources register `skypilot`. Keep one installation. Before upgrading from npm or GitHub v0.1.1 or ClawHub v0.1.2, stop submitting work, drain active leases, confirm workspace reconciliation and follow the [rollback prerequisites](docs/operations.md#packaging-and-rollback). Preserve any outstanding journal until cleanup is verified. Review the source and choose the command for your existing channel.

```sh
# ClawHub
openclaw plugins install clawhub:@ashleyhollis/openclaw-skypilot@0.2.0 --force --no-enable
# npm
openclaw plugins install npm:openclaw-skypilot@0.2.0 --force --no-enable
# GitHub, after verifying SHA256SUMS
openclaw plugins install ./openclaw-skypilot-0.2.0.tgz --force --no-enable
```

On replacement, `--no-enable` preserves the previous enablement state. Verify the provider and existing numeric `maxActive` profile first. Update the matching adapter on any separate controller. [Capacity mode](docs/capacity.md) requires additional setup and explicit configuration. Installing the plugin alone leaves that mode off.

### Configure the worker provider

[Prepare the Python adapter](docs/operations.md#prepare-the-local-adapter) on the SkyPilot host. Merge the [configuration example](examples/openclaw.json) into an isolated Gateway first. Set the Python interpreter, SkyPilot home, image and project mapping for your installation. For a separate controller, follow the [SSH instructions](docs/operations.md#separate-controller). Keep private keys and cluster credentials outside the configuration example.

```sh
openclaw plugins enable skypilot
openclaw config validate --json
openclaw plugins inspect skypilot --runtime --json
```

For a direct ClawHub install, check that `plugin.trust.reason` is `community-clawhub`, `install.clawhubPackage` is `@ashleyhollis/openclaw-skypilot` and the provider appears under `capabilities`. If a source warning appears, verify the installation before dispatching work.

Apply changes using your normal Gateway restart procedure. In the dashboard, choose **New session → What → Local projects** and select a small repository. Under **Where → Cloud**, choose **local**, the name of the example SkyPilot profile. You can also [dispatch an existing session](docs/operations.md#configuration-and-session-flow) from the CLI.

Confirm the starting branch and ask the worker to report `hostname` and `git status --short --branch`. Confirm the pod and branch before requesting an edit. Check the saved diff and worker cleanup after suspension.

### Run jobs of different sizes

Use one managed session per job. For a direct dispatch, add `"machineClass": "cpu-2.5-ram-6-scratch-14"` to the [dispatch request](docs/operations.md#configuration-and-session-flow). Omitted sizes retain the selected profile defaults. Storage is temporary, in decimal GB.

For the [capacity-enabled profile](examples/capacity.json), run the supplied helper as the Gateway user from the installed plugin directory. Use prepared session keys in place of the variables.

```sh
python3 -IB tools/capacity.py --json cpu-2.5-ram-6-scratch-14 cpu-1-ram-4-scratch-40
python3 -IB tools/capacity.py --json --enqueue "$A" cpu-2.5-ram-6-scratch-14 --enqueue "$B" cpu-1-ram-4-scratch-40
python3 -IB tools/capacity.py --json --status "$A"
```

The queue dispatches sessions. Send each task after confirming active placement. Keep durable outputs in the managed worktree, verify its checkpoint and confirm the returned files after reclaim.

## Build and test

Build from the [ClawHub v0.2.0 tag](https://github.com/AshleyHollis/openclaw-skypilot/tree/clawhub-v0.2.0) for the scoped package or the [GitHub v0.2.0 tag](https://github.com/AshleyHollis/openclaw-skypilot/tree/v0.2.0) for the npm archive. The name inside a ClawHub archive must match the publisher-qualified install name for OpenClaw to verify its origin.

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

See [failure handling and rollback](docs/operations.md#failure-handling) before testing interruptions. Measure capacity and checkpoint limits with representative work before sizing a production queue. [Managed background jobs](docs/background-jobs.md) are a design proposal.
