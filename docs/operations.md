# Operating the worker provider

## Release scope

Worker execution was tested on **OpenClaw 2026.12.22** on Linux x64. Version 0.2.0 targets OpenClaw 2026.12.22 through 2026.12.26 for installation and provider registration. For a worker deployment, check the target's packaged `dist/build-info.json` against the host archive and its receipt. Both the version and source commit must match. Recheck when the Gateway or worker image changes.

Verify that the Gateway can build its native worker bundle before dispatch. A stripped container may report the expected version and still omit build inputs. If the Gateway reports missing package files, use a complete matching build. Do not copy files from a different release. Review the first dispatch in a disposable environment.

The included isolated lab exercises local invocation. The adapter and the single self-hosted SkyPilot API share a dedicated account and home. The Gateway can run on that host or invoke the same adapter over a restricted SSH channel. Qualify the actual transport, permissions, resource limits and return route for each installation. The API itself stays on loopback in both cases.

## Infrastructure contract

* Use a dedicated Linux account and a private home on a durable local filesystem with reliable `flock`, atomic rename and directory fsync. Back up the SkyPilot state, lease journal and Gateway state consistently. Use a single writer installation. Do not share cluster names or this SkyPilot home with unrelated clients.
* Use the same pinned SDK on client and server. Run `sky api start --foreground --host 127.0.0.1` under a service manager. The adapter requires a healthy matching API on port 46580. Protect this port from other tenants, including through host networking. The lab uses a private shared-memory mount for this service because user logout previously removed process pool semaphores.
* Configure `$skyHome/.sky/config.yaml` from [the local-only example](../lab/config.yaml). Configure `$skyHome/.kube/config` with only separately approved local contexts. The context names are operator trust decisions. Kubernetes API endpoints, CA trust, quota objects, image provenance and network enforcement must be checked by the operator. A Kubernetes context name alone cannot distinguish paid from local infrastructure.
* Keep cloud identities and shared production credentials out of the service account, home, host metadata route and images. Use one namespace per cluster dedicated to these jobs. Supply only the scoped permissions in [the lab manifest](../lab/namespace.yaml). The server needs node and runtime class inventory and namespace access to pods, logs, exec, port forwarding, events, services, service accounts and quotas. No cluster-admin or namespace-wide secret access is required. Token rotation is an operator responsibility. The lab issues 12-hour bound tokens.
* In the disposable lab, `lab/authorize.py` substitutes the Gateway IPv4 address for `GATEWAY_IP` in `lab/namespace.yaml` and applies the manifest. Outside the lab, the operator must adapt the placeholder, namespace, non-preempting priority, network policy, service accounts and resource quotas. Installing the plugin creates none of these resources. Verify the cluster’s isolation mechanisms and leave CPU, memory, storage and network headroom for other workloads. A quota caps usage without reserving capacity. Shared I/O and kernel pressure remain possible.
* The server needs access to each Kubernetes API and its port-forward transport. In the tested topology the worker could reach the Gateway's private TLS address over TCP 18789. The image and runtime dependencies were staged in advance, with no worker access to package mirrors or public inference. SkyPilot uses its own SSH/Ray infrastructure inside a pod. The OpenClaw node runs under UID 1000 with no privilege escalation. No host storage, container engine socket, model credentials or kubeconfig are required inside the pod. A new network policy, CNI or registry strategy needs an isolation check. Enforcement is a prerequisite because post-creation checks alone cannot prevent a malicious admitted workload.
* The expected pod has a single `ray-node` container, non-preemption, service token disabled, no host namespaces, no privilege escalation, no added capabilities, no injected init/sidecar containers, only emptyDir volumes, and an `OC_RUNTIME_UID` field reference. Supply an operator-approved immutable image. The lab uses a locally built tag and verifies both nodes' image IDs. The adapter checks the configured image string and records the actual image and container IDs. It cannot authenticate an untrusted mutable tag.

## Configuration and session flow

### Prepare the local adapter

On the SkyPilot host, install the pinned Python dependencies in a dedicated environment. Run the following from the root of the verified source checkout or extracted release package under the service account. The packaging script’s temporary test environment is separate. Install `kubectl` on the adapter’s search path, which consists of the Python interpreter directory, `/usr/local/bin`, `/usr/bin` and `/bin`.

```sh
umask 077
base="$HOME/skypilot-worker"
mkdir -p "$base/home/.sky" "$base/home/.kube"
python3.12 -m venv "$base/venv"
"$base/venv/bin/python" -m pip install -r bridge/requirements.txt
```

Put the reviewed SkyPilot configuration in `$base/home/.sky/config.yaml` and the scoped kubeconfig in `$base/home/.kube/config`. Use the absolute paths for `$base/venv/bin/python` and `$base/home` as `python` and `skyHome`. Run the API under the same account with `HOME` set to that directory, `KUBECONFIG` pointing to that kubeconfig and the virtual environment’s `bin` first in `PATH`. Confirm `sky api status` and `sky check kubernetes` see the intended service and contexts. In SSH mode this Python environment belongs on the controller.

Follow the [installation instructions](../README.md#install-the-release) and merge the [example fragment](../examples/openclaw.json) into an isolated Gateway configuration with a private TLS endpoint. Supply an absolute Python interpreter, service home and approved worker image. The adapter starts Python in isolated mode with a small environment. Do not put credentials in the manifest or profiles. Retain the operator's existing plugin allowlist policy. The example leaves the plugin disabled until you run `openclaw plugins enable skypilot`. Check `openclaw config validate --json`, then `openclaw plugins inspect skypilot --runtime --json` against the intended archive. A local path may trigger a provenance warning. Verify the package hash and source before trusting it.

### Separate controller

On a Linux Gateway with OpenSSH, replace both `python` and `skyHome` with `sshConfig`, an absolute path to an operator-controlled SSH configuration. Keep the same package on both sides. The controller runs the local SkyPilot API, kubeconfig and durable journal. The Gateway holds only the dedicated client identity and pinned host key. Protect the configuration like executable code. An example host stanza is

```
Host skypilot
    HostName 192.0.2.10
    Port 2222
    User sky
    IdentityFile /srv/sky/client
    UserKnownHostsFile /srv/sky/known_hosts
    RemoteForward 127.0.0.1:28789 127.0.0.1:18789
```

Use a forced command with no shell, local forwarding, agent, PTY, user startup files or other listeners. Allow only `bridge` to serve one stdio request through the configured adapter (`controller/restricted.py` in capacity mode) and `relay` to read until EOF. Pin the image, allowed contexts and quotas at the server. See [capacity mode](capacity.md) for multiplexing and queue setup. In SSH mode the Gateway service keeps the return forward open, retries disconnects and shuts it down on stop. The operator supplies a private TLS proxy in front of that loopback listener, accessible only to the workers. Preserve the remote client address and reject spoofed proxy headers. Use a worker-reachable pairing URL with a trusted certificate or the exact supported fingerprint. Test pairing, deployment recovery and shutdown before adoption. A broken return path prevents enrollment and can disconnect an active worker. No SSH key, operator token or Kubernetes client belongs on a worker.

| Setting | Meaning |
| --- | --- |
| `maxActive` | A positive integer limits open leases, including cleanup. Use `"capacity"` for resource-based admission with the [matching SSH controller](capacity.md). |
| `cpus`, `memoryGb` | Positive numeric CPU cores and decimal GB, each with up to three fractional digits. Required requests and limits must both match. |
| `contexts` | Optional ordered subset of the allowlist in local mode. In capacity mode omit it. The controller owns the order. |
| `scratchGb` | Optional whole decimal GB of ephemeral storage per worker. The request and limit must match. |
| `queueDirectory` | Optional absolute private queue directory under Gateway state for the `skypilot` profile in capacity mode. |
| `launchTimeoutSeconds` | Time for quota checks, launch and receipt. Default 600 seconds. |
| `destroyTimeoutSeconds` | Time for reconciliation, teardown and absence checks. Default 180 seconds. |
| `install` | Use the Gateway's exact `bundle`. The Gateway supplies the bootstrap deadline. |
| `suspendAfter` | OpenClaw's idle policy. The one-minute example accelerates lab checks. Sweep and reconciliation add time. |
| `readyWorkers`, `preparedPool.maxTotal` | Both zero. Do not configure provider retention or a SkyPilot idle timeout. |

You can override profile sizes with `machineClass` at dispatch. Use `cpu-2.5-ram-6-scratch-14` or omit any pairs, keeping that order. See [sizes and placement](capacity.md#job-sizes).

Use a managed Git worktree. Set the canonical project key in `cloudWorkers.projectProfiles`. Dispatch the chat with `sessions.dispatch` and the session key. No machine or profile is needed when a matching project default exists. A project default resolves a dispatch. It does not initiate dispatch for every local message. Wait for an active placement before sending work.

For an idle managed worktree, substitute the actual session key in each command. Here `local` is the example SkyPilot profile. Omit `profileId` if you want to exercise a matching project default.

```sh
openclaw gateway call sessions.dispatch --admin --timeout 1200000 --json \
  --params '{"key":"<session-key>","profileId":"local"}'
openclaw gateway call sessions.describe --admin --json \
  --params '{"key":"<session-key>"}'
```

Check that `session.placement.state` is `active` and `session.placement.providerId` is `skypilot`. If dispatch times out, check the same session before retrying.

The provider resolves a stable lease from OpenClaw's operation ID. It checks namespace quota and reachability and passes eligible choices to SkyPilot as ordered Kubernetes resources. It records the exact server environment, launch ID, context, namespace quota identities, pod UID, container, image, intent and per-operation tag. OpenClaw records the receipt before issuing a one-use enrollment grant. The worker checks its own pod UID, TLS peer, bootstrap size, digest, package version, manifest hash, platform and build. The Gateway must accept the authenticated device. OpenClaw controls worker bundle installation and workspace synchronization.

For native Codex the official Gateway plugin and matching node runtime must provide `codex.exec-server.stdio.v1`. Enable that capability only for the intended trusted deployment. The lab explicitly allows the command on a dedicated Gateway and uses the normal placement approval flow. Review the exact session and workspace. A single approval permits arbitrary processes and file access as the node account for the approved execution. Do not put the app-server login, model keys or provider configuration in the worker image. The separate fixture model and observer are test infrastructure.

Let OpenClaw save and release idle work. A new message after automatic suspension can wake the chat on a fresh worker. For an explicit move, pass the live generation, environment and owner epoch and an approved destination profile to `sessions.move`. For deliberate release, use `sessions.reclaim`. Check placement, managed worktree and infrastructure after any interruption. A manual reclaim can return control to the Gateway. Re-dispatch before asking for remote work. Never promise that unacknowledged changes were saved.

## Failure handling

| Signal | Operator action |
| --- | --- |
| `capacity`, `offline` | Confirm approved context health, quota, pending cleanup and current headroom. Wait for capacity. Keep other clusters and paid backends out of the request. |
| `busy`, `uncertain`, `timeout`, `cancelled`, `transport` | Keep the same operation and lease ID. Inspect the request history, journal and namespace before retrying. A lost reply can follow a successful launch. |
| `policy`, `conflict` | Preserve the receipt. Check namespace identity, admitted pod UID, image ID and requested resources. Never adopt or terminate an unrelated deployment. |
| `bootstrap`, `enrollment` | Check the reported phase, TLS route, pinned build, deadline, permissions and device grant. Keep setup material out of logs. Reconcile the exact lease before redispatching. |
| `cleanup`, `unknown`, `stale` | Keep the Gateway's allocation record and `$skyHome/.oc-leases/<lease>.json`. Restore access and retry inspection and teardown through the original owner. A pending cleanup consumes admission capacity. |
| `closed` | Check both the Gateway and saved worktree. Use a fresh operation only after the original worker is gone. |

Never edit or remove journal entries to free capacity. Retain a private snapshot of server state, API request history and matching journals during incident handling. A missing request, a changed runtime or an inaccessible namespace can require manual investigation. A successful CLI exit alone does not prove absence. Compare the launch and down IDs with server state. The adapter checks the exact pod UID and runtime IDs when available. It finds services by the lease name prefix or lease and runtime labels. After teardown, check every context admitted for that launch before closing an incident. A receipt or local journal alone cannot prove a remote operation failed.

## Packaging and rollback

The manual GitHub Actions workflow runs `scripts/package.sh` on GitHub-hosted Ubuntu 24.04. It produces a candidate tarball and checksum. Treat workflow artifacts as public. The same command can be rehearsed locally with an empty output folder outside a disposable checkout. The workflow performs no deployment or publication. Keep credentials, operator state and deployment overlays outside the checkout.

Before installation, record the exact Gateway build, configuration revision, current extension files, worker image digest, API version and journal location. Verify a recovery point using the site's backup procedure. During rollback, stop new dispatches, let OpenClaw reconcile the worktrees, and verify both SkyPilot and Kubernetes are empty. Restore the previous plugin and the changed configuration keys with a revision check. Confirm existing Gateway health and ordinary chat operation. Retain the API, journal, image and credentials needed to resolve any outstanding lease until the final absence check. Do not roll back unrelated user changes or remove saved worktrees.
