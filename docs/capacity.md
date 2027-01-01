# Running parallel sessions

Use one managed Git worktree and one session per job. Each job must fit on one Kubernetes site. Different sessions can share the compute on a site while their writable files stay isolated. A worker uses ephemeral storage. Save outputs to its managed worktree and verify the returned checkpoint before relying on them.

## Job sizes

The profile supplies `cpus`, `memoryGb` and optional `scratchGb`. A dispatch can replace individual values through the native `machineClass` field. The same sizing syntax works with a numeric admission limit.

| Request | Effective change |
| --- | --- |
| `profile` | Use the profile as configured. |
| `cpu-0.875-ram-4.5-scratch-6` | Request 875 millicores, 4.5 GB RAM and 6 GB temporary storage. |
| `ram-8` | Change RAM only. |
| `cpu-2-scratch-40` | Keep the profile's RAM. |

Keep that order. CPU and decimal GB of RAM accept positive values with up to three decimal places. Scratch accepts whole positive decimal GB. Specify the worker image in the operator configuration. Job sizes cannot select a different image, context, credential or command.

For a direct dispatch to an existing profile, use the [ordinary CLI](operations.md#configuration-and-session-flow) and include the size in the parameters.

```sh
openclaw gateway call sessions.dispatch --admin --timeout 1200000 --json \
  --params '{"key":"<session-key>","profileId":"skypilot","machineClass":"cpu-2-ram-6-scratch-14"}'
```

Site quotas must cover the requested resources. If the caller times out, inspect that session before submitting anything else.

## Capacity mode

This optional mode needs a Linux Gateway with the [SSH transport](operations.md#separate-controller), a separate controller running SkyPilot 0.15.0 and fresh site reports. Keep the existing numeric `maxActive` if you use the local adapter. Use one writer per controller journal and a trusted operator environment. Synchronize clocks between the Gateway, controller and site reporters.

### 1. Prepare the worker sites

Each approved context needs a dedicated namespace and a single unscoped ResourceQuota. Set both requests and limits for CPU, memory and ephemeral storage. An existing `pods` quota also applies. Choose values that leave enough resources for other workloads. Enforce non-preemption, worker isolation and the [infrastructure contract](operations.md#infrastructure-contract) before enabling dispatch. Check the default disk request and limit the cluster applies when a job omits scratch.

The [reporter](../tools/capacity_reporter.py) is for single-node contexts. Run it separately on each host with its local Kubernetes access. It needs permission to describe the node, read pod reservations, inspect the worker quota and patch its annotation. Keep these permissions separate from the plugin and workers. The filesystem must be the one Kubernetes reports as ephemeral storage. The script checks the node name, node UID, quota UID and filesystem size before publishing.

For a first read, set the variables to the approved local identifiers and run this in the extracted package. Check the values against your node and quota.

```sh
python3 -IB tools/capacity_reporter.py read \
  --context "$CONTEXT" --node "$NODE" --node-uid "$NODE_UID" \
  --namespace "$NAMESPACE" --quota "$QUOTA" --quota-uid "$QUOTA_UID" \
  --filesystem "$NODE_FILESYSTEM"
```

Use `preview` for a Kubernetes server-side dry run, then `serve` under the host's service manager to publish numeric totals every 20 seconds. The quota annotation is `code.openclaw.local/capacity-v1`. It contains no workload names. The reporter checks for concurrent worker changes during sampling. A missed or invalid sample can make the site ineligible once the last report is more than 75 seconds old. Check `kubectl describe node` output, the filesystem and identities if this happens.

### 2. Prepare the controller

Copy the matching `bridge/` and `controller/` directories side by side from the verified package. Use the [pinned Python environment](operations.md#prepare-the-local-adapter). The API, restricted command and SDK process use the same dedicated, unprivileged Linux account with a private home. Keep executable files and settings under operator control. Use a dedicated cgroup v2 memory budget for the API and its helpers. Ensure SSH children see the same cgroup and private temporary directory as each other.

Adapt [openclaw-controller.json](../examples/openclaw-controller.json) as `$HOME/.sky/openclaw-controller.json` for that account.

- Set `workerImage` to the same approved image as the Gateway and `readyPort` to the controller's loopback HTTP return forward. The adapter checks `/readyz` before new allocations.
- Set `sites` to the exact context names and order under `kubernetes.allowed_contexts` in the SkyPilot configuration. Put the preferred site first. Supply the ResourceQuota UID and the default `diskRequest` and `diskLimit` in **bytes** for each context. Use zero only when there is no default.
- Set `local` on the site hosting the controller if it is one of the worker sites. The controller deducts live usage beyond its standing memory request on that site. Omit the flag when the controller is elsewhere.

Run the local API as follows, using the paths of the reviewed release and virtual environment.

```sh
"$VENV/bin/python" -IB "$RELEASE/controller/sdk_api.py" api start --foreground --host 127.0.0.1
```

The launcher defaults to eight short-request slots and two long-request slots on this invocation. To tune them, set `SKYPILOT_SERVER_SHORT_WORKERS` and `SKYPILOT_SERVER_LONG_WORKERS` in the service environment. Use at least eight short slots for this SDK. These slots serve API calls. Active jobs consume the resources of their sites.

In the restricted command, route the exact SSH request `bridge` to `"$VENV/bin/python" -IB "$RELEASE/controller/restricted.py"` with the same home, Kubernetes configuration and executable search path as the API. Keep `relay` as the return-forward connection. Reject other requests. Test the pinned TLS callback from an isolated worker.

The adapter starts a shared SDK process on demand and checks its Unix peer identity. Simultaneous status requests can share a fresh read. Bootstrap data stays with the restricted SSH child. With no clients or open leases, the SDK process exits after about a minute. Allow it to exit before replacing the controller files. Drain work first and restart the API and adapter together if changing their settings.

The initial accounting estimates are 1,536 MiB standing memory and 1,024 MiB per launch. The controller uses the higher of live usage and outstanding operation charges. A completed launch releases its temporary charge. An unlimited cgroup provides no memory ceiling for this calculation. Measure startup, concurrent load and cleanup on your deployment before choosing a limit.

### 3. Enable Gateway dispatch

Merge [the capacity example](../examples/capacity.json) into your Gateway configuration. Replace the paths and worker image. Use the `skypilot` profile with no `contexts` override. Set `maxActive` to `"capacity"` and use the same configuration for this journal. Keep prepared workers disabled.

The durable queue uses `queueDirectory`. Create an empty, private directory under the actual Gateway state directory, owned by the Gateway user with mode 0700. Use its absolute path with no symlinks. Only trusted submitters may write here. The queue service can dispatch a prepared session using the Gateway operator role. Leave this setting out if you need only native dispatch and admission checks.

Validate the configuration and [inspect registration](../README.md#configure-the-worker-provider) before restarting the Gateway. Use the helper on the Gateway under the same user, state directory, JSON configuration and trusted CLI search path. It reads `OPENCLAW_CONFIG_PATH` and `OPENCLAW_STATE_DIR` when set. Use a complete JSON file for this helper. It reads the profile and plugin settings directly.

## Preview, enqueue and reclaim

Set `A` and `B` to two distinct prepared session keys. Run the helper from the installed plugin directory. The first command reserves nothing.

```sh
python3 -IB tools/capacity.py --json cpu-2-ram-4-scratch-8 ram-6
python3 -IB tools/capacity.py --json --enqueue "$A" cpu-2-ram-4-scratch-8 --enqueue "$B" ram-6
python3 -IB tools/capacity.py --json --status "$A"
python3 -IB tools/capacity.py --json --status "$B"
```

Jobs with fewer options get first choice. Larger shares of available capacity break ties, then arrival order. Outstanding launches, active leases, worker pods, quota usage and pending cleanup count against headroom. The controller rechecks placement under a lock before submission. Each cluster's scheduler makes the final admission decision.

| Signal | Action |
| --- | --- |
| `queued` | Leave the worktree stable. The service rechecks capacity automatically. Use `--cancel "$A"` to cancel a still-waiting ticket. |
| `wait: "controller"` | The planned site fits. Startup memory must return before another launch. |
| `sending` or `unconfirmed` | Inspect the existing session and lease. A lost reply may follow a successful dispatch. The service leaves an uncertain send for reconciliation. |
| `changed` | Review the session identity, placement and generation before making a new request. |
| `oversized` | Review the requested size against the site ceilings. |
| `active` | Verify current placement, worker identity and worktree. Send the intended task to the session. |

For one session, `--dispatch "$A" profile` waits up to 20 minutes when a job initially fits. Check `--status` after a timeout. The ticket records the historical dispatch outcome. The `current` field describes the latest matching session.

After work finishes, check the accepted checkpoint, reclaim with `sessions.reclaim` and read the returned files with `sessions.files.get`. Confirm the worker pod, services and lease have been released. Extra scratch space does not raise Gateway transfer or checkpoint limits. Follow the [recovery procedure](operations.md#packaging-and-rollback) for interruptions or rollback.
