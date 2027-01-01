# Decision 001 · Native SkyPilot workers

**Status** — v0.2.0 adds [resource-based parallel placement](capacity.md) to the original fixed-count provider. The lab still exercises fixed admission using two disposable contexts. The target for end-to-end worker execution is OpenClaw 2026.12.22 on Linux x64. Installation and registration use the compatibility range declared in the package.

## Ownership

Use a standalone plugin with one `contracts.workerProviders` entry and `api.registerWorkerProvider`. The TypeScript provider uses only `openclaw/plugin-sdk/plugin-entry`. A private stdio adapter uses the public Python SDK for one self-hosted SkyPilot API server. Each operation runs in a dedicated SkyPilot home with a restricted kubeconfig. An independent Kubernetes read binds the returned SkyPilot cluster to its namespace, workload label, pod UID and container ID. Kubernetes exec carries the one-time bootstrap on stdin. Normal agent operations go through OpenClaw's enrolled node.

OpenClaw owns dispatch, approvals, inference, conversation, workspace, final reconciliation and idle release. SkyPilot owns resource selection, launch and teardown. Kubernetes owns admission, isolation, runtime identity and enforcement. A persistent operation record bridges interruptions before OpenClaw can save its exact receipt. A successful API submission or shell command alone cannot become a lease.

## Findings

* The public worker API, required methods, resource receipts and cleanup errors match across the inspected 2026.12.14, .16, .22 and .24 packages or sources. Runtime selection changed. The older embedded harness uses `worker-turn`, then .22 and .24 use `remote-exec`. Codex uses `remote-exec`, including explicit node-command policy and approval. Never forward model credentials.
* Use the Gateway's verified Linux x64 node bundle and ephemeral setup code. Wait for the Gateway's authenticated device callback. OpenClaw installs any missing worker bundle through its node transport. Keep optional Codex app-server authentication helpers on the Gateway. The node needs only the exec-server plugin. No static SSH lease, global npm bootstrap or fork is required.
* Use the local-mode SkyPilot API on loopback with persistent state. No managed-jobs controller, ingress, external database, paid integration or pre-warmed worker is needed. Pin Kubernetes contexts, remove cloud credentials and require `remote_identity: NONE`. Use a namespace quota, non-preempting priority, hard requests and limits, and egress restricted to the Gateway. No independent idle timer.
* SkyPilot 0.15.0 can fail resource discovery when a kubelet reports its ephemeral storage capacity in lowercase `k`. Test discovery before rollout. A lab disk geometry change reproduced success with plain bytes. Do not change existing clusters to work around this.
* The optimizer's HTTP operation can complete with an empty result in 0.15.0. Use the launch's status and actual pod identity as placement evidence. Do not parse CLI tables to determine ownership.

## Alternatives and consequences

A generic shell tool or batch job cannot bind a chat to an authenticated node. Direct Kubernetes provisioning would duplicate infrastructure selection. A merged cluster would change the failure boundary. A hosted worker service introduces a separate cost and control plane. Keep the SDK adapter independent of conversation and Git semantics so a later batch tool can use it. This release assumes an operator-controlled server and dedicated namespaces. Plain SkyPilot cluster names do not fence deletion against a concurrent external owner. Keep other writers out and refuse conflicting identity.

## Primary references

* [Worker API](https://github.com/openclaw/openclaw/blob/v2026.12.22/src/plugins/capability-provider.types.ts) and [public exports](https://github.com/openclaw/openclaw/blob/v2026.12.22/src/plugin-sdk/plugin-entry.ts)
* [Earlier dispatch modes](https://github.com/openclaw/openclaw/blob/v2026.12.14/docs/gateway/cloud-workers/dispatching-a-session.md) and [current runtime support](https://github.com/openclaw/openclaw/blob/v2026.12.24/docs/gateway/cloud-workers/dispatching-a-session.md)
* [Bootstrap contract](https://github.com/openclaw/openclaw/blob/v2026.12.22/docs/gateway/cloud-workers/setup-and-bundle-installation.md) and [session durability](https://docs.openclaw.ai/gateway/cloud-workers/session-lifecycle)
* [SkyPilot Python SDK](https://docs.skypilot.ai/en/stable/reference/api.html), [multi-context routing](https://docs.skypilot.ai/en/stable/reference/kubernetes/multi-kubernetes.html) and [Kubernetes permissions](https://docs.skypilot.ai/en/stable/cloud-setup/cloud-permissions/kubernetes.html)
