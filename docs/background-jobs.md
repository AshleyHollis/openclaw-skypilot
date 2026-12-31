# Future managed jobs

Design only. The worker provider never submits a background job. A separate tool could use the same authenticated SkyPilot endpoint, request reconciliation and placement checks. It would own durable job receipts and poll the managed jobs API. It would have no reason to enroll a node, start a chat or push a Git branch.

## Proposed request and observation

```ts
type Digest = `sha256:${string}`
type ObjectRef = { uri: string, digest: Digest, bytes: number }

type ResourceRequest = {
  approvedInfrastructure: readonly string[]
  cpus: number
  memoryGb: number
  scratchGb: number
  nodes: number
  accelerator?: { name: string, count: number, memoryGb?: number }
  dataClass: "public" | "internal" | "personal" | "restricted"
  regionAllowlist?: readonly string[]
  maximumRuntimeSeconds: number
  cost: { currency: string, maximumMinorUnits: number }
}

type JobRequest = {
  operationId: string
  resources: ResourceRequest
  image: Digest
  argv: readonly string[]
  inputs: readonly ObjectRef[]
  outputPrefix: string
  seed?: number
  retry: { maxAttempts: number, on: ("preemption" | "infrastructure")[] }
}

type JobStatus = {
  operationId: string
  intentDigest: Digest
  state: "accepted" | "queued" | "running" | "succeeded" | "failed" |
    "cancelling" | "cancelled" | "unknown"
  attempt: number
  serverRequestId?: string
  jobId?: string
  placement?: { infrastructure: string, region: string, resources: readonly string[] }
  submittedAt: string
  updatedAt: string
  elapsedSeconds: number
  spend?: { currency: string, minorUnits: number }
  outputs?: readonly ObjectRef[]
  reason?: string
  cleanup: "pending" | "verified" | "unknown"
}
```

Resolve infrastructure names against operator policy, then intersect with the request, location, data handling and cost rules. A caller cannot authorize new providers. Zero cost permits only the approved local contexts here. A future paid backend would need explicit authorization, a reliable upper bound including transfer, storage and retries, and enforcement across all attempts. Unknown cost cannot satisfy a ceiling. Keep secrets out of object URLs, logs, arguments and task definitions.

Persist the canonical request digest before submission. Reuse the same operation on transport loss. Recover the original server request and job ID before permitting another attempt. A user cancellation addresses that job, stops retries and remains pending until the remote workload is terminal. Record cleanup separately. Do not replay a workload of uncertain status. Retry only explicitly permitted failures within the aggregate resource and cost budget.

Publish immutable, checksummed outputs per attempt, then atomically select one successful manifest. Record input and image digests, versions, seed, partition boundaries and hardware details. A manifest supports reproduction without assuming all GPU operations are bitwise deterministic.

For rendering, key work by frame range. For terrain generation, include the tile grid, source point-cloud digest, coordinate reference system, overlap and merge parameters. Image processing, transcription, extraction and inference can shard input manifests similarly. Additional SkyPilot-supported infrastructure can use new approved configuration after qualification. Keep a non-SkyPilot scheduler such as SaladCloud behind its own optional adapter with its own receipts and cancellation semantics.
