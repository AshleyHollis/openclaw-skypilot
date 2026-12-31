import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import {
  WorkerProviderError,
  type WorkerProfile,
  type WorkerProvider,
  type WorkerResourceReceipt,
} from "openclaw/plugin-sdk/plugin-entry";
import {
  identity, interrupted, SkyError,
  type Config, type Identity, type Resources, type SkyPilotClient,
} from "./client.js";

type Provision = NonNullable<Parameters<WorkerProvider["provision"]>[2]>;
const allocation = (operationId: string) => {
  if (!operationId.trim()) throw new WorkerProviderError("Missing SkyPilot operation ID");
  const hash = createHash("sha256").update(operationId).digest("hex");
  return { leaseId: "oc-" + hash.slice(0, 26), sharedHost: false };
};

function resources(profile: WorkerProfile, image: string): Resources {
  const { cpus, memoryGb, contexts } = profile;
  if (Object.keys(profile).some(k => !["cpus", "memoryGb", "contexts"].includes(k)) ||
      typeof cpus !== "number" || typeof memoryGb !== "number" ||
      ![cpus, memoryGb].every(n => n > 0 && Number.isSafeInteger(Math.round(n * 1000)) &&
        Math.round(n * 1000) / 1000 === n)) {
    throw new WorkerProviderError("SkyPilot needs positive cpus and memoryGb (up to three decimal places)");
  }
  if (contexts === undefined) return { cpus, memoryGb, image };
  if (!Array.isArray(contexts) || !contexts.length || new Set(contexts).size !== contexts.length ||
      !contexts.every((v): v is string => typeof v === "string" && /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(v))) {
    throw new WorkerProviderError("Use distinct Kubernetes context names from the SkyPilot allowlist");
  }
  return { cpus, memoryGb, contexts, image };
}

function prior(id: string, receipt?: WorkerResourceReceipt) {
  if (!/^oc-[a-f0-9]{26}$/.test(id) ||
      (receipt && (receipt.version !== 1 || receipt.leaseId !== id))) {
    throw new WorkerProviderError("Invalid SkyPilot lease or resource receipt");
  }
  return receipt && identity(receipt.identity, id);
}

function receipt(id: string, observed: Identity, expected?: Identity): WorkerResourceReceipt {
  if (expected && !isDeepStrictEqual(expected, observed)) throw new SkyError("conflict", id);
  return { version: 1, leaseId: id, identity: observed };
}

function bounded(timeout: number, ...signals: (AbortSignal | undefined)[]) {
  return AbortSignal.any([AbortSignal.timeout(timeout), ...signals.filter(s => s !== undefined)]);
}

function withAbort<T>(pending: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const cancel = () => reject(signal.reason);
    signal.addEventListener("abort", cancel, { once: true });
    if (signal.aborted) cancel();
    pending.then(resolve, reject).finally(() => signal.removeEventListener("abort", cancel));
  });
}

function checkTarget(machine?: string, os?: string) {
  if ((machine && machine !== "profile") || (os && os !== "linux")) {
    throw new WorkerProviderError("SkyPilot uses Linux x64 and profile-defined sizing");
  }
  return { platform: "linux", arch: "x64" };
}

function checkOwner(opts: Provision, id: string) {
  try { opts.assertCurrent?.(); } catch { throw new SkyError("stale", id); }
}

async function enroll(client: SkyPilotClient, id: string, resource: Identity,
                      opts: Provision, signal: AbortSignal) {
  checkOwner(opts, id);
  const grant = await withAbort(opts.beginNodeEnrollment!(), signal);
  const active = grant.signal ? AbortSignal.any([signal, grant.signal]) : signal;
  active.throwIfAborted();
  const artifact = grant.nodeBootstrap;
  // Conversation attachments omit the placement mode. The Gateway builds
  // their runtime identity as worker-turn. Remote execution is always explicit.
  const executionMode = opts.executionMode === undefined ? "worker-turn" : opts.executionMode;
  if (artifact.install !== "bundle" || artifact.openclawVersion !== grant.openclawVersion ||
      !artifact.buildId || !artifact.manifestSha256 ||
      (opts.nodeRuntimeIdentity && (opts.nodeRuntimeIdentity.nodeBootstrapSha256 !== artifact.sha256 ||
        opts.nodeRuntimeIdentity.executionMode !== executionMode))) {
    throw new SkyError("bootstrap", id, "runtime");
  }
  // Only the credential for this one ephemeral node goes to the attested pod.
  const input = {
    mode: grant.mode,
    ...(grant.mode === "connect" ? { setupCode: grant.setupCode } : { deviceId: grant.deviceId }),
    displayName: grant.displayName,
    artifact: {
      url: artifact.url, token: artifact.token, sha256: artifact.sha256,
      bytes: artifact.bytes, openclawVersion: artifact.openclawVersion,
      buildId: artifact.buildId, manifestSha256: artifact.manifestSha256,
      enabledPluginIds: artifact.enabledPluginIds, tlsFingerprint: artifact.tlsFingerprint,
    },
  };
  checkOwner(opts, id);
  await client.start(id, resource, input, active, opts.nodeBootstrapTimeoutMs);
  opts.reportStartStatus?.({ mode: "cold", reason: "warm-images-off", phase: "preparing", startupPhase: "starting" });
  const deviceId = await withAbort(grant.waitForDeviceId(), active);
  active.throwIfAborted();
  checkOwner(opts, id);
  if (!deviceId.trim() || (grant.mode === "resume" && deviceId !== grant.deviceId)) {
    throw new SkyError("enrollment", id);
  }
  return { deviceId };
}

export function createProvider(config: Config, client: SkyPilotClient, warn?: (message: string) => void): WorkerProvider {
  const launchMs = (config.launchTimeoutSeconds ?? 600) * 1000;
  const destroyMs = (config.destroyTimeoutSeconds ?? 180) * 1000;
  const bootstrapMs = 10 * 60_000;

  return {
    id: "skypilot",
    supportsResourceReceipts: true,
    requiresNodeEnrollment: true,
    supportedExecutionModes: ["worker-turn", "remote-exec"],
    resolveNodeRuntimeTarget: (_, machine, os) => checkTarget(machine, os),
    resolveProvisionTimeoutMs: (_, opts) => launchMs + (opts?.nodeBootstrapTimeoutMs ?? bootstrapMs) + destroyMs + 5000,
    resolveDestroyTimeoutMs: () => destroyMs + 5000,
    async resolveAllocation(profile, operationId) {
      resources(profile, config.workerImage);
      return allocation(operationId);
    },
    async provision(profile, operationId, opts) {
      const spec = resources(profile, config.workerImage);
      const { leaseId } = allocation(operationId);
      checkTarget(opts?.machineClass, opts?.os);
      if (!opts?.beginNodeEnrollment || !opts.recordResourceReceipt || opts.retention || opts.project?.preparation?.purpose === "reserve") {
        throw new WorkerProviderError("SkyPilot requires ephemeral node enrollment, durable receipts and zero prepared workers");
      }
      const expected = prior(leaseId, opts.resourceReceipt);
      const launch = bounded(launchMs, opts.signal);
      checkOwner(opts, leaseId);
      launch.throwIfAborted();
      opts.reportStartStatus?.({ mode: "cold", phase: "provisioning", reason: "warm-images-off", startupPhase: "allocating" });
      let resource: Identity | undefined;
      let signal = launch;
      try {
        const claim = () => client.allocate(leaseId, spec, expected, launch);
        try {
          resource = await claim();
        } catch (error) {
          // A lost stdio response can only re-enter the same durable claim.
          if (!(error instanceof SkyError) || error.code !== "transport" || launch.aborted) throw error;
          checkOwner(opts, leaseId);
          resource = await claim();
        }
        const resourceReceipt = receipt(leaseId, resource, expected);
        launch.throwIfAborted();
        checkOwner(opts, leaseId);
        await withAbort(opts.recordResourceReceipt(resourceReceipt), launch);
        signal = bounded(opts.nodeBootstrapTimeoutMs ?? bootstrapMs, opts.signal);
        opts.reportStartStatus?.({ mode: "cold", reason: "warm-images-off", phase: "preparing", startupPhase: "enrolling" });
        const node = await enroll(client, leaseId, resource, opts, signal);
        return { leaseId, node, resourceReceipt, sharedHost: false };
      } catch (error) {
        const failure = signal.aborted ? interrupted(leaseId, signal) :
          error instanceof SkyError ? error : new SkyError(resource ? "enrollment" : "uncertain", leaseId);
        // The Gateway also aborts to transfer ownership or pause reconciliation.
        // An abort from outside this provider is not permission to delete.
        if (opts.signal?.aborted) throw interrupted(leaseId, opts.signal);
        if (error instanceof SkyError && error.code === "stale") throw error;
        checkOwner(opts, leaseId);
        if (["uncertain", "transport", "conflict", "busy"].includes(failure.code)) {
          throw WorkerProviderError.cleanupIndeterminate(leaseId, failure, new SkyError("cleanup", leaseId));
        }
        if (!resource && !expected && (failure.unsubmitted || failure.code === "closed")) {
          throw WorkerProviderError.cleanupComplete(leaseId, failure);
        }
        // A provider-local deadline can expire while this owner is still current.
        try {
          await client.destroy(leaseId, expected ?? resource, bounded(destroyMs, opts.signal));
        } catch {
          throw WorkerProviderError.cleanupIndeterminate(leaseId, failure, new SkyError("cleanup", leaseId));
        }
        throw WorkerProviderError.cleanupComplete(leaseId, failure);
      }
    },
    async inspect({ leaseId, resourceReceipt, signal }) {
      const expected = prior(leaseId, resourceReceipt);
      try {
        const observed = await client.inspect(leaseId, expected, bounded(30_000, signal));
        if (observed.status === "active") {
          return { status: "active", resourceReceipt: receipt(leaseId, observed.identity, expected), sharedHost: false };
        }
        return { status: observed.status, resourceReceipt };
      } catch (error) {
        if (signal?.aborted || (error instanceof SkyError && error.code === "conflict")) throw error;
        warn?.(JSON.stringify({ provider: "skypilot", action: "inspect", leaseId, status: "unknown",
          code: error instanceof SkyError ? error.code : "transport" }));
        return { status: "unknown", resourceReceipt };
      }
    },
    async destroy({ leaseId, resourceReceipt, signal, assertCurrent }) {
      const expected = prior(leaseId, resourceReceipt);
      assertCurrent?.();
      await client.destroy(leaseId, expected, bounded(destroyMs, signal));
    },
  };
}
