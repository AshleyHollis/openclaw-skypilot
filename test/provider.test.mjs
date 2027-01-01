import { strict as assert } from "node:assert";
import { test } from "node:test";
import { WorkerProviderError } from "openclaw/plugin-sdk/plugin-entry";
import plugin from "../dist/index.js";
import { SkyError, identity } from "../dist/client.js";
import { createProvider } from "../dist/provider.js";

const config = {
  python: "/srv/venv/bin/python",
  skyHome: "/srv/sky",
  workerImage: "lab/worker:42",
  maxActive: 2,
};
const spec = { cpus: 1, memoryGb: 3, contexts: ["local-a", "local-b"] };
const operation = "synthetic:session-1:operation-1";
const resource = {
  context: "local-a", namespace: "workers", cloudName: "cluster-cloud",
  clusterKey: "a".repeat(64), pod: "one-head", uid: "resource-1",
  containerId: "containerd://0123", imageId: "sha256:9876",
  requestId: "launch-1", tag: "nonce", intent: "aa".repeat(32),
};
const artifact = {
  install: "bundle", buildId: "build-1", bytes: 12345, enabledPluginIds: [],
  manifestSha256: "b".repeat(64), openclawVersion: "2026.12.22",
  sha256: "c".repeat(64), token: "private-delivery", url: "https://test.invalid/bundle",
};
const fixture = async (overrides = {}) => {
  const events = [];
  const client = {
    allocate: async (id, request, prior, signal) => {
      events.push("allocate");
      assert.equal(signal.aborted, false);
      assert.deepEqual(request, { ...spec, image: config.workerImage });
      return resource;
    },
    start: async (id, expected, grant) => {
      events.push("start");
      assert.deepEqual(expected, resource);
      assert.equal(grant.mode, "connect");
      assert.equal(grant.setupCode, "private-code");
      assert.equal(grant.artifact.token, artifact.token);
      assert(!JSON.stringify(grant).includes("never-forward"));
    },
    inspect: async () => ({ status: "active", identity: resource }),
    destroy: async (id, expected, signal) => {
      events.push("destroy");
      assert.equal(signal.aborted, false);
      assert.deepEqual(expected, resource);
    },
    ...overrides,
  };
  const provider = createProvider(config, client);
  const { leaseId } = await provider.resolveAllocation(spec, operation);
  const receipt = { version: 1, leaseId, identity: resource };
  const grant = {
    mode: "connect", setupCode: "private-code", setupId: "never-forward",
    displayName: "Synthetic worker", openclawVersion: artifact.openclawVersion,
    nodeBootstrap: artifact, gatewayAuth: "never-forward",
    workerCodex: { helperScript: "never-forward" },
    waitForDeviceId: async () => { events.push("authenticated"); return "device-1"; },
  };
  const options = {
    nodeRuntimeIdentity: { nodeBootstrapSha256: artifact.sha256, executionMode: "remote-exec" },
    executionMode: "remote-exec",
    recordResourceReceipt: async value => { events.push("durable"); assert.deepEqual(value, receipt); },
    beginNodeEnrollment: async () => { events.push("grant"); return grant; },
  };
  return { provider, leaseId, receipt, events, grant, options, client,
    invoke: (opts = {}) => provider.provision(spec, operation, { ...options, ...opts }) };
};

test("SDK registers one provider with the declared identifier", async () => {
  const registrations = [];
  plugin.register({ pluginConfig: config, registerWorkerProvider: p => registrations.push(p) });
  assert.deepEqual(registrations.map(p => p.id), ["skypilot"]);
  const [p] = registrations;
  assert(p.requiresNodeEnrollment && p.supportsResourceReceipts);
  assert.deepEqual(p.supportedExecutionModes, ["worker-turn", "remote-exec"]);
  assert.deepEqual(p.resolveNodeRuntimeTarget(spec), { platform: "linux", arch: "x64" });
  assert.throws(() => p.resolveNodeRuntimeTarget(spec, undefined, "darwin"), WorkerProviderError);
});

const capacityConfig = { sshConfig: "/srv/sky/ssh_config", workerImage: config.workerImage,
  maxActive: "capacity", launchTimeoutSeconds: 1 };
const profile = { cpus: .875, memoryGb: 4.5, scratchGb: 6 };

test("capacity mode batches concurrent intents and wakes waiting work after a confirmed release", async () => {
  const { client, options } = await fixture();
  const observed = [], starts = [], grants = [];
  let available = 4;
  const p = createProvider(capacityConfig, {
    ...client,
    async plan(batch) {
      observed.push(batch.map(v => v.id));
      return batch.map((_, index) => ({ possible: true, site: index < available ? (index < 2 ? "pool-a" : "pool-b") : null }));
    },
    async allocate(id) { starts.push(id); available--; return resource; },
    async destroy() { available++; },
  });
  const jobs = Array.from({ length: 5 }, (_, i) => p.provision(profile, "work-" + i, {
    ...options, recordResourceReceipt: async r => { grants.push(r.leaseId); },
  }));
  const used = await Promise.all(jobs.slice(0, 4));
  assert.equal(starts.length, 4);
  assert.equal(grants.length, 4);
  assert.equal(observed[0].length, 5);
  assert.equal(new Set(starts).size, 4);
  await p.destroy(used[2]);
  const next = await jobs[4];
  assert.equal(starts.at(-1), next.leaseId);
  assert.equal(new Set(grants).size, 5);
  assert.equal(observed.at(-1).length, 1);
});

test("a waiting owner can cancel before submission, impossible sizes never allocate", async () => {
  for (const possible of [true, false]) {
    const abort = new AbortController();
    const { client, options, events } = await fixture();
    const p = createProvider(capacityConfig, { ...client, async plan(batch) {
      if (possible) setImmediate(() => abort.abort());
      return batch.map(() => ({ site: null, possible }));
    } });
    await assert.rejects(p.provision(profile, operation, { ...options, signal: abort.signal }), e =>
      possible ? e.code === "cancelled" : WorkerProviderError.isCleanupComplete(e));
    assert.deepEqual(events, []);
  }
});

test("only a proven pre-submit capacity race can requeue, with the same operation ID", async () => {
  const { client, options, leaseId } = await fixture();
  const launches = [];
  let surveys = 0;
  const p = createProvider(capacityConfig, { ...client,
    async plan(batch) {
      surveys++;
      assert.equal(batch[0].id, leaseId);
      return [{ site: "pool-b", possible: true }];
    },
    async allocate(id) {
      launches.push(id);
      if (launches.length === 1) {
        setTimeout(() => p.destroy({ leaseId: "oc-" + "d".repeat(26) }), 25);
        throw new SkyError("capacity", id, "preflight", true);
      }
      return resource;
    },
    async destroy() {},
  });
  await p.provision(profile, operation, options);
  assert.deepEqual(launches, [leaseId, leaseId]);
  assert.equal(surveys, 2);
});

test("per-job sizes reach allocation unchanged without modifying the profile or its contexts", async () => {
  for (const [machineClass, overrides] of [
    ["cpu-4-ram-8-scratch-30", { cpus: 4, memoryGb: 8, scratchGb: 30 }],
    ["cpu-0.875-ram-4.5-scratch-2", { cpus: 0.875, memoryGb: 4.5, scratchGb: 2 }],
    ["ram-7", { memoryGb: 7 }], ["cpu-2-scratch-5", { cpus: 2, scratchGb: 5 }],
    ["scratch-12", { scratchGb: 12 }], ["profile", {}], [undefined, {}],
  ]) {
    const before = structuredClone(spec);
    let observed;
    const { provider, invoke } = await fixture({
      allocate: async (id, request) => { observed = request; return resource; },
    });
    assert.deepEqual(provider.resolveNodeRuntimeTarget(spec, machineClass, "linux"),
      { platform: "linux", arch: "x64" });
    await invoke({ machineClass });
    assert.deepEqual(observed, { ...before, ...overrides, image: config.workerImage });
    assert.deepEqual(spec, before);
  }
});

test("invalid sizes and non-resource overrides fail before provisioning", async () => {
  const { provider, invoke, events } = await fixture();
  for (const machineClass of [
    "cpu-0", "cpu--1", "ram-0.0001", "cpu-1.2345", "cpu-01", "scratch-1.5",
    "scratch-0", "ram-1e2", "cpu-Infinity", "ram-NaN", "cpu-1-cpu-2",
    "cpu-1-ram-4-extra", "scratch-9007199254740992", "cpu-1\n", "cpu-1-",
    "contexts-pool-a", "image-other", "cpu-2-contexts-x", "large", "ram-2-cpu-2",
  ]) {
    assert.throws(() => provider.resolveNodeRuntimeTarget(spec, machineClass), WorkerProviderError);
    await assert.rejects(invoke({ machineClass }), WorkerProviderError);
  }
  assert.deepEqual(events, []);
  await provider.resolveAllocation({ ...spec, scratchGb: 12 }, operation);
  await assert.rejects(provider.resolveAllocation({ ...spec, scratchGb: 0 }, operation), WorkerProviderError);
});

test("stable identity, receipt before credentials, authenticated lease and exact teardown", async () => {
  const { provider, leaseId, receipt, events, invoke } = await fixture();
  assert.match(leaseId, /^oc-[0-9a-f]{26}$/);
  const replayed = createProvider(config, {});
  assert.equal((await replayed.resolveAllocation(spec, operation)).leaseId, leaseId);
  assert.notEqual((await replayed.resolveAllocation(spec, operation + "x")).leaseId, leaseId);
  const lease = await invoke();
  assert.deepEqual(lease, { leaseId, sharedHost: false, resourceReceipt: receipt, node: { deviceId: "device-1" } });
  assert.deepEqual(events, ["allocate", "durable", "grant", "start", "authenticated"]);
  assert.deepEqual(await provider.inspect(lease), { status: "active", sharedHost: false, resourceReceipt: receipt });
  await provider.destroy(lease);
  assert.equal(events.at(-1), "destroy");
});

test("a session attachment without an explicit mode uses the verified worker-turn runtime", async () => {
  const { invoke, options, events } = await fixture();
  const runtime = { ...options.nodeRuntimeIdentity, executionMode: "worker-turn" };
  await invoke({ executionMode: undefined, nodeRuntimeIdentity: runtime });
  assert.deepEqual(events, ["allocate", "durable", "grant", "start", "authenticated"]);
});

test("an omitted or mismatched mode cannot select a different runtime or digest", async () => {
  for (const [executionMode, identityMode, digest] of [
    [undefined, "remote-exec", artifact.sha256],
    ["remote-exec", "worker-turn", artifact.sha256],
    ["worker-turn", "remote-exec", artifact.sha256],
    [undefined, "worker-turn", "f".repeat(64)],
  ]) {
    const { invoke, events } = await fixture();
    await assert.rejects(invoke({
      executionMode,
      nodeRuntimeIdentity: { executionMode: identityMode, nodeBootstrapSha256: digest },
    }), error => WorkerProviderError.isCleanupComplete(error) && error.cause.code === "bootstrap");
    assert.deepEqual(events, ["allocate", "durable", "grant", "destroy"]);
  }
});

test("invalid settings, retention, missing hooks and warm pools never allocate", async () => {
  const { provider, invoke, events } = await fixture();
  await provider.resolveAllocation({ ...spec, cpus: 1.001, memoryGb: 2.002 }, operation);
  for (const invalid of [
    { ...spec, cpus: 1.0004 }, { ...spec, memoryGb: 0.0001 },
    {}, { ...spec, cpus: Infinity }, { ...spec, memoryGb: 0 }, { ...spec, cpus: -1 },
    { ...spec, contexts: [] }, { ...spec, contexts: ["a", "a"] },
    { ...spec, contexts: ["aws/us-east-1"] }, { ...spec, image: "override" },
  ]) await assert.rejects(provider.resolveAllocation(invalid, operation), WorkerProviderError);
  for (const options of [{ os: "windows" }, { beginNodeEnrollment: undefined },
    { retention: {} }, { recordResourceReceipt: undefined },
    { project: { preparation: { purpose: "reserve" } } },
  ]) await assert.rejects(invoke(options), WorkerProviderError);
  assert.deepEqual(events, []);
});

test("ambiguous transport retry always reuses original claim and same inputs", async () => {
  const calls = [];
  const { invoke } = await fixture({
    allocate: async (...args) => {
      calls.push(args);
      if (calls.length === 1) throw new SkyError("transport", args[0]);
      return resource;
    },
  });
  await invoke();
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0], calls[1]);
});

test("uncertain response keeps handle, offline and full preflights finish without a lease", async () => {
  for (const code of ["uncertain", "conflict", "busy", "capacity", "offline", "invalid_config"]) {
    const { invoke, events, leaseId } = await fixture({
      allocate: async id => {
        const preflight = ["offline", "capacity", "invalid_config"].includes(code);
        throw new SkyError(code, id, preflight ? "preflight" : "status", preflight);
      },
    });
    await assert.rejects(invoke(), error => {
      const complete = ["offline", "capacity", "invalid_config"].includes(code);
      assert.equal(WorkerProviderError.isCleanupComplete(error), complete);
      assert.equal(WorkerProviderError.isCleanupIndeterminate(error), !complete);
      assert.equal(error.leaseId, leaseId);
      return true;
    });
    assert.deepEqual(events, []);
  }
});

test("mismatched receipt or a replaced pod cannot authorize enrollment or deletion", async () => {
  const { invoke, receipt, provider, events } = await fixture();
  assert.throws(() => identity({ ...resource, extra: "value" }, receipt.leaseId), SkyError);
  await assert.rejects(invoke({ resourceReceipt: { ...receipt, leaseId: "alien" } }), WorkerProviderError);
  const modified = { ...receipt, identity: { ...resource, uid: "different" } };
  await assert.rejects(invoke({ resourceReceipt: modified }), WorkerProviderError.isCleanupIndeterminate);
  await assert.rejects(provider.inspect({ leaseId: receipt.leaseId, resourceReceipt: modified }), { code: "conflict" });
  assert.deepEqual(events, ["allocate"]);
});

test("nonresponsive enrollment times out and cleans up with a fresh signal", async () => {
  const { invoke, grant, events } = await fixture();
  grant.waitForDeviceId = () => new Promise(() => {});
  const keepAlive = setInterval(() => {}, 500);
  try {
    await assert.rejects(invoke({ nodeBootstrapTimeoutMs: 25 }), error =>
      WorkerProviderError.isCleanupComplete(error) && error.cause.code === "timeout");
  } finally {
    clearInterval(keepAlive);
  }
  assert.equal(events.at(-1), "destroy");
});

test("cancelled grant, wrong bundle and authentication errors fail closed, without leaking input", async () => {
  for (const scenario of ["cancel", "wrong bundle", "missing handshake", "failed callback"]) {
    const { grant, invoke, events } = await fixture();
    if (scenario === "cancel") grant.signal = AbortSignal.abort();
    if (scenario === "wrong bundle") grant.nodeBootstrap = { ...artifact, sha256: "f".repeat(64) };
    if (scenario === "missing handshake") grant.waitForDeviceId = async () => " ";
    if (scenario === "failed callback") grant.waitForDeviceId = async () => { throw Error("private-code"); };
    await assert.rejects(invoke(), error => {
      assert(WorkerProviderError.isCleanupComplete(error));
      assert.doesNotMatch(error.message + error.cause, /private-code/);
      return true;
    });
    assert.equal(events.at(-1), "destroy");
    if (scenario === "wrong bundle" || scenario === "cancel") assert(!events.includes("start"));
  }
});

test("receipt persistence failure prevents credential delivery and reports failed teardown", async () => {
  const { invoke, events, leaseId } = await fixture({ destroy: async () => { throw Error("private-code"); } });
  await assert.rejects(invoke({ recordResourceReceipt: async () => { throw Error("private-code"); } }), error => {
    assert(WorkerProviderError.isCleanupIndeterminate(error));
    assert.equal(error.leaseId, leaseId);
    assert.doesNotMatch(error.message + error.cause, /private-code/);
    return true;
  });
  assert.deepEqual(events, ["allocate"]);
});

test("inspect preserves unknown, never reassigns missing infrastructure and respects cancellation", async () => {
  const { provider, receipt, leaseId, client } = await fixture({
    inspect: async () => { throw new SkyError("offline", "original"); },
  });
  const lease = { leaseId, resourceReceipt: receipt };
  assert.deepEqual(await provider.inspect(lease), { status: "unknown", resourceReceipt: receipt });
  await assert.rejects(provider.inspect({ ...lease, signal: AbortSignal.abort() }));
  client.inspect = async () => ({ status: "destroyed" });
  assert.deepEqual(await provider.inspect(lease), { status: "destroyed", resourceReceipt: receipt });
});

test("a Gateway abort during bootstrap leaves teardown to the current Gateway owner", async () => {
  const control = new AbortController();
  const { invoke, events } = await fixture({
    start: async () => { control.abort(); throw Error("interrupted"); },
  });
  await assert.rejects(invoke({ signal: control.signal }), { code: "cancelled" });
  assert.deepEqual(events, ["allocate", "durable", "grant"]);
});

test("loss of ownership after receipt cannot tear down a successor", async () => {
  const { invoke, events } = await fixture();
  let failures = 0;
  const assertCurrent = () => {
    if (events.includes("durable") && failures++ === 0) throw Error("moved");
  };
  await assert.rejects(invoke({ assertCurrent }), { code: "stale" });
  assert.deepEqual(events, ["allocate", "durable"]);
  assert.equal(failures, 1);
});

test("losing a context after launch cannot be mistaken for a refused preflight", async () => {
  let attempts = 0;
  const { invoke, leaseId } = await fixture({
    allocate: async id => { throw new SkyError("offline", id, "status"); },
    destroy: async (id, prior) => {
      attempts++;
      assert.equal(id, leaseId);
      assert.equal(prior, undefined);
      throw new SkyError("offline", id, "status");
    },
  });
  await assert.rejects(invoke(), error =>
    WorkerProviderError.isCleanupIndeterminate(error) && error.leaseId === leaseId);
  assert.equal(attempts, 1);
});

test("inspection reports only a classified reason and the original handle", async () => {
  const { client, leaseId, receipt } = await fixture();
  const lines = [];
  const provider = createProvider(config, client, message => lines.push(JSON.parse(message)));
  for (const error of [new SkyError("policy", leaseId), new Error("SECRET")]) {
    client.inspect = async () => { throw error; };
    const result = await provider.inspect({ leaseId, resourceReceipt: receipt });
    assert.equal(result.status, "unknown");
  }
  assert.deepEqual(lines.map(l => l.code), ["policy", "transport"]);
  assert(lines.every(l => l.leaseId === leaseId && l.action === "inspect"));
  assert.doesNotMatch(JSON.stringify(lines), /SECRET/);
});
