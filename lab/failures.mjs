// Call the installed provider with real SkyPilot operations and controlled host failures.
import { strict as assert } from "node:assert";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import plugin from "../gateway/sky-plugin/dist/index.js";
const root = fileURLToPath(new URL("../", import.meta.url));
const settings = JSON.parse(readFileSync(root + "oc-state/openclaw.json"));
const config = settings.plugins.entries.skypilot.config;
assert.equal(config.skyHome, root + "skyhome");
assert.equal(config.maxActive, 1);
assert(config.workerImage.startsWith("oc-sky-lab:"));
const scenario = process.argv[2];
assert(["quota", "second", "offline", "cancel", "timeout", "enrollment"].includes(scenario));
const spec = { ...settings.cloudWorkers.profiles.local.settings };
if (scenario === "quota") spec.memoryGb = 5;
if (scenario === "second") Object.assign(spec, { cpus: 0.5, memoryGb: 1 });
if (scenario === "offline") spec.contexts = ["k3d-oc-swift"];
const preflight = ["quota", "second", "offline"].includes(scenario);
const operation = randomUUID();
let provider;
plugin.register({ pluginConfig: config, registerWorkerProvider: p => { provider = p; } });
const { leaseId } = await provider.resolveAllocation(spec, operation);
const path = config.skyHome + "/.oc-leases/" + leaseId + ".json";
const started = Date.now();
const event = (label, fields = {}) =>
  console.log(JSON.stringify({ scenario, leaseId, label, time: new Date(), ms: Date.now() - started, ...fields }));
const journal = () => JSON.parse(readFileSync(path));
const controller = new AbortController();
let receipt;
event("begin", { spec });
const watcher = scenario === "cancel" && setInterval(() => {
  if (existsSync(path) && journal().launch) {
    clearInterval(watcher);
    event("abort", { request: journal().launch });
    controller.abort();
  }
}, 100);
try {
  await provider.provision(spec, operation, {
    signal: controller.signal,
    nodeBootstrapTimeoutMs: 500,
    recordResourceReceipt: async value => {
      receipt = value;
      const { pod, uid, context, requestId } = value.identity;
      event("receipt", { pod, uid, context, requestId });
    },
    beginNodeEnrollment: async () => {
      if (scenario === "timeout") {
        // Allow the unref'ed Node deadline to fire without a real grant.
        return new Promise((_, reject) => setTimeout(() => reject(Error("late")), 1500));
      }
      throw Error("Synthetic rejected enrollment");
    },
  });
  assert.fail("Unexpected successful provision");
} catch (error) {
  const code = error.cause?.code ?? error.code;
  event("rejected", { code, diagnostic: error.cause?.message ?? error.message });
  if (scenario === "cancel") {
    assert.equal(code, "cancelled");
    assert(journal().launch && !receipt);
  } else if (preflight) {
    assert.equal(code, scenario === "offline" ? "offline" : "capacity");
    assert.equal(existsSync(path), false);
  } else {
    assert(receipt);
    assert.equal(code, scenario);
    assert(journal().closed);
  }
} finally {
  if (watcher) clearInterval(watcher);
  if (existsSync(path) && !journal().closed) {
    event("ownerCleanup");
    await provider.destroy({ leaseId, resourceReceipt: receipt });
  }
}
if (!preflight) {
  assert.equal((await provider.inspect({ leaseId, resourceReceipt: receipt })).status, "destroyed");
}
event("verified", { submitted: existsSync(path), closed: existsSync(path) && journal().closed });
