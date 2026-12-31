// Re-enter the crash-created lease from a fresh copy of the packaged client.
import { readFileSync } from "node:fs";
import { strict as assert } from "node:assert";
import { createClient } from "../gateway/sky-plugin/dist/client.js";

const read = path => readFileSync(new URL("../" + path, import.meta.url), "utf8");
const { id, spec } = JSON.parse(read("setup/lost.json"));
const config = JSON.parse(read("oc-state/openclaw.json")).plugins.entries.skypilot.config;
const { accepted } = JSON.parse(read("evidence/lost.log").trim().split("\n").at(-1));
const client = createClient(config);
const deadline = () => AbortSignal.timeout(420000);
const log = (event, result) => console.log(JSON.stringify({ event, id, time: new Date(), ...result }));

log("reconcile");
const prior = await client.allocate(id, spec, undefined, deadline());
log("recovered", { identity: prior });
assert.equal(prior.requestId, accepted);
assert.deepEqual(await client.inspect(id, prior, deadline()), { status: "active", identity: prior });
assert.deepEqual(await client.allocate(id, spec, prior, deadline()), prior);
await assert.rejects(client.destroy(id, { ...prior, uid: "unrelated" }, deadline()), { code: "conflict" });
log("refusedForeignUid");
await client.destroy(id, prior, deadline());
await client.destroy(id, prior, deadline());
assert.deepEqual(await client.inspect(id, prior, deadline()), { status: "destroyed" });
await assert.rejects(client.allocate(id, spec, undefined, deadline()), { code: "closed" });
log("closed");
