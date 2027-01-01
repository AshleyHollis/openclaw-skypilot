import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, renameSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { createDispatchService } from "../dist/dispatch.js";

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), "sky-jobs-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const requests = [];
  const calls = [];
  function submit(i) {
    const key = "agent:main:dashboard:test" + i;
    const row = { key, sessionId: "test-" + i, generation: i, machineClass: "cpu-0.875-ram-4.5-scratch-6",
      environmentId: null, submittedAt: i + 1, state: "local" };
    const path = join(dir, createHash("sha256").update(key).digest("hex") + "-" + row.submittedAt);
    mkdirSync(path, { mode: 0o700 });
    writeFileSync(join(path, "queued.json"), JSON.stringify(row), { mode: 0o600 });
    requests.push({ ...row, path });
    return path;
  }
  const rpc = async (method, params) => {
    const r = requests.find(x => x.key === params.key);
    assert(r);
    if (method === "sessions.describe") {
      return { session: { key: r.key, sessionId: r.sessionId, placement: { state: "local", generation: r.generation } } };
    }
    assert.equal(method, "sessions.dispatch");
    assert.deepEqual(params, { key: r.key, profileId: "skypilot", machineClass: r.machineClass });
    calls.push(r.key);
    return { ok: true, sessionId: r.sessionId, placement: { state: "active", profileId: "skypilot",
      environmentId: "placed-" + r.sessionId, generation: r.generation + 1, hidden: "private" } };
  };
  const config = { queueDirectory: dir, sshConfig: "/transport", workerImage: "test", maxActive: "capacity" };
  const profile = { cpus: 1, memoryGb: 3 };
  const ctx = { stateDir: tmpdir(), logger: { warn() {} },
    config: { cloudWorkers: { profiles: { skypilot: { provider: "skypilot", settings: profile } } } } };
  const service = (slots, call = rpc) => createDispatchService(config, {
    preview: async jobs => jobs.map(({ cpus }, i) => {
      assert.equal(cpus, .875);
      return { possible: true, site: i < slots ? "a" : null, rank: i };
    }),
  }, call);
  return { config, service, ctx, submit, requests, calls, rpc };
}

test("rescans reserve outstanding sends until admission and leave overflow cancellable", async t => {
  const { config, ctx, submit, calls, rpc } = setup(t);
  const paths = [1, 2, 3, 4, 5, 6].map(submit);
  const hold = Promise.withResolvers();
  const first = Promise.withResolvers();
  const scanned = Promise.withResolvers();
  const observations = [];
  const runner = createDispatchService(config, {
    preview: async (batch, _signal, starting = []) => {
      observations.push({ count: batch.length, starting });
      if (observations.length > 1) scanned.resolve();
      return batch.map((_, i) => ({ possible: true, site: i + starting.length < 4 ? "test" : null, rank: i }));
    },
  }, async (method, args) => {
    const result = await rpc(method, args);
    if (method === "sessions.dispatch") {
      if (calls.length === 4) first.resolve();
      await hold.promise;
    }
    return result;
  });
  runner.start(ctx);
  t.after(() => { runner.stop(); hold.resolve(); });
  await first.promise;
  await new Promise(resolve => setImmediate(resolve));
  const second = runner.drain();
  await scanned.promise;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls.length, 4);
  assert.equal(observations[1].count, 2);
  assert.equal(observations[1].starting.length, 4);
  assert(observations[1].starting.every(o => o.spec.cpus === .875 && Number.isSafeInteger(o.sinceMs)));
  for (const path of paths.slice(4)) assert(existsSync(join(path, "queued.json")));
  renameSync(join(paths[4], "queued.json"), join(paths[4], "cancelled.json"));
  hold.resolve();
  await second;
  await runner.drain();
  assert.equal(calls.length, 5);
  assert.equal(new Set(calls).size, 5);
  assert(!calls.some(key => key.endsWith("test5")));
});

test("durable queue drains all fits and resumes pending work after a service restart", async t => {
  const { service, ctx, submit, calls } = setup(t);
  const paths = [1, 2, 3, 4, 5].map(submit);
  const first = service(4);
  first.start(ctx);
  await first.drain();
  first.stop();
  assert.equal(calls.length, 4);
  assert(existsSync(join(paths[4], "queued.json")));
  const next = service(1);
  next.start(ctx);
  await next.drain();
  next.stop();
  assert.equal(calls.length, 5);
  assert.equal(new Set(calls).size, 5);
  for (const path of paths) {
    const data = readFileSync(join(path, "result.json"), "utf8");
    assert(!data.includes("private"));
    assert.equal(JSON.parse(data).placement.state, "active");
  }
});

test("changed, cancelled, in-doubt and malformed sessions cannot issue dispatch", async t => {
  const { service, ctx, submit, calls, requests } = setup(t);
  submit(1);
  requests[0].generation++;
  submit(2);
  requests[1].sessionId = "other-session";
  for (const [i, state] of [[3, "sending"], [4, "cancelled"]]) {
    const path = submit(i);
    renameSync(join(path, "queued.json"), join(path, state + ".json"));
  }
  const path = submit(5);
  writeFileSync(join(path, "queued.json"), JSON.stringify({ ...requests[4], command: "invalid" }));
  const runner = service(10);
  runner.start(ctx);
  await runner.drain();
  runner.stop();
  assert.deepEqual(calls, []);
  assert.equal(JSON.parse(readFileSync(join(requests[0].path, "result.json"))).dispatchStatus, "changed");
});

test("an ambiguous response is recorded and never redelivered", async t => {
  const { service, ctx, submit, calls, rpc } = setup(t);
  const path = submit(1);
  const runner = service(2, async (method, args) => {
    const reply = await rpc(method, args);
    if (method === "sessions.dispatch") throw new Error("private output");
    return reply;
  });
  runner.start(ctx);
  await runner.drain();
  await runner.drain();
  runner.stop();
  assert.equal(calls.length, 1);
  const data = readFileSync(join(path, "result.json"), "utf8");
  assert.equal(JSON.parse(data).submitted, null);
  assert(!data.includes("private"));
});
