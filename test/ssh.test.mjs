import { strict as assert } from "node:assert";
import { EventEmitter } from "node:events";
import { test } from "node:test";
import plugin from "../dist/index.js";
import { createRelayService, sshCommand } from "../dist/ssh.js";

const path = "/srv/sky/ssh_config";

test("only the relay uses the return forward, neither child inherits secrets", () => {
  for (const mode of ["bridge", "relay"]) {
    const cmd = sshCommand(path, mode);
    assert.deepEqual(cmd.env, { PATH: "/usr/bin:/bin" });
    assert.deepEqual(cmd.args.slice(-2), ["skypilot", mode]);
    assert.equal(cmd.file, "/usr/bin/ssh");
    assert(cmd.args.includes("-oStrictHostKeyChecking=yes"));
    assert.equal(cmd.args.includes("-oClearAllForwardings=yes"), mode === "bridge");
    assert.equal(cmd.args.includes("-oExitOnForwardFailure=yes"), mode === "relay");
  }
  const registered = [];
  plugin.register({
    pluginConfig: { sshConfig: path, workerImage: "test:1", maxActive: 1 },
    registerService: s => registered.push(s.id),
    registerWorkerProvider: p => registered.push(p.id),
  });
  assert.deepEqual(registered, ["skypilot-relay", "skypilot"]);
});

test("one return path reconnects after failure and never after shutdown", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const children = [], warnings = [];
  const service = createRelayService(path, m => warnings.push(m), file => {
    assert.equal(file, path);
    const child = Object.assign(new EventEmitter(), {
      kill() { this.killed = true; this.emit("close"); },
    });
    children.push(child);
    return child;
  });
  service.start();
  service.start();
  assert.equal(children.length, 1);
  children[0].emit("error", new Error("sensitive"));
  children[0].emit("close");
  service.start();
  t.mock.timers.tick(1000);
  assert.equal(children.length, 2);
  assert.equal(warnings.length, 1);
  assert(!warnings[0].includes("sensitive"));
  await service.stop();
  assert(children[1].killed);
  t.mock.timers.tick(60000);
  assert.equal(children.length, 2);
  service.start();
  children[2].emit("close");
  await service.stop();
  t.mock.timers.tick(60000);
  assert.equal(children.length, 3);
});

test("restart waits for the old SSH listener to close", async () => {
  const children = [];
  const service = createRelayService(path, () => assert.fail("unexpected reconnect"), () => {
    const child = Object.assign(new EventEmitter(), { kill() {} });
    children.push(child);
    return child;
  });
  await service.start();
  const stopping = service.stop();
  const restart = service.start();
  assert.equal(children.length, 1);
  children[0].emit("close");
  await Promise.all([stopping, restart]);
  assert.equal(children.length, 2);
  const stop = service.stop();
  children[1].emit("close");
  await stop;
});
