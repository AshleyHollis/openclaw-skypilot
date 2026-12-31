import { spawn, type ChildProcess } from "node:child_process";

// Both commands use one operator-owned host stanza. Only the managed relay
// connection may activate the configured reverse forward.
export function sshCommand(path: string, mode: "bridge" | "relay") {
  return {
    file: "/usr/bin/ssh",
    args: ["-F", path, "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
      "-oIdentitiesOnly=yes", "-oForwardAgent=no", "-oConnectTimeout=8",
      "-oServerAliveInterval=15", "-oServerAliveCountMax=2",
      mode === "relay" ? "-oExitOnForwardFailure=yes" : "-oClearAllForwardings=yes",
      "skypilot", mode],
    cwd: "/",
    env: { PATH: "/usr/bin:/bin" },
  };
}

function openRelay(path: string) {
  const { file, args, cwd, env } = sshCommand(path, "relay");
  // The server reads stdin until EOF. A Gateway crash closes the pipe and
  // releases the listener even if the SSH process survives its parent.
  return spawn(file, args, { cwd, env, stdio: ["pipe", "ignore", "ignore"] });
}

export function createRelayService(path: string, warn: (message: string) => void,
                                   open: (path: string) => ChildProcess = openRelay) {
  let current: ChildProcess | undefined;
  let closing: Promise<void> | undefined;
  let retry: NodeJS.Timeout | undefined;
  let wanted = false;
  let delay = 1000;
  function connect() {
    const child = current = open(path);
    const started = Date.now();
    child.on("error", () => {}); // Spawn failures also close the child.
    child.stdin?.on("error", () => {});
    child.once("close", () => {
      if (child !== current) return;
      current = undefined;
      if (Date.now() - started > 60_000) delay = 1000;
      warn("SkyPilot worker return path disconnected. Reconnecting in " + delay / 1000 + "s.");
      retry = setTimeout(() => {
        retry = undefined;
        connect();
      }, delay);
      retry.unref();
      delay = Math.min(delay * 2, 30_000);
    });
  }
  return {
    id: "skypilot-relay",
    async start() {
      wanted = true;
      if (closing) await closing;
      if (wanted && !current && !retry) connect();
    },
    async stop() {
      wanted = false;
      clearTimeout(retry);
      retry = undefined;
      delay = 1000;
      if (!current) return closing;
      const child = current;
      current = undefined;
      closing = new Promise<void>(resolve => {
        const force = setTimeout(() => child.kill("SIGKILL"), 3000);
        force.unref();
        child.once("close", () => {
          clearTimeout(force);
          resolve();
        });
        child.stdin?.end();
        child.kill();
      });
      await closing;
      closing = undefined;
    },
  };
}
