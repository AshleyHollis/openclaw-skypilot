import { createHash, randomUUID } from "node:crypto";
import {
  closeSync, existsSync, fsyncSync, lstatSync, openSync, readFileSync, readdirSync, realpathSync,
  renameSync, watch, writeFileSync, type FSWatcher,
} from "node:fs";
import { join, relative, isAbsolute } from "node:path";
import type { OpenClawPluginServiceContext, WorkerProfile } from "openclaw/plugin-sdk/plugin-entry";
import type { Config, SkyPilotClient, Starting } from "./client.js";
import { resources } from "./provider.js";

type Ticket = {
  key: string; sessionId: string; generation: number | null; environmentId: string | null;
  machineClass: string; state: string; submittedAt: number;
};
type Entry = { path: string; ticket: Ticket };
type RPC = (method: "sessions.describe" | "sessions.dispatch", params: Record<string, string>) => Promise<Record<string, unknown>>;
type Location = Pick<Ticket, "generation" | "state" | "environmentId"> & { profileId?: string };

const rpc: RPC = async (method, params) => {
  const { callGatewayFromCli } = await import("openclaw/plugin-sdk/gateway-runtime");
  const dispatch = method === "sessions.dispatch";
  return callGatewayFromCli(method, { json: true, timeout: dispatch ? "2147000000" : "45000" }, params,
    { progress: false, scopes: [dispatch ? "operator.admin" : "operator.read"] });
};

function privatePath(path: string, dir: boolean) {
  const st = lstatSync(path);
  return (dir ? st.isDirectory() : st.isFile() && st.nlink === 1 && st.size < 8192) &&
    (process.platform === "win32" || ((st.mode & 0o077) === 0 && st.uid === process.getuid!())) &&
    realpathSync(path) === path;
}

function readTicket(root: string, name: string) {
  if (!/^[a-f0-9]{64}-[0-9]+$/.test(name)) return;
  const path = join(root, name);
  const file = join(path, "queued.json");
  if (!existsSync(file) || !privatePath(path, true) || !privatePath(file, false)) return;
  const ticket: Ticket = JSON.parse(readFileSync(file, "utf8"));
  if (Object.keys(ticket).sort().join() !== "environmentId,generation,key,machineClass,sessionId,state,submittedAt" ||
      typeof ticket.key !== "string" || !ticket.key ||
      createHash("sha256").update(ticket.key).digest("hex") + "-" + ticket.submittedAt !== name ||
      typeof ticket.sessionId !== "string" || !ticket.sessionId ||
      typeof ticket.machineClass !== "string" || !Number.isSafeInteger(ticket.submittedAt) ||
      (ticket.generation !== null && !Number.isSafeInteger(ticket.generation)) ||
      (ticket.environmentId !== null && typeof ticket.environmentId !== "string") ||
      !["local", "reclaimed", "failed"].includes(ticket.state)) return;
  return { path, ticket };
}

function syncDir(path: string) {
  if (process.platform === "win32") return;
  const fd = openSync(path, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

function finish({ path }: Entry, result: object) {
  const tmp = join(path, "." + randomUUID());
  writeFileSync(tmp, JSON.stringify(result), { mode: 0o600, flag: "wx", flush: true });
  renameSync(tmp, join(path, "result.json"));
  syncDir(path);
}

// Cancel and send compete for one atomic rename. On restart a sending
// ticket without a result is indeterminate. Never infer permission to replay.
function claim(entry: Entry) {
  const { path, ticket } = entry;
  try { renameSync(join(path, "queued.json"), join(path, "sending.json")); }
  catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw e;
  }
  syncDir(path);
  return JSON.stringify(ticket) === JSON.stringify(JSON.parse(readFileSync(join(path, "sending.json"), "utf8")));
}

async function submit(entry: Entry, call: RPC, enabled: () => boolean) {
  const { ticket: t } = entry;
  const row = (await call("sessions.describe", { key: t.key })).session as
    { sessionId: string; key: string; placement?: Location } | undefined;
  if (!enabled() || !claim(entry)) return;
  const old = row?.placement;
  if (row?.sessionId !== t.sessionId || row?.key !== t.key ||
      (old?.state ?? "local") !== t.state || (old?.generation ?? null) !== t.generation ||
      (old?.environmentId ?? null) !== t.environmentId) {
    return finish(entry, { submitted: false, dispatchStatus: "changed" });
  }
  let result;
  try {
    const { ok, placement, sessionId } = await call("sessions.dispatch", {
      key: t.key, profileId: "skypilot", ...(t.machineClass === "profile" ? {} : { machineClass: t.machineClass }),
    }) as { ok: boolean; placement?: Location; sessionId: string };
    if (ok !== true || sessionId !== t.sessionId || placement?.profileId !== "skypilot" ||
        typeof placement.state !== "string" || typeof placement.environmentId !== "string" ||
        !Number.isSafeInteger(placement.generation)) throw new Error();
    const { state, generation, environmentId, profileId } = placement;
    result = { submitted: true, sessionId, dispatchStatus: state, placement: { state, generation, environmentId, profileId } };
  } catch {
    result = { submitted: null, dispatchStatus: "unconfirmed" };
  }
  finish(entry, result);
}

export function createDispatchService(config: Config, client: SkyPilotClient, call: RPC = rpc) {
  const root = config.queueDirectory!;
  let ctx: OpenClawPluginServiceContext | undefined;
  let profile: WorkerProfile;
  let timer: NodeJS.Timeout | undefined;
  let published: NodeJS.Timeout | undefined;
  let watcher: FSWatcher | undefined;
  let running: Promise<void> | undefined;
  const inflight = new Map<string, Starting & { done: Promise<void> }>();
  const warn = () => ctx?.logger.warn("SkyPilot queue check incomplete. Inspect the original ticket before retrying.");

  async function scan() {
    const owner = ctx;
    if (!owner) return;
    const entries = [];
    for (const name of readdirSync(root)) {
      try {
        const row = readTicket(root, name);
        if (row && !inflight.has(row.path)) {
          entries.push({ ...row, spec: resources(profile, config.workerImage, row.ticket.machineClass) });
        }
      } catch { warn(); }
    }
    if (!entries.length) return;
    entries.sort((a, b) => a.ticket.submittedAt - b.ticket.submittedAt);
    for (let i = 0; i < entries.length && owner === ctx;) {
      // A dispatched intent may still be validating or waiting for the
      // controller. A second scan must not spend its headroom again.
      const starting = [...inflight.values()].map(({ spec, sinceMs }) => ({ spec, sinceMs }));
      const batch = entries.slice(i, i + Math.max(1, 768 - starting.length));
      i += batch.length;
      const plan = await client.preview!(batch.map(e => e.spec), AbortSignal.timeout(55_000), starting);
      const ranked = batch.map((entry, j) => ({ entry, choice: plan[j]! }))
        .sort((a, b) => (a.choice.rank ?? 0) - (b.choice.rank ?? 0));
      for (const { entry, choice } of ranked) {
        if (ctx !== owner) return;
        if (!choice.possible) {
          if (claim(entry)) finish(entry, { submitted: false, dispatchStatus: "oversized" });
        } else if (choice.site) {
          const sinceMs = Date.now();
          const done = submit(entry, call, () => owner === ctx).catch(warn);
          inflight.set(entry.path, { spec: entry.spec, sinceMs, done });
          void done.finally(() => { inflight.delete(entry.path); });
        }
      }
    }
  }

  function check() {
    return running ??= scan().catch(warn).finally(() => { running = undefined; });
  }

  return {
    id: "skypilot-dispatch",
    start(context: OpenClawPluginServiceContext) {
      const local = relative(context.stateDir, root);
      const configured = context.config.cloudWorkers?.profiles?.skypilot;
      if (!local || local.startsWith("..") || isAbsolute(local) || !privatePath(root, true) ||
          config.maxActive !== "capacity" || !config.sshConfig || !client.preview ||
          configured?.provider !== "skypilot" || !configured.settings) {
        throw new Error("SkyPilot needs a private queue and capacity-enabled profile");
      }
      profile = configured.settings as WorkerProfile;
      resources(profile, config.workerImage);
      ctx = context;
      timer = setInterval(() => void check(), 20_000);
      timer.unref();
      watcher = watch(root, { persistent: false }, (_, file) => {
        if (file && /^[a-f0-9]{64}-[0-9]+$/.test(file)) {
          // Collect the atomic renames from one multi-session submission.
          clearTimeout(published);
          published = setTimeout(() => void check(), 120);
          published.unref();
        }
      });
      watcher.on("error", warn);
      void check();
    },
    stop() {
      ctx = undefined;
      watcher?.close();
      clearTimeout(published);
      clearInterval(timer);
    },
    async drain() {
      await check();
      await Promise.all([...inflight.values()].map(e => e.done));
    },
  };
}
