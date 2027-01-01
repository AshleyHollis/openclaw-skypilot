import { spawn } from "node:child_process";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { sshCommand } from "./ssh.js";

export type Config = ({
  python: string; skyHome: string; sshConfig?: never;
} | {
  sshConfig: string; python?: never; skyHome?: never;
}) & {
  workerImage: string;
  maxActive: number | "capacity";
  queueDirectory?: string;
  launchTimeoutSeconds?: number;
  destroyTimeoutSeconds?: number;
};

export type Resources = {
  cpus: number;
  memoryGb: number;
  scratchGb?: number;
  contexts?: string[];
  image: string;
};

const fields = ["context", "namespace", "clusterKey", "cloudName", "pod", "uid",
  "containerId", "imageId", "requestId", "tag", "intent"] as const;
export type Identity = Record<(typeof fields)[number], string>;

export type Observation =
  | { status: "active"; identity: Identity }
  | { status: "destroyed" | "unknown" };

export type Intent = { id: string; spec: Resources };
export type Starting = { spec: Resources; sinceMs: number };
export type Placement = { possible: boolean; site: string | null; replay?: boolean; rank?: number };

export interface SkyPilotClient {
  preview?(specs: Resources[], signal: AbortSignal, starting?: Starting[]): Promise<Placement[]>;
  plan?(batch: Intent[], signal: AbortSignal): Promise<Placement[]>;
  allocate(id: string, spec: Resources, prior: Identity | undefined, signal: AbortSignal): Promise<Identity>;
  inspect(id: string, prior: Identity | undefined, signal: AbortSignal): Promise<Observation>;
  start(id: string, expected: Identity, input: object, signal: AbortSignal, timeoutMs?: number): Promise<void>;
  destroy(id: string, prior: Identity | undefined, signal: AbortSignal): Promise<void>;
}

const messages = {
  invalid_config: "check the dedicated SkyPilot home, Kubernetes-only policy and approved image",
  capacity: "no quota or session capacity is available",
  oversized: "requested resources exceed every configured site",
  offline: "no approved Kubernetes API is reachable",
  conflict: "operation intent or exact resource identity changed",
  closed: "the recorded allocation has already been released",
  busy: "another process is reconciling this operation",
  uncertain: "allocation outcome is uncertain, reconcile the original request before retrying",
  launch_failed: "SkyPilot could not provision the requested resources",
  policy: "the admitted pod does not match the requested workload or isolation policy",
  bootstrap: "node bootstrap failed",
  enrollment: "the Gateway did not authenticate the enrolled device",
  cleanup: "resource absence is unconfirmed, keep this cleanup handle",
  transport: "SkyPilot adapter did not return a valid response",
  cancelled: "operation was cancelled",
  stale: "caller no longer owns this allocation, reconciliation deferred to the Gateway",
  timeout: "operation timed out",
} as const;

export class SkyError extends Error {
  readonly code: keyof typeof messages;
  constructor(code: keyof typeof messages, id: string, phase?: string, readonly unsubmitted = false) {
    super(`SkyPilot ${id} [${code}] ${messages[code]}${phase ? " (" + phase + ")" : ""}`);
    this.code = code;
  }
}

export function identity(value: unknown, id: string): Identity {
  if (!value || typeof value !== "object" || Object.keys(value).length !== fields.length) {
    throw new SkyError("conflict", id);
  }
  for (const key of fields) {
    const field = Object.getOwnPropertyDescriptor(value, key)?.value;
    if (typeof field !== "string" || !/^[A-Za-z0-9._:/@+-]{1,2048}$/.test(field)) {
      throw new SkyError("conflict", id);
    }
  }
  return value as Identity;
}

export function interrupted(id: string, signal: AbortSignal) {
  return new SkyError(signal.reason?.name === "TimeoutError" ? "timeout" : "cancelled", id);
}

const bridge = fileURLToPath(new URL("../bridge/main.py", import.meta.url));
const stages = ["preflight", "submit", "status", "entry", "verify", "download", "archive",
  "runtime", "plugins", "codex", "connect", "destroy", "absent"];

// Pass no parent environment or request fields on the command line. SkyPilot and
// kubectl can write sensitive diagnostics on stderr, so only decode our protocol.
function request(config: Config, id: string, action: "capacity", data: { jobs: object[]; leaseIds?: string[]; starting?: object[] },
                 signal: AbortSignal, budgetSeconds: number): Promise<Placement[]>;
function request(config: Config, id: string, action: "allocate" | "inspect" | "start" | "destroy",
                 data: object, signal: AbortSignal, budgetSeconds: number): Promise<Observation>;
function request(config: Config, id: string, action: string, data: object, signal: AbortSignal,
                 budgetSeconds: number): Promise<Observation | Placement[]> {
  if (signal.aborted) throw interrupted(id, signal);
  return new Promise<Observation | Placement[]>((resolve, reject) => {
    const command = config.sshConfig !== undefined ? sshCommand(config.sshConfig, "bridge") : {
      file: config.python,
      args: ["-I", "-B", bridge],
      cwd: config.skyHome,
      env: {
        HOME: config.skyHome,
        PATH: dirname(config.python) + ":/usr/local/bin:/usr/bin:/bin",
        KUBECONFIG: config.skyHome + "/.kube/config",
        SKYPILOT_DISABLE_USAGE_COLLECTION: "1",
        SKYPILOT_DISABLE_UPDATE_CHECK: "1",
      },
    };
    const child = spawn(command.file, command.args, {
      cwd: command.cwd,
      env: command.env,
      stdio: ["pipe", "pipe", "ignore"],
      detached: true,
      windowsHide: true,
    });
    let output = "";
    const cancel = () => {
      if (child.pid && child.exitCode === null && child.signalCode === null) {
        try { process.kill(-child.pid, "SIGKILL"); } catch { child.kill("SIGKILL"); }
      }
    };
    signal.addEventListener("abort", cancel, { once: true });
    child.stdin.on("error", () => {}); // A closed pipe is handled by the close event.
    child.stdout.setEncoding("utf8").on("data", (part: string) => {
      output += part;
      if (output.length > (action === "capacity" ? 262144 : 32768)) cancel();
    });
    child.on("error", () => reject(new SkyError("transport", id)));
    child.on("close", (code) => {
      signal.removeEventListener("abort", cancel);
      if (signal.aborted) return reject(interrupted(id, signal));
      try {
        const reply = code === 0 && JSON.parse(output);
        if (reply?.version === 1) {
          if (typeof reply.error === "string" && Object.hasOwn(messages, reply.error)) {
            const stage = stages.includes(reply.stage) ? reply.stage : undefined;
            return reject(new SkyError(reply.error, id, stage, reply.unsubmitted === true && stage === "preflight"));
          }
          if (action === "capacity") {
            if (reply.status !== "capacity" || !Array.isArray(reply.jobs) ||
                reply.jobs.length !== (data as { jobs: object[] }).jobs.length ||
                !reply.jobs.every((job: Placement) => typeof job.possible === "boolean" &&
                  (job.site === null || typeof job.site === "string" && !!job.site) &&
                  (job.replay === undefined || job.replay === true) && Number.isInteger(job.rank))) {
              throw new Error();
            }
            return resolve(reply.jobs);
          }
          if (reply.status === "active") {
            return resolve({ status: "active", identity: identity(reply.identity, id) });
          }
          if (reply.status === "destroyed" || reply.status === "unknown") {
            return resolve({ status: reply.status });
          }
        }
      } catch { /* Never include malformed output in a diagnostic. */ }
      reject(new SkyError("transport", id));
    });
    child.stdin.end(JSON.stringify({ version: 1, action, ...(action === "capacity" ? {} : { id }), budgetSeconds, ...data }));
  });
}

export function createClient(config: Config): SkyPilotClient {
  const size = ({ cpus, memoryGb, scratchGb }: Resources) => ({ cpus, memoryGb, scratchGb });
  return {
    async preview(specs, signal, starting) {
      const holds = starting?.map(({ spec, sinceMs }) => ({ ...size(spec), sinceMs }));
      return request(config, "preview", "capacity", {
        jobs: specs.map(size), ...(holds?.length ? { starting: holds } : {}),
      }, signal, 45);
    },
    async plan(batch, signal) {
      const jobs = batch.map(({ spec }) => size(spec));
      return request(config, batch[0]!.id, "capacity", { jobs, leaseIds: batch.map(b => b.id) }, signal, 45);
    },
    async allocate(id, spec, prior, signal) {
      const observed = await request(config, id, "allocate", { spec, prior, maxActive: config.maxActive }, signal,
        config.launchTimeoutSeconds ?? 600);
      if (observed.status !== "active") throw new SkyError("uncertain", id);
      return observed.identity;
    },
    inspect: (id, prior, signal) => request(config, id, "inspect", { prior }, signal, 30),
    async start(id, prior, input, signal, timeoutMs = 600_000) {
      const result = await request(config, id, "start", { prior, input }, signal, Math.ceil(timeoutMs / 1000));
      if (result.status !== "active") throw new SkyError("bootstrap", id);
    },
    async destroy(id, prior, signal) {
      const result = await request(config, id, "destroy", { prior }, signal, config.destroyTimeoutSeconds ?? 180);
      if (result.status !== "destroyed") throw new SkyError("cleanup", id);
    },
  };
}
