// Copy to the lab Gateway project alongside node_modules. Observe only.
import { X509Certificate } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { GatewayClient } from "openclaw/plugin-sdk/gateway-runtime";

const state = fileURLToPath(new URL("../codex-state", import.meta.url));
if (process.env.OPENCLAW_STATE_DIR !== state) throw Error("Expected the disposable Codex profile");
const config = JSON.parse(readFileSync(state + "/openclaw.json"));
const useTLS = config.gateway.tls?.enabled === true;
const certificate = useTLS
  ? new X509Certificate(readFileSync(state + "/gateway/tls/gateway-cert.pem"))
  : undefined;
const seen = new Set();
function report(record) {
  if (seen.has(record.id)) return;
  seen.add(record.id);
  const request = record.request ?? {};
  console.log(JSON.stringify({
    id: record.id, sessionKey: request.sessionKey, host: request.host,
    nodeId: request.nodeId, pluginId: request.pluginId, kind: request.kind,
  }));
}

// Use the same isolated operator identity as the lab CLI. A separate process
// does not share the Gateway's fallback in-process approval runtime token.
const client = new GatewayClient({
  url: useTLS ? "wss://127.0.0.1:18789" : "ws://127.0.0.1:18789",
  token: config.gateway.auth.token,
  tlsFingerprint: certificate?.fingerprint256,
  clientName: "cli",
  mode: "cli",
  caps: ["approvals"],
  scopes: ["operator.admin", "operator.approvals"],
  clientDisplayName: "Disposable lab approval observer",
  onHelloOk: async () => {
    console.log("connected");
    for (const record of await client.request("exec.approval.list", {})) report(record);
    for (const record of await client.request("plugin.approval.list", {})) report(record);
  },
  onEvent: event => {
    if (["exec.approval.requested", "plugin.approval.requested"].includes(event.event)) report(event.payload);
  },
  onConnectError: error => console.error("Connection failed", error.name),
});
client.start();
const stop = () => { client.stop(); process.exit(0); };
process.on("SIGTERM", stop);
setTimeout(stop, 30 * 60_000);
