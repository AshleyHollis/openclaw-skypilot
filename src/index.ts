import { definePluginEntry } from "openclaw/plugin-sdk/plugin-entry";
import { createClient, type Config } from "./client.js";
import { createProvider } from "./provider.js";
import { createRelayService } from "./ssh.js";
import { createDispatchService } from "./dispatch.js";

export default definePluginEntry({
  id: "skypilot",
  name: "SkyPilot",
  description: "Ephemeral Kubernetes workers through a self-hosted SkyPilot API.",
  register(api) {
    const config = api.pluginConfig as Config;
    const client = createClient(config);
    if (config.sshConfig) {
      api.registerService(createRelayService(config.sshConfig, message => api.logger.warn(message)));
    }
    if (config.queueDirectory) api.registerService(createDispatchService(config, client));
    api.registerWorkerProvider(createProvider(config, client, message => api.logger.warn(message)));
  },
});
