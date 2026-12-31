import { definePluginEntry } from "openclaw/plugin-sdk/plugin-entry";
import { createClient, type Config } from "./client.js";
import { createProvider } from "./provider.js";
import { createRelayService } from "./ssh.js";

export default definePluginEntry({
  id: "skypilot",
  name: "SkyPilot",
  description: "Ephemeral Kubernetes workers through a self-hosted SkyPilot API.",
  register(api) {
    const config = api.pluginConfig as Config;
    if (config.sshConfig) {
      api.registerService(createRelayService(config.sshConfig, message => api.logger.warn(message)));
    }
    api.registerWorkerProvider(createProvider(config, createClient(config), message => api.logger.warn(message)));
  },
});
