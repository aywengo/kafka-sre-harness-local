import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { enforceShell, enforceTool, listEnvironments } from "../../src/environments.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

function configFile() {
  return process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json");
}

async function loadEnvironments() {
  let text;
  try {
    text = await readFile(configFile(), "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return null;
    return { error: "Environment config could not be read." };
  }
  try {
    return listEnvironments(JSON.parse(text));
  } catch (error) {
    return { error: error.message || "Environment config is invalid." };
  }
}

async function verdict(decision, ctx) {
  if (decision.allow) return { proceed: true };
  if (decision.kind === "block" || decision.kind === "deny") {
    return { proceed: false, reason: decision.reason };
  }
  const asks = decision.trust === "ask" || (decision.trust == null && process.env.KAFKA_SRE_ALLOW_WRITES === "1");
  if (asks && ctx?.hasUI && ctx.ui?.confirm) {
    const title = decision.environment ? `Write on ${decision.environment}` : "Kafka write";
    const ok = await ctx.ui.confirm(title, decision.reason);
    if (ok) return { proceed: true };
    return { proceed: false, reason: "Blocked by the operator." };
  }
  return { proceed: false, reason: decision.reason };
}

function cancelled(reason) {
  return {
    result: {
      output: reason,
      exitCode: 126,
      cancelled: true,
      truncated: false,
    },
  };
}

export default function writeGate(pi) {
  pi.on("tool_call", async (event, ctx) => {
    const loaded = await loadEnvironments();
    if (loaded && !Array.isArray(loaded)) return { block: true, reason: loaded.error };
    const environments = Array.isArray(loaded) ? loaded : null;
    let decision;
    if ((event.toolName === "bash" || event.toolName === "powershell") && typeof event.input?.command === "string") {
      decision = enforceShell(event.input.command, environments);
    } else if (typeof event.toolName === "string" && event.toolName.startsWith("mcp__")) {
      decision = enforceTool(event.toolName, environments);
    } else {
      return undefined;
    }
    const result = await verdict(decision, ctx);
    if (result.proceed) return undefined;
    return { block: true, reason: result.reason };
  });

  pi.on("user_bash", async (event, ctx) => {
    const loaded = await loadEnvironments();
    if (loaded && !Array.isArray(loaded)) return cancelled(loaded.error);
    const environments = Array.isArray(loaded) ? loaded : null;
    const result = await verdict(enforceShell(event.command, environments), ctx);
    if (result.proceed) return undefined;
    return cancelled(result.reason);
  });
}
