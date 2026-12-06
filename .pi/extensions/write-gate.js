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

// The decision's action is the whole answer: allow runs, ask goes to the operator
// (and is refused when there is no UI), anything else is refused with the reason.
async function verdict(decision, ctx) {
  if (decision.action === "allow") return { proceed: true };
  if (decision.action === "ask" && ctx?.hasUI && ctx.ui?.confirm) {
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

// options.now is the clock (a Date), injectable so a test never reads the wall clock.
export default function writeGate(pi, options = {}) {
  const now = () => options.now ?? new Date();

  pi.on("tool_call", async (event, ctx) => {
    const loaded = await loadEnvironments();
    if (loaded && !Array.isArray(loaded)) return { block: true, reason: loaded.error };
    const environments = Array.isArray(loaded) ? loaded : null;
    let decision;
    if (event.toolName === "bash" || event.toolName === "powershell") {
      // A command that is not text cannot be gated, so it is refused, as the Claude Code hook does.
      if (typeof event.input?.command !== "string") return { block: true, reason: "The command could not be read, so it was not run." };
      decision = enforceShell(event.input.command, environments, { now: now() });
    } else if (typeof event.toolName === "string" && event.toolName.startsWith("mcp__")) {
      decision = enforceTool(event.toolName, environments, { now: now(), arguments: event.input });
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
    const result = await verdict(enforceShell(event.command, environments, { now: now() }), ctx);
    if (result.proceed) return undefined;
    return cancelled(result.reason);
  });
}
