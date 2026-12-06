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

// Pi's own tools (pi 1.8.0): read, bash, powershell, edit, write, grep, find and ls. These four only
// read (they are pi's own read-only set), so they run without a question.
const READ_ONLY_TOOLS = new Set(["read", "grep", "find", "ls"]);
// These two change files. Any other tool name the gate does not know is put to the operator the same
// way, so a tool added later is held, not let through.
const FILE_TOOLS = new Set(["edit", "write"]);

// An edit, a write, or a tool the gate does not know is an ask that names the tool and its target path.
function fileChange(toolName, input) {
  const named = typeof toolName === "string" && toolName !== "";
  const tool = named ? `The ${toolName} tool` : "A tool call with no name";
  const raw = typeof input?.path === "string" && input.path !== "" ? input.path : null;
  const target = raw === null ? "no path the gate could read" : JSON.stringify(raw.length > 200 ? `${raw.slice(0, 200)}...` : raw);
  const what = FILE_TOOLS.has(toolName) ? "changes a file" : "is not one the write gate knows, so it is held like a file change";
  return {
    action: "ask",
    title: named ? `Pi ${toolName}` : "Pi tool",
    reason: `${tool} ${what}. Target path: ${target}. It runs only when the operator approves it.`,
  };
}

// The decision's action is the whole answer: allow runs, ask goes to the operator
// (and is refused when there is no UI), anything else is refused with the reason.
async function verdict(decision, ctx) {
  if (decision.action === "allow") return { proceed: true };
  if (decision.action === "ask" && ctx?.hasUI && ctx.ui?.confirm) {
    const title = decision.title ?? (decision.environment ? `Write on ${decision.environment}` : "Kafka write");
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
    } else if (READ_ONLY_TOOLS.has(event.toolName)) {
      return undefined;
    } else {
      decision = fileChange(event.toolName, event.input);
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
