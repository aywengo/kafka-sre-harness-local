import { readFile } from "node:fs/promises";
import { enforceShell, enforceTool, listEnvironments } from "./environments.mjs";

// The write gate for a harness that runs a command before each tool call (Claude
// Code's PreToolUse hook). It is the same policy the Pi extension applies, with
// the same answer for the same command, and it fails closed: a config that cannot
// be read or parsed, or a call that cannot be understood, is a refusal.
//
// Returns { action: "allow" | "ask" | "deny" | "skip", reason }. "skip" is a tool
// the gate has no opinion on (a file read or edit), so the harness's own rules apply.

async function loadEnvironments(configFile) {
  let text;
  try {
    text = await readFile(configFile, "utf8");
  } catch (error) {
    if (error.code === "ENOENT") return { environments: null };
    return { error: "Environment config could not be read." };
  }
  try {
    return { environments: listEnvironments(JSON.parse(text)) };
  } catch (error) {
    return { error: error.message || "Environment config is invalid." };
  }
}

// toolInput is the tool's input for an MCP tool (its arguments are checked for
// credentials and shell fragments). now is injectable so a test never reads the clock.
export async function gateToolCall({ toolName, command, toolInput }, { configFile, now = new Date() }) {
  const isShell = toolName === "Bash" || toolName === "bash" || toolName === "powershell";
  const isMcp = typeof toolName === "string" && toolName.startsWith("mcp__");
  if (!isShell && !isMcp) return { action: "skip", reason: "" };
  if (isShell && typeof command !== "string") return { action: "deny", reason: "The command could not be read, so it was not run." };

  const loaded = await loadEnvironments(configFile);
  if (loaded.error) return { action: "deny", reason: loaded.error };
  const decision = isShell
    ? enforceShell(command, loaded.environments, { now })
    : enforceTool(toolName, loaded.environments, { now, arguments: toolInput });

  // The decision's action is the whole answer. Only an allow runs and only an ask is put to the operator.
  // decision is the gate's own word (redirect and block are told apart there), kept for the audit record.
  if (decision.action === "allow") return { action: "allow", reason: decision.reason ?? "", decision };
  if (decision.action === "ask") return { action: "ask", reason: decision.reason, decision };
  return { action: "deny", reason: decision.reason, decision };
}
