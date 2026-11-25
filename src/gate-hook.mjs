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

export async function gateToolCall({ toolName, command }, { configFile, env = process.env }) {
  const isShell = toolName === "Bash" || toolName === "bash" || toolName === "powershell";
  const isMcp = typeof toolName === "string" && toolName.startsWith("mcp__");
  if (!isShell && !isMcp) return { action: "skip", reason: "" };
  if (isShell && typeof command !== "string") return { action: "deny", reason: "The command could not be read, so it was not run." };

  const loaded = await loadEnvironments(configFile);
  if (loaded.error) return { action: "deny", reason: loaded.error };
  const decision = isShell ? enforceShell(command, loaded.environments) : enforceTool(toolName, loaded.environments);

  if (decision.allow) return { action: "allow", reason: decision.reason ?? "" };
  if (decision.kind === "block" || decision.kind === "deny") return { action: "deny", reason: decision.reason };
  // A write on an environment that asks, or one with no environment configured and
  // writes explicitly enabled, goes to the operator to confirm. Anything else is refused.
  const asks = decision.trust === "ask" || (decision.trust == null && env.KAFKA_SRE_ALLOW_WRITES === "1");
  return { action: asks ? "ask" : "deny", reason: decision.reason };
}
