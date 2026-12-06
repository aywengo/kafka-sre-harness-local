#!/usr/bin/env node
// Claude Code PreToolUse hook: runs every Bash command and MCP tool call through
// the same policy as Pi's write-gate extension. Wired in .claude/settings.json.
// Reads the hook's JSON from stdin and answers with a permission decision.
// Any failure answers "deny": a hook that crashes would otherwise let the call through.
import path from "node:path";
import { fileURLToPath } from "node:url";
import { gateToolCall } from "../src/gate-hook.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function answer(permissionDecision, reason) {
  process.stdout.write(`${JSON.stringify({ hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision, permissionDecisionReason: reason } })}\n`);
}

async function readStdin() {
  let text = "";
  for await (const chunk of process.stdin) text += chunk;
  return text;
}

try {
  const event = JSON.parse(await readStdin());
  const result = await gateToolCall(
    { toolName: event.tool_name, command: event.tool_input?.command, toolInput: event.tool_input },
    { configFile: process.env.KAFKA_SRE_CONFIG || path.join(root, "config", "clusters.json") },
  );
  // "allow" says nothing, so the harness's own permission rules still apply.
  if (result.action === "deny" || result.action === "ask") answer(result.action, `Kafka SRE write gate: ${result.reason}`);
} catch (error) {
  answer("deny", `Kafka SRE write gate could not decide, so the call was refused: ${error.message}`);
}
