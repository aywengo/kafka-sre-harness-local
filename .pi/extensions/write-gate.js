import { classifyShell, classifyTool } from "../../src/policy.mjs";

async function decide(decision, ctx) {
  if (decision.allow) return undefined;
  if (decision.kind === "block") return { block: true, reason: decision.reason };
  const unlocked = process.env.KAFKA_SRE_ALLOW_WRITES === "1";
  if (unlocked && ctx?.hasUI && ctx.ui?.confirm) {
    const ok = await ctx.ui.confirm("Kafka write", decision.reason);
    if (ok) return undefined;
    return { block: true, reason: "Blocked by the operator." };
  }
  return { block: true, reason: decision.reason };
}

export default function writeGate(pi) {
  pi.on("tool_call", async (event, ctx) => {
    if ((event.toolName === "bash" || event.toolName === "powershell") && typeof event.input?.command === "string") {
      return decide(classifyShell(event.input.command), ctx);
    }
    if (typeof event.toolName === "string" && event.toolName.startsWith("mcp__")) {
      return decide(classifyTool(event.toolName), ctx);
    }
    return undefined;
  });

  pi.on("user_bash", async (event, ctx) => {
    const decision = classifyShell(event.command);
    if (decision.allow) return undefined;
    if (decision.kind === "confirm" && process.env.KAFKA_SRE_ALLOW_WRITES === "1" && ctx?.hasUI) {
      const ok = await ctx.ui.confirm("Kafka write", decision.reason);
      if (ok) return undefined;
    }
    return {
      result: {
        output: decision.reason,
        exitCode: 126,
        cancelled: true,
        truncated: false,
      },
    };
  });
}
