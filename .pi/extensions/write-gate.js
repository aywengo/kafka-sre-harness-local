import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { enforceShell, enforceTool, listEnvironments } from "../../src/environments.mjs";
import { verifyGatedCommand } from "../../src/verifier-execution.mjs";
import { appendAction } from "../../src/memory.mjs";
import { reviewVisibleText } from "../../src/verifier-proposals.mjs";
import { freshRepairState, nextRepairStep, pendingRepairBanner, resolveMaxRetries, reviewFailureBanner, verificationRecord, verificationSummary } from "../../src/verifier-repair.mjs";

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

function assistantText(message) {
  if (!message) return "";
  if (typeof message.content === "string") return message.content;
  if (typeof message.text === "string") return message.text;
  if (!Array.isArray(message.content)) return "";
  return message.content.filter((block) => block?.type === "text" && typeof block.text === "string").map((block) => block.text).join("\n");
}

function replaceAssistantText(message, text) {
  if (typeof message.content === "string") return { ...message, content: text };
  if (!Array.isArray(message.content)) return { ...message, content: [{ type: "text", text }] };
  let used = false;
  const content = message.content.map((block) => {
    if (block?.type !== "text") return block;
    if (used) return { ...block, text: "" };
    used = true;
    return { ...block, text };
  });
  if (!used) content.unshift({ type: "text", text });
  return { ...message, content };
}

// options.now is the clock (a Date), injectable so a test never reads the wall clock.
// options.verifyExecution stubs the loopback check in tests. A real session calls
// the verifier, and anything short of a pass blocks the command.
export default function writeGate(pi, options = {}) {
  const now = () => options.now ?? new Date();
  const verify = options.verifyExecution ?? ((command) => verifyGatedCommand(command, {
    gateContext: "tool-execution",
    baseUrl: options.verifierUrl,
    timeoutMs: options.verifierTimeoutMs,
    fetchImpl: options.verifierFetch,
    readFileImpl: options.readFileImpl,
  }));
  const review = options.reviewText ?? ((text) => reviewVisibleText(text, {
    annotatePass: false,
    baseUrl: options.verifierUrl,
    timeoutMs: options.verifierTimeoutMs,
    fetchImpl: options.verifierFetch,
    readFileImpl: options.readFileImpl,
  }));

  // A reply the verifier asks to have repaired is sent back to the model as a
  // follow-up message, at most maxRetries times per operator prompt. null (a
  // refused setting) means none. The feedback texts sent and not yet seen back
  // are remembered so the user message Pi echoes for one is not mistaken for a
  // new operator prompt. Only a new operator prompt refills the budget.
  const maxRetries = resolveMaxRetries({ maxRetries: options.maxRetries });
  const memoryDir = options.memoryDir ?? path.resolve(process.env.KAFKA_SRE_MEMORY || path.join(root, "memory"));
  let repairState = freshRepairState();
  const sentFeedback = [];
  const MAX_SENT_FEEDBACK = 4;
  // The feedback text of a follow-up that was sent and not yet seen back, or
  // null. A follow-up is queued until the current run ends, so a reply that
  // arrives before its echo was written before the model saw the feedback. It
  // is reviewed and shown, but it never settles the repair.
  let awaitingEcho = null;

  // A failed write never changes what the gate decides.
  async function logRepair(record) {
    if (!record) return;
    try {
      await appendAction(memoryDir, {
        kind: "verifier-repair",
        source: "pi",
        ok: record.outcome === "repaired",
        summary: verificationSummary(record),
        verifier: record,
      });
    } catch {
      // Not written.
    }
  }

  async function withVerifier(decision, command) {
    if (decision.action !== "allow" && decision.action !== "ask") return decision;
    let result;
    try {
      result = await verify(command);
    } catch {
      return { ...decision, action: "block", reason: "Verifier verdict block. Claim status unverified. Violation codes: ksre:violation-category/verifier-failure. Rules: verifier:rule/evaluation-error. Failure mode malformed-reply." };
    }
    if (!result?.checked || result.execute) return decision;
    return { ...decision, action: "block", reason: result.reason };
  }

  pi.on("tool_call", async (event, ctx) => {
    const loaded = await loadEnvironments();
    if (loaded && !Array.isArray(loaded)) return { block: true, reason: loaded.error };
    const environments = Array.isArray(loaded) ? loaded : null;
    let decision;
    if (event.toolName === "bash" || event.toolName === "powershell") {
      // A command that is not text cannot be gated, so it is refused, as the Claude Code hook does.
      if (typeof event.input?.command !== "string") return { block: true, reason: "The command could not be read, so it was not run." };
      decision = await withVerifier(enforceShell(event.input.command, environments, { now: now() }), event.input.command);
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
    const result = await verdict(await withVerifier(enforceShell(event.command, environments, { now: now() }), event.command), ctx);
    if (result.proceed) return undefined;
    return cancelled(result.reason);
  });

  // After the assistant message is final, a command or config that did not
  // pass the verifier is rewritten so it is not shown as verified advice.
  pi.on("message_end", async (event) => {
    if (event?.message?.role === "user") {
      // Our own follow-up keeps the turn's state. Anything else is a new
      // operator prompt and starts a new budget. The text is read the same way
      // for a plain string and for a list of text parts.
      const echoed = sentFeedback.indexOf(assistantText(event.message));
      if (echoed !== -1) {
        const [seen] = sentFeedback.splice(echoed, 1);
        if (seen === awaitingEcho) awaitingEcho = null;
      } else {
        repairState = freshRepairState();
        awaitingEcho = null;
      }
      return undefined;
    }
    if (event?.message?.role !== "assistant") return undefined;
    const text = assistantText(event.message);
    if (!text) return undefined;
    // Taken before any await: a reply that began while a repair was awaiting its
    // echo was written before the model saw the follow-up, even if the echo
    // arrives while this reply is still being reviewed.
    const awaitedAtStart = awaitingEcho;
    let reviewed;
    try {
      reviewed = await review(text);
    } catch {
      if (!/```|\bkubectl\b|\bhelm\b|\boc\b|\bkafka-[a-z0-9-]+\b|apiVersion/.test(text)) return undefined;
      // One fail-closed row per turn, and none when the turn was already closed.
      if (!repairState.closed) {
        await logRepair(verificationRecord({
          maxRetries: maxRetries ?? 0,
          retries: repairState.retries,
          initialVerdict: repairState.initialVerdict ?? "none",
          finalVerdict: "none",
          outcome: "fail-closed",
        }));
      }
      repairState = { ...repairState, closed: true };
      return { message: replaceAssistantText(event.message, reviewFailureBanner()) };
    }
    if (!reviewed) return undefined;
    // A repair was sent and its echo has not been seen, so the model has not
    // answered it yet. A failing reply is still shown quarantined, and nothing
    // else happens: no record, no second repair, no state change.
    if (awaitedAtStart !== null && !repairState.closed) {
      if (reviewed.text === text) return undefined;
      return { message: replaceAssistantText(event.message, reviewed.text) };
    }
    const canSend = typeof pi.sendUserMessage === "function";
    const before = repairState;
    let step = nextRepairStep(reviewed.checks, before, maxRetries, { canSend, text });
    if (step.action === "repair") {
      // The state and the remembered feedback are updated before the call, so
      // an echo or a reply that arrives before the promise settles sees them.
      const feedbackText = step.feedback.text;
      repairState = step.state;
      sentFeedback.push(feedbackText);
      if (sentFeedback.length > MAX_SENT_FEEDBACK) sentFeedback.shift();
      awaitingEcho = feedbackText;
      try {
        const sent = pi.sendUserMessage(feedbackText, { deliverAs: "followUp" });
        if (sent && typeof sent.then === "function") await sent;
      } catch {
        if (awaitingEcho === feedbackText) awaitingEcho = null;
        const at = sentFeedback.lastIndexOf(feedbackText);
        // The follow-up was already delivered when another handler changed the
        // state or the echo took the text off the list. That handler settled
        // the turn, so no row is written and no state changes here: only this
        // message is shown quarantined.
        if (repairState !== step.state || at === -1) {
          if (reviewed.text === text) return undefined;
          return { message: replaceAssistantText(event.message, reviewed.text) };
        }
        // The text stays remembered. Pi may have delivered the follow-up, and
        // its echo must then be taken for ours, not for a new operator prompt.
        repairState = before;
        step = nextRepairStep(reviewed.checks, before, maxRetries, { canSend: false, text });
      }
    }
    if (step.action === "repair") {
      const note = `Kafka SRE verifier: repair attempt ${step.attempt} of ${maxRetries} was requested from the model.`;
      return { message: replaceAssistantText(event.message, `${reviewed.text}\n\n${note}`) };
    }
    if (repairState === before) repairState = step.state;
    if (step.action === "accept") {
      await logRepair(step.record);
      return undefined;
    }
    await logRepair(step.record);
    // The reply had nothing to check but still names the failing item, so it is
    // not shown at all: only the fixed quarantine is.
    if (step.stillNames === true) return { message: replaceAssistantText(event.message, pendingRepairBanner(step.record.initialVerdict)) };
    const refused = maxRetries === null ? "\n\nThe max retries setting was refused and must be 0, 1, or 2, so no repair was attempted." : "";
    const shown = `${reviewed.text}${refused}`;
    if (shown === text) return undefined;
    return { message: replaceAssistantText(event.message, shown) };
  });
}
