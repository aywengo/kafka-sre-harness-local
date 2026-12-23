import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { createServer } from "node:net";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { NO_OPTION_EVAL_ENV } from "./option-eval-fixture.mjs";
import { fileURLToPath } from "node:url";
import writeGate from "../.pi/extensions/write-gate.js";
import { holdsCredentialFlag } from "../src/scrub.mjs";
import { hasForgedClaim, scrubClaims } from "../src/verifier-proposals.mjs";
import { holdsCredential } from "../src/verifier.mjs";
import {
  freshRepairState,
  looksOpaque,
  nextRepairStep,
  pendingRepairBanner,
  reviewFailureBanner,
  withheldRepairBanner,
} from "../src/verifier-repair.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const HOOK = path.join(root, "scripts", "claude-proposal.mjs");
const NOW = new Date("2026-12-06T08:00:00Z");

const CODE = "ksre:violation-category/invented-config-key";
const RULE = "verifier:rule/invented-config-key";
const FAKE = "FAKE-NOT-A-SECRET-123";

const TOKEN = "FAKEFAKEFAKEFAKEFAKE0123456789";
const PASSWORD_VALUE = "not-a-real-value";
const WITHHELD = (verdict) => `Verifier verdict ${verdict}. The verifier's codes and rules were withheld because they held a credential or an opaque token.`;

const BAD_CONFIG = "The topic is under replicated. Try this setting.\n\n```properties\nretention.bogus.ms=1\n```\n";
const OTHER_BAD_CONFIG = "A different try.\n\n```properties\nretention.other.ms=1\n```\n";
const GOOD_CONFIG = "The topic is under replicated. Try this setting.\n\n```properties\nretention.ms=86400000\n```\n";
const SECRET_CONFIG = `Use this.\n\n\`\`\`properties\nsasl.jaas.config=org.example.Login required username="demo" password="${FAKE}"\n\`\`\`\n`;

const violation = (code, rule) => ({ code, category: code, rule, message: "The verifier found a problem." });
const INVENTED = {
  kind: "scripted",
  verdict: "repair",
  claim: "cited",
  violations: [violation(CODE, RULE)],
  findings: [{
    subject: "retention.bogus.ms",
    name: "retention.bogus.ms",
    code: CODE,
    rule: RULE,
    pinned_version: "0.3.0",
    alternative: "retention.ms",
    redirect_target: null,
    explanation: "retention.bogus.ms is not a Kafka config key.",
  }],
};
const WITHHELD_SCRIPTS = [
  ["an opaque token in a rule", { ...INVENTED, violations: [violation(CODE, `ksre:x/${TOKEN}`)] }, TOKEN],
  ["an opaque token in a code", { ...INVENTED, violations: [violation(`ksre:violation-category/${TOKEN}`, RULE)] }, TOKEN],
  ["a credential in a rule", { ...INVENTED, violations: [violation(CODE, `ksre:x/password:${PASSWORD_VALUE}`)] }, PASSWORD_VALUE],
];
const BLOCK = { kind: "scripted", verdict: "block", claim: "observed", violations: [violation("ksre:violation-category/unsupported-claim", "verifier:rule/unsupported-claim")] };
const ESCALATE = { ...BLOCK, verdict: "escalate" };
const PASS = { kind: "pass" };

async function closedPort() {
  const server = createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function sandbox() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-repair-hooks-"));
  return {
    dir,
    memory: path.join(dir, "memory"),
    state: path.join(dir, "state"),
    cleanup: () => rm(dir, { recursive: true, force: true }),
  };
}

// One scripted verifier and one temp directory for the length of a callback.
async function withScenario(script, body) {
  const box = await sandbox();
  const fixture = await startFixture(script);
  try {
    return await body({ box, fixture });
  } finally {
    await fixture.close();
    await box.cleanup();
  }
}

async function readRows(memory) {
  let months;
  try {
    months = (await readdir(path.join(memory, "actions"))).filter((name) => /^\d{4}-\d{2}$/.test(name));
  } catch {
    return [];
  }
  const rows = [];
  for (const month of months.sort()) {
    const text = await readFile(path.join(memory, "actions", month, "log.jsonl"), "utf8");
    rows.push(...text.split("\n").filter(Boolean).map((line) => JSON.parse(line)));
  }
  return rows;
}

// The Stop hook as a child, because the fixture lives in this process.
function stop(box, event, { url, timeoutMs = 3000, env = {}, state = box.state, execArgv = [] } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [...execArgv, HOOK], {
      env: {
        PATH: process.env.PATH,
        ...NO_OPTION_EVAL_ENV,
        KAFKA_SRE_VERIFIER_URL: url,
        KAFKA_SRE_VERIFIER_TIMEOUT_MS: String(timeoutMs),
        KAFKA_SRE_MEMORY: box.memory,
        KAFKA_SRE_REPAIR_STATE: state,
        ...env,
      },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`stop hook hung\n${stderr}`));
    }, timeoutMs + 6000);
    child.on("exit", (status) => {
      clearTimeout(timer);
      let block = null;
      if (stdout.trim()) block = JSON.parse(stdout);
      resolve({ status, stdout, stderr, block, reason: block?.reason ?? "" });
    });
    child.stdin.end(JSON.stringify(event));
  });
}

const isRepair = (run, attempt, max) => run.reason.startsWith(`Kafka SRE verifier: repair attempt ${attempt} of ${max}.`);
const isFailClosed = (run) => run.block?.decision === "block"
  && run.reason.includes("is not verified advice. Restate it with this quarantine and do not call it verified.")
  && run.reason.includes("Unverified (claim status).")
  && run.reason.includes("Required read-only check:")
  && !/repair attempt \d of \d/.test(run.reason);
const rowShape = (row) => row.verifier;
const STILL_NAMES = "Kafka SRE verifier: the corrected reply still names an item the verifier did not pass, and nothing in it could be checked again, so it is not verified advice. Remove it, or restate it under this quarantine and do not call it verified.";
const isStillNames = (run, initial = "repair") => run.block?.decision === "block" && run.reason === `${STILL_NAMES}\n\n${pendingRepairBanner(initial)}`;

describe("nextRepairStep", () => {
  const plain = {
    kind: "config",
    verdict: "repair",
    failureMode: null,
    quarantined: false,
    rules: [RULE],
    codes: [CODE],
    findings: [{ code: CODE, rule: RULE, name: "retention.bogus.ms", alternative: "retention.ms", redirect_target: null }],
  };
  const pass = { kind: "config", verdict: "pass", findings: [] };
  const open = (retries, initialVerdict = "repair", names = ["retention.bogus.ms"]) => ({ retries, initialVerdict, closed: false, names });

  test("freshRepairState is a new open state each time", () => {
    assert.deepEqual(freshRepairState(), { retries: 0, initialVerdict: null, closed: false, names: [] });
    assert.notEqual(freshRepairState(), freshRepairState());
  });

  test("accept: no checks, or every check passing, leaves a fresh state fresh", () => {
    for (const checks of [[], [pass], [pass, pass]]) {
      const step = nextRepairStep(checks, freshRepairState(), 1);
      assert.deepEqual(step, { action: "accept", state: freshRepairState(), record: null });
    }
  });

  test("accept after a repair carries a repaired record, unless the turn was closed", () => {
    const step = nextRepairStep([pass], open(1), 2);
    assert.equal(step.action, "accept");
    assert.deepEqual(step.state, { retries: 1, initialVerdict: null, closed: false, names: [] });
    assert.deepEqual(step.record, { maxRetries: 2, retries: 1, initialVerdict: "repair", finalVerdict: "pass", outcome: "repaired", timeoutMs: null });
    const closed = nextRepairStep([pass], { retries: 1, initialVerdict: "repair", closed: true, names: [] }, 2);
    assert.equal(closed.action, "accept");
    assert.equal(closed.record, null);
    assert.deepEqual(closed.state, { retries: 1, initialVerdict: null, closed: true, names: [] });
    // A refused setting is written as zero.
    assert.equal(nextRepairStep([pass], open(1), null).record.maxRetries, 0);
  });

  test("accept keeps retries and closed, and clears only the pending repair marker", () => {
    for (const closed of [false, true]) {
      const step = nextRepairStep([pass], { retries: 2, initialVerdict: "escalate", closed, names: ["retention.bogus.ms"] }, 2);
      assert.equal(step.action, "accept");
      assert.deepEqual(step.state, { retries: 2, initialVerdict: null, closed, names: [] });
    }
    // A second accept in a row has no pending repair, so it records nothing.
    const again = nextRepairStep([pass], { retries: 1, initialVerdict: null, closed: false, names: [] }, 1);
    assert.equal(again.record, null);
    assert.deepEqual(again.state, { retries: 1, initialVerdict: null, closed: false, names: [] });
  });

  test("a pending repair answered with nothing to check is withdrawn, or fails closed when it still names the item", () => {
    const names = ["retention.bogus.ms"];
    // Nothing to check and nothing named: withdrawn, never repaired.
    for (const text of ["", "Broker 0 is crash looping.", "Leave the retention setting alone.", "Leave it. This is not verified advice."]) {
      const step = nextRepairStep([], open(1), 1, { text });
      assert.equal(step.action, "accept", text);
      assert.deepEqual(step.state, { retries: 1, initialVerdict: null, closed: false, names: [] }, text);
      assert.deepEqual(step.record, { maxRetries: 1, retries: 1, initialVerdict: "repair", finalVerdict: "none", outcome: "withdrawn", timeoutMs: null }, text);
    }
    assert.equal(nextRepairStep([], open(1), 1).record.outcome, "withdrawn", "no text at all");
    // Nothing to check and the item still named: fail-closed, whatever else the text says.
    for (const text of ["retention.bogus.ms=1\n", "Set retention.bogus.ms to 1 on the topic.", "Set retention.bogus.ms to 1. This is not verified advice.", "Unverified (claim status). This is not verified advice.\n\nretention.bogus.ms=1"]) {
      const step = nextRepairStep([], open(1, "escalate", names), 2, { text });
      assert.equal(step.action, "fail-closed", text);
      assert.equal(step.stillNames, true, text);
      assert.deepEqual(step.state, { retries: 1, initialVerdict: "escalate", closed: true, names }, text);
      assert.deepEqual(step.record, { maxRetries: 2, retries: 1, initialVerdict: "escalate", finalVerdict: "escalate", outcome: "fail-closed", timeoutMs: null }, text);
    }
    // No names kept: nothing to match, so it is withdrawn.
    assert.equal(nextRepairStep([], open(1, "repair", []), 1, { text: "retention.bogus.ms=1" }).record.outcome, "withdrawn");
    // A passing check is repaired even when the prose mentions the old name.
    const passed = nextRepairStep([pass], open(1), 1, { text: "Not retention.bogus.ms any more.\n```\nretention.ms=1\n```" });
    assert.equal(passed.action, "accept");
    assert.equal(passed.record.outcome, "repaired");
    assert.equal("stillNames" in passed, false);
    // No pending repair: nothing changes, whatever the text says.
    for (const state of [freshRepairState(), { retries: 1, initialVerdict: null, closed: false, names }, { retries: 1, initialVerdict: "repair", closed: true, names }, { retries: 0, initialVerdict: "repair", closed: false, names }]) {
      const step = nextRepairStep([], state, 1, { text: "retention.bogus.ms=1" });
      assert.equal(step.action, "accept", JSON.stringify(state));
      assert.equal(step.record, null, JSON.stringify(state));
      assert.equal("stillNames" in step, false);
    }
    // A failing check is still a failing check.
    assert.equal(nextRepairStep([plain], open(1), 1, { text: "retention.bogus.ms" }).action, "fail-closed");
    assert.equal("stillNames" in nextRepairStep([plain], open(1), 1, { text: "retention.bogus.ms" }), false);
  });

  test("a second failing reply after a repaired one in the same turn gets no retry when the budget is used", () => {
    const first = nextRepairStep([plain], freshRepairState(), 1);
    assert.equal(first.action, "repair");
    const accepted = nextRepairStep([pass], first.state, 1);
    assert.equal(accepted.action, "accept");
    assert.equal(accepted.record.outcome, "repaired");
    const second = nextRepairStep([plain], accepted.state, 1);
    assert.equal(second.action, "fail-closed");
    assert.deepEqual(second.record, { maxRetries: 1, retries: 1, initialVerdict: "repair", finalVerdict: "repair", outcome: "fail-closed", timeoutMs: null });
    assert.deepEqual(second.state, { retries: 1, initialVerdict: "repair", closed: true, names: [] });
    // A closed turn stays closed after a passing reply.
    const after = nextRepairStep([pass], second.state, 1);
    assert.deepEqual(after.state, { retries: 1, initialVerdict: null, closed: true, names: [] });
    assert.equal(nextRepairStep([plain], after.state, 2).action, "fail-closed");
    // However the replies alternate, a budget of 2 yields at most 2 repairs.
    let state = freshRepairState();
    let repairs = 0;
    for (let i = 0; i < 10; i += 1) {
      const step = nextRepairStep(i % 2 === 0 ? [plain] : [pass], state, 2);
      if (step.action === "repair") repairs += 1;
      state = step.state;
    }
    assert.equal(repairs, 2);
  });

  test("repair: the first failing reply of a turn asks once and counts it", () => {
    const state = freshRepairState();
    const step = nextRepairStep([pass, plain], state, 1);
    assert.equal(step.action, "repair");
    assert.equal(step.attempt, 1);
    assert.deepEqual(step.state, { retries: 1, initialVerdict: "repair", closed: false, names: ["retention.bogus.ms"] });
    assert.match(step.feedback.text, /repair attempt 1 of 1/);
    assert.ok(step.feedback.text.includes(CODE));
    assert.equal("record" in step, false);
    assert.deepEqual(state, freshRepairState(), "the state handed in is not changed");
  });

  test("repair: a second attempt keeps the first verdict and stops at the budget", () => {
    const second = nextRepairStep([plain], open(1, "escalate"), 2);
    assert.equal(second.action, "repair");
    assert.equal(second.attempt, 2);
    assert.deepEqual(second.state, { retries: 2, initialVerdict: "escalate", closed: false, names: ["retention.bogus.ms"] });
    assert.match(second.feedback.text, /repair attempt 2 of 2/);
    const spent = nextRepairStep([plain], open(2), 2);
    assert.equal(spent.action, "fail-closed");
    assert.deepEqual(spent.record, { maxRetries: 2, retries: 2, initialVerdict: "repair", finalVerdict: "repair", outcome: "fail-closed", timeoutMs: null });
    assert.deepEqual(spent.state, { retries: 2, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });
  });

  test("repair: names are kept across attempts, distinct, oldest first, cut at 16", () => {
    const other = { ...plain, findings: [{ code: CODE, rule: RULE, name: "retention.other.ms", alternative: null, redirect_target: null }] };
    const second = nextRepairStep([other], open(1), 2);
    assert.equal(second.action, "repair");
    assert.deepEqual(second.state.names, ["retention.bogus.ms", "retention.other.ms"]);
    // A name already kept is not added again.
    const same = nextRepairStep([plain, other], open(1), 2);
    assert.deepEqual(same.state.names, ["retention.bogus.ms", "retention.other.ms"]);
    // The first answer's name still counts after the second failed on another name.
    const third = nextRepairStep([], second.state, 2, { text: "Set retention.bogus.ms to 1 on the topic." });
    assert.equal(third.action, "fail-closed");
    assert.equal(third.stillNames, true);
    assert.deepEqual(third.record, { maxRetries: 2, retries: 2, initialVerdict: "repair", finalVerdict: "repair", outcome: "fail-closed", timeoutMs: null });
    assert.deepEqual(third.state, { retries: 2, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms", "retention.other.ms"] });
    // A reply that names neither is withdrawn.
    assert.equal(nextRepairStep([], second.state, 2, { text: "Leave it alone." }).record.outcome, "withdrawn");
    // The list never grows past 16, and the oldest names stay.
    const full = Array.from({ length: 16 }, (_, i) => `retention.k${i}.ms`);
    const capped = nextRepairStep([other], open(1, "repair", full), 2);
    assert.equal(capped.action, "repair");
    assert.deepEqual(capped.state.names, full);
    const room = nextRepairStep([other], open(1, "repair", full.slice(0, 15)), 2);
    assert.deepEqual(room.state.names, [...full.slice(0, 15), "retention.other.ms"]);
  });

  test("fail-closed: a hard failure, a timeout and a quarantined check are never retried", () => {
    for (const [label, check, verdict] of [
      ["block", { ...plain, verdict: "block" }, "block"],
      ["escalate", { ...plain, verdict: "escalate" }, "escalate"],
      ["timeout", { ...plain, failureMode: "timeout" }, "repair"],
      ["quarantined", { ...plain, quarantined: true }, "repair"],
      ["mixed", plain, "block"],
    ]) {
      const checks = label === "mixed" ? [plain, { ...plain, verdict: "block" }] : [check];
      const step = nextRepairStep(checks, freshRepairState(), 2);
      assert.equal(step.action, "fail-closed", label);
      assert.deepEqual(step.record, { maxRetries: 2, retries: 0, initialVerdict: verdict, finalVerdict: verdict, outcome: "fail-closed", timeoutMs: null }, label);
      assert.deepEqual(step.state, { retries: 0, initialVerdict: verdict, closed: true, names: [] }, label);
    }
  });

  test("fail-closed: when the hook cannot send a retry, there is none", () => {
    const step = nextRepairStep([plain], freshRepairState(), 2, { canSend: false });
    assert.equal(step.action, "fail-closed");
    assert.equal(step.record.retries, 0);
    assert.equal(step.record.maxRetries, 2);
    assert.equal(nextRepairStep([plain], freshRepairState(), 2, { canSend: true }).action, "repair");
    assert.equal(nextRepairStep([plain], freshRepairState(), 2).action, "repair");
  });

  test("an invalid setting is zero retries", () => {
    for (const bad of [null, 3, -1, 1.5, "1", undefined]) {
      const step = nextRepairStep([plain], freshRepairState(), bad);
      assert.equal(step.action, "fail-closed", String(bad));
      assert.equal(step.record.maxRetries, 0, String(bad));
      assert.equal(step.record.retries, 0, String(bad));
    }
    assert.equal(nextRepairStep([plain], freshRepairState(), 0).action, "fail-closed");
    assert.equal(nextRepairStep([plain], freshRepairState(), 0).record.maxRetries, 0);
  });

  test("a closed turn stays closed and is logged once", () => {
    const first = nextRepairStep([plain], open(1), 1);
    assert.equal(first.action, "fail-closed");
    assert.notEqual(first.record, null);
    assert.equal(first.state.closed, true);
    // Even a retryable failure with budget left cannot earn a retry once closed.
    const later = nextRepairStep([plain], { retries: 0, initialVerdict: null, closed: true, names: [] }, 2);
    assert.equal(later.action, "fail-closed");
    assert.equal(later.record, null);
    assert.deepEqual(later.state, { retries: 0, initialVerdict: "repair", closed: true, names: [] });
    const again = nextRepairStep([plain], later.state, 2);
    assert.equal(again.action, "fail-closed");
    assert.equal(again.record, null);
    assert.equal(again.state.closed, true);
  });

  test("feedback that cannot be built fails closed", () => {
    const bearer = { ...plain, findings: [{ code: CODE, rule: RULE, name: "retention.ms", alternative: "Bearer abcdefghijklmnopqrst", redirect_target: null }] };
    const step = nextRepairStep([bearer], freshRepairState(), 1);
    assert.equal(step.action, "fail-closed");
    assert.equal(JSON.stringify(step).includes("abcdefghijklmnopqrst"), false);
  });

  test("the review-failure banner is the fixed sentence", () => {
    assert.equal(
      reviewFailureBanner(),
      "Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict repair. Claim status unverified. Quarantined. Violation codes: ksre:violation-category/verifier-failure. Rules: verifier:rule/evaluation-error. Failure mode malformed-reply. Required read-only check: Confirm the verifier answers on loopback, then check this block again. This is not verified advice.",
    );
  });
});

describe("Claude Code Stop hook repair", () => {
  test("(a) an invented key gets one repair block, and the corrected reply passes and is logged", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-a", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.equal(first.status, 0, first.stderr);
      assert.equal(first.block.decision, "block");
      assert.ok(isRepair(first, 1, 1), first.reason);
      for (const needed of [CODE, RULE, '"name":"retention.bogus.ms"', '"alternative":"retention.ms"']) assert.ok(first.reason.includes(needed), needed);
      assert.match(first.reason, /Answer again with the block corrected from the findings below, or left out\./);
      assert.match(first.reason, /Verifier verdict repair\. Claim status cited\./);
      assert.ok(first.reason.length <= 8000);
      const files = await readdir(box.state);
      assert.equal(files.length, 1);
      assert.match(files[0], /^[0-9a-f]{32}\.json$/);
      assert.deepEqual(JSON.parse(await readFile(path.join(box.state, files[0]), "utf8")), { retries: 1, initialVerdict: "repair", closed: false, names: ["retention.bogus.ms"] });
      assert.deepEqual(await readRows(box.memory), [], "nothing is logged until the turn ends");

      const second = await stop(box, { session_id: "session-a", stop_hook_active: true, last_assistant_message: GOOD_CONFIG }, { url: fixture.url });
      assert.equal(second.status, 0, second.stderr);
      assert.equal(second.stdout, "");
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].kind, "verifier-repair");
      assert.equal(rows[0].source, "claude-code");
      assert.equal(rows[0].ok, true);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
      assert.equal(rows[0].summary, "verifier initial repair final pass retries 1 of 1 outcome repaired");
      assert.equal(JSON.stringify(rows).includes("retention"), false, "nothing from the reply is logged");
      assert.deepEqual(await readdir(box.state), [], "the state file is removed once the turn is accepted");
    });
  });

  test("(b) a reply that stays invalid fails closed, stays closed, and is logged once", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const event = { session_id: "session-b", stop_hook_active: true };
      const first = await stop(box, { session_id: "session-b", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);

      const second = await stop(box, { ...event, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.equal(second.status, 0, second.stderr);
      assert.ok(isFailClosed(second), second.reason);
      assert.match(second.reason, /Verifier reason: Verifier verdict repair\. Claim status cited\./);
      assert.equal(second.reason.includes("repair attempt"), false);
      assert.equal((await readRows(box.memory)).length, 1);

      const third = await stop(box, { ...event, last_assistant_message: OTHER_BAD_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(third), third.reason);
      assert.equal((await readRows(box.memory)).length, 1, "a closed turn is not logged twice");

      const restated = second.reason.slice(second.reason.indexOf("\n\n") + 2);
      assert.match(restated, /This is not verified advice\./);
      const fourth = await stop(box, { ...event, last_assistant_message: restated }, { url: fixture.url });
      assert.equal(fourth.status, 0, fourth.stderr);
      assert.equal(fourth.stdout, "");

      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].ok, false);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
  });

  for (const [label, script, verdict] of [["a block", BLOCK, "block"], ["an escalate", ESCALATE, "escalate"]]) {
    test(`(c) ${label} is never repaired`, { timeout: 30000 }, async () => {
      await withScenario(script, async ({ box, fixture }) => {
        const run = await stop(box, { session_id: "session-c", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isFailClosed(run), run.reason);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: verdict, final: verdict, outcome: "fail-closed" });
      });
    });
  }

  test("(c) a credential is never sent, repaired, printed, stored or logged", { timeout: 30000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-secret", last_assistant_message: SECRET_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(run), run.reason);
      assert.equal(run.stdout.includes(FAKE), false);
      assert.equal(fixture.requests.length, 0);
      assert.equal(JSON.stringify(fixture.requests).includes(FAKE), false);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: "block", final: "block", outcome: "fail-closed" });
      assert.equal(JSON.stringify(rows).includes(FAKE), false);
      for (const name of await readdir(box.state)) {
        assert.equal((await readFile(path.join(box.state, name), "utf8")).includes(FAKE), false);
      }
    });
  });

  test("(d) a verifier that times out, or is not there, fails closed at once", { timeout: 30000 }, async () => {
    await withScenario({ hang: true }, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-d", last_assistant_message: BAD_CONFIG }, { url: fixture.url, timeoutMs: 100 });
      assert.ok(isFailClosed(run), run.reason);
      assert.match(run.reason, /Failure mode timeout\./);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rowShape(rows[0]).retries, 0);
      assert.equal(rowShape(rows[0]).outcome, "fail-closed");
    });
    const box = await sandbox();
    try {
      const port = await closedPort();
      const run = await stop(box, { session_id: "session-down", last_assistant_message: BAD_CONFIG }, { url: `http://127.0.0.1:${port}`, timeoutMs: 500 });
      assert.ok(isFailClosed(run), run.reason);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rowShape(rows[0]).retries, 0);
    } finally {
      await box.cleanup();
    }
  });

  test("(e) no session, an unwritable state directory, and a missing state file all fail closed with no retry", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      for (const sessionId of [undefined, "", 7, null]) {
        const event = { last_assistant_message: BAD_CONFIG };
        if (sessionId !== undefined) event.session_id = sessionId;
        const run = await stop(box, event, { url: fixture.url });
        assert.ok(isFailClosed(run), String(sessionId));
      }
      assert.equal((await readRows(box.memory)).length, 4);
      assert.equal((await readRows(box.memory)).every((row) => rowShape(row).retries === 0), true);
      await assert.rejects(() => readdir(box.state), { code: "ENOENT" }, "no state is kept without a session");
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const blocker = path.join(box.dir, "blocker");
      await writeFile(blocker, "a regular file", "utf8");
      const run = await stop(box, { session_id: "session-e", last_assistant_message: BAD_CONFIG }, { url: fixture.url, state: path.join(blocker, "state") });
      assert.ok(isFailClosed(run), run.reason);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-lost", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(run), run.reason);
      assert.deepEqual(await readRows(box.memory), [], "a turn that was already closed is not logged again");
      // A state file that is not valid is the same.
      const first = await stop(box, { session_id: "session-bad", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1));
      const [name] = await readdir(box.state);
      await writeFile(path.join(box.state, name), "{ not json", "utf8");
      const damaged = await stop(box, { session_id: "session-bad", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(damaged), damaged.reason);
      await writeFile(path.join(box.state, name), JSON.stringify({ retries: 0, initialVerdict: "weird", closed: false, names: [] }), "utf8");
      const odd = await stop(box, { session_id: "session-bad", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(odd), odd.reason);
    });
  });

  test("(e) a state file whose names are missing or malformed is a closed turn", { timeout: 30000 }, async () => {
    const bad = [undefined, "retention.bogus.ms", [7], ["a b"], ["ab"], ["x".repeat(121)], Array.from({ length: 17 }, (_, i) => `retention.k${i}.ms`), [`retention.${"0123456789abcdef".repeat(3)}.ms`]];
    for (const names of bad) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-names", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const [name] = await readdir(box.state);
        const kept = { retries: 1, initialVerdict: "repair", closed: false };
        if (names !== undefined) kept.names = names;
        await writeFile(path.join(box.state, name), JSON.stringify(kept), "utf8");
        const second = await stop(box, { session_id: "session-names", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isFailClosed(second), `${JSON.stringify(names)}: ${second.reason}`);
        assert.deepEqual(await readRows(box.memory), [], "a closed turn is not logged");
      });
    }
    // A well-formed list is kept as it was.
    await withScenario(INVENTED, async ({ box, fixture }) => {
      await stop(box, { session_id: "session-names", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      const [name] = await readdir(box.state);
      await writeFile(path.join(box.state, name), JSON.stringify({ retries: 1, initialVerdict: "repair", closed: false, names: ["--made-up-flag", "retention.bogus.ms"] }), "utf8");
      const second = await stop(box, { session_id: "session-names", stop_hook_active: true, last_assistant_message: "Use --made-up-flag instead." }, { url: fixture.url });
      assert.ok(second.reason.startsWith(STILL_NAMES), second.reason);
    });
  });

  test("(f) the budget comes from KAFKA_SRE_VERIFIER_MAX_RETRIES", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const env = { KAFKA_SRE_VERIFIER_MAX_RETRIES: "2" };
      const options = { url: fixture.url, env };
      const one = await stop(box, { session_id: "session-f", last_assistant_message: BAD_CONFIG }, options);
      assert.ok(isRepair(one, 1, 2), one.reason);
      const two = await stop(box, { session_id: "session-f", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, options);
      assert.ok(isRepair(two, 2, 2), two.reason);
      assert.match(two.reason, /repair attempt 2 of 2\./);
      const three = await stop(box, { session_id: "session-f", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, options);
      assert.ok(isFailClosed(three), three.reason);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 2, maxRetries: 2, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-zero", last_assistant_message: BAD_CONFIG }, { url: fixture.url, env: { KAFKA_SRE_VERIFIER_MAX_RETRIES: "0" } });
      assert.ok(isFailClosed(run), run.reason);
      assert.deepEqual(rowShape((await readRows(box.memory))[0]), { retries: 0, maxRetries: 0, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-seven", last_assistant_message: BAD_CONFIG }, { url: fixture.url, env: { KAFKA_SRE_VERIFIER_MAX_RETRIES: "7" } });
      assert.ok(isFailClosed(run), run.reason);
      assert.match(run.reason, /KAFKA_SRE_VERIFIER_MAX_RETRIES setting was refused and must be 0, 1, or 2/);
      assert.deepEqual(rowShape((await readRows(box.memory))[0]), { retries: 0, maxRetries: 0, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
  });

  test("(g) a new turn after a closed turn gets a fresh budget", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const options = { url: fixture.url };
      assert.ok(isRepair(await stop(box, { session_id: "session-g", last_assistant_message: BAD_CONFIG }, options), 1, 1));
      assert.ok(isFailClosed(await stop(box, { session_id: "session-g", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, options)));
      const next = await stop(box, { session_id: "session-g", stop_hook_active: false, last_assistant_message: BAD_CONFIG }, options);
      assert.ok(isRepair(next, 1, 1), next.reason);
      const absent = await stop(box, { session_id: "session-g", last_assistant_message: OTHER_BAD_CONFIG }, options);
      assert.ok(isRepair(absent, 1, 1), absent.reason);
    });
  });

  test("a thrown error still blocks with the fixed sentence, and a pass or an empty reply is let through", { timeout: 30000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      // A parsed event whose review throws knows its turn, so it writes one row.
      // The preload takes Buffer away from user code, and the verifier client
      // measures its request body with it, outside any catch.
      const boom = path.join(box.dir, "boom.mjs");
      await writeFile(boom, "globalThis.Buffer = undefined;\n", "utf8");
      const thrown = await stop(box, { session_id: "session-boom", last_assistant_message: BAD_CONFIG }, { url: fixture.url, execArgv: ["--import", boom] });
      assert.equal(thrown.status, 0, thrown.stderr);
      assert.deepEqual(thrown.block, { decision: "block", reason: reviewFailureBanner() });
      const thrownRows = await readRows(box.memory);
      assert.equal(thrownRows.length, 1);
      assert.deepEqual(rowShape(thrownRows[0]), { retries: 0, maxRetries: 1, initial: "none", final: "none", outcome: "fail-closed" });
      assert.equal(thrownRows[0].source, "claude-code");
      assert.equal(thrownRows[0].ok, false);
      assert.equal(JSON.stringify(thrownRows).includes("retention"), false);

      // Stdin that cannot be parsed has no turn: the same banner, and no row.
      const broken = await new Promise((resolve) => {
        const child = spawn(process.execPath, [HOOK], {
          env: { PATH: process.env.PATH, ...NO_OPTION_EVAL_ENV, KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_MEMORY: box.memory, KAFKA_SRE_REPAIR_STATE: box.state },
          stdio: ["pipe", "pipe", "pipe"],
        });
        let stdout = "";
        child.stdout.on("data", (chunk) => { stdout += chunk; });
        child.on("exit", (status) => resolve({ status, stdout }));
        child.stdin.end("{ not json");
      });
      assert.equal(broken.status, 0);
      assert.deepEqual(JSON.parse(broken.stdout), { decision: "block", reason: reviewFailureBanner() });
      const passed = await stop(box, { session_id: "session-pass", last_assistant_message: GOOD_CONFIG }, { url: fixture.url });
      assert.equal(passed.stdout, "");
      const empty = await stop(box, { session_id: "session-pass", last_assistant_message: "" }, { url: fixture.url });
      assert.equal(empty.stdout, "");
      // Only the parsed event that threw settled a turn, so it is still the only row.
      assert.equal((await readRows(box.memory)).length, 1);
    });
  });

  // The BANNER below is what the model may write back under a quarantine. A
  // reply under it is judged by what the verifier can check in it, not by the
  // banner: a fenced block is checked again, and a reply with nothing to check
  // is withdrawn, or fails closed when it still names the failing item.
  const BANNER = "Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict repair. Claim status cited. Required read-only check: Describe the current config. This is not verified advice.";
  const underBanner = (_reason, line) => `${BANNER}\n\n\`\`\`properties\n${line}\n\`\`\`\n`;

  test("(h) the repair block tells the model not to repeat the banner or the failing block", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-h", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);
      assert.match(first.reason, /Do not repeat the banner or the failing block in the corrected reply\./);
      for (const needed of [CODE, RULE, "Verifier verdict repair", "Claim status cited"]) assert.ok(first.reason.includes(needed), needed);
    });
  });

  test("(j) the repair block carries no part of the reply", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-j", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);
      for (const needed of [CODE, RULE]) assert.ok(first.reason.includes(needed), needed);
      assert.equal(first.reason.includes("retention.bogus.ms=1"), false, "not the failing block");
      assert.equal(first.reason.includes("This is not verified advice."), false, "not the banner sentence");
      assert.equal(first.reason.includes("Unverified (claim status)"), false);
      assert.equal(first.reason.includes("The topic is under replicated"), false, "nothing of the reply");
    });
  });

  // A bare key=value line is extracted, so it is checked again like a fenced block.
  const KEY_ON_A_BARE_LINE = [
    ["a bare unfenced line", `${BANNER}\n\nretention.bogus.ms=1\n`],
    ["a bare unfenced line with no banner", "retention.bogus.ms=1\n"],
  ];
  for (const [label, reply] of KEY_ON_A_BARE_LINE) {
    test(`(k) a pending repair answered with the same invalid key as ${label} is checked again and fails closed`, { timeout: 30000 }, async () => {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-kb", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const second = await stop(box, { session_id: "session-kb", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.ok(isFailClosed(second), second.reason);
        assert.equal(fixture.requests.length, 2, "the bare line was sent to the verifier");
        assert.deepEqual(fixture.requests[1].body.config, { "retention.bogus.ms": "1" });
        for (const needed of [CODE, RULE]) assert.ok(second.reason.includes(needed), needed);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
        assert.equal(rows.some((row) => row.verifier.outcome === "repaired"), false);
      });
    });
  }

  const KEY_ELSEWHERE = [
    ["the key named in running prose", "Set retention.bogus.ms to 1 on the topic."],
    ["the key named in running prose with the banner sentence", "Set retention.bogus.ms to 1 on the topic. This is not verified advice."],
  ];
  for (const [label, reply] of KEY_ELSEWHERE) {
    test(`(k) a pending repair answered with the same invalid key as ${label} is fail-closed, not repaired`, { timeout: 30000 }, async () => {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-k", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const second = await stop(box, { session_id: "session-k", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.ok(isStillNames(second), second.reason);
        assert.equal(fixture.requests.length, 1, "nothing in the reply could be checked again");
        for (const echoed of ["retention.bogus.ms", "Set retention", "topic."]) assert.equal(second.reason.includes(echoed), false, echoed);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
        assert.equal(rows.some((row) => row.verifier.outcome === "repaired"), false);
        const [name] = await readdir(box.state);
        assert.deepEqual(JSON.parse(await readFile(path.join(box.state, name), "utf8")), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });

        // The turn is closed: another try is the plain quarantine, and no second row.
        const third = await stop(box, { session_id: "session-k", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isFailClosed(third), third.reason);
        assert.equal((await readRows(box.memory)).length, 1, "the turn is closed and logged once");
        // Restating the fixed quarantine ends the turn.
        const fourth = await stop(box, { session_id: "session-k", stop_hook_active: true, last_assistant_message: `${pendingRepairBanner("repair")}\n` }, { url: fixture.url });
        assert.equal(fourth.status, 0, fourth.stderr);
        assert.equal(fourth.stdout, "");
        assert.equal((await readRows(box.memory)).length, 1);
      });
    });
  }

  test("(k) the fixed quarantine names the verdict the turn began with", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      await stop(box, { session_id: "session-kv", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      const [name] = await readdir(box.state);
      await writeFile(path.join(box.state, name), JSON.stringify({ retries: 1, initialVerdict: "escalate", closed: false, names: ["retention.bogus.ms"] }), "utf8");
      const second = await stop(box, { session_id: "session-kv", stop_hook_active: true, last_assistant_message: "Set retention.bogus.ms to 1 on the topic." }, { url: fixture.url });
      assert.ok(isStillNames(second, "escalate"), second.reason);
      assert.deepEqual(rowShape((await readRows(box.memory))[0]), { retries: 1, maxRetries: 1, initial: "escalate", final: "escalate", outcome: "fail-closed" });
    });
  });

  test("(l) a pending repair answered with prose that names nothing is withdrawn, never repaired", { timeout: 30000 }, async () => {
    for (const reply of ["Leave the retention setting at its default.", "Leave the retention setting at its default. This is not verified advice.", `${BANNER}\n\nBroker 0 is crash looping.\n`]) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-l", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const second = await stop(box, { session_id: "session-l", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.equal(second.stdout, "", reply);
        assert.equal(fixture.requests.length, 1, "nothing was left to check");
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "none", outcome: "withdrawn" });
        assert.equal(rows[0].summary, "verifier initial repair final none retries 1 of 1 outcome withdrawn");
        assert.deepEqual(await readdir(box.state), []);
      });
    }
  });

  test("(l) a corrected fenced block that passes is repaired even when prose beside it mentions the old name", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      await stop(box, { session_id: "session-lp", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      const reply = "Do not use retention.bogus.ms. Use this setting.\n\n```properties\nretention.ms=86400000\n```\n";
      const second = await stop(box, { session_id: "session-lp", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
      assert.equal(second.stdout, "");
      assert.equal(fixture.requests.length, 2);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].ok, true);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
    });
  });

  test("(m) an empty continuation while a repair is pending is let through and logged once as fail-closed", { timeout: 30000 }, async () => {
    for (const empty of [{ last_assistant_message: "" }, {}, { message: "" }]) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-m", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const second = await stop(box, { session_id: "session-m", stop_hook_active: true, ...empty }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.equal(second.stdout, "");
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
        const [name] = await readdir(box.state);
        assert.deepEqual(JSON.parse(await readFile(path.join(box.state, name), "utf8")), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });
        // A later empty continuation does not log a second row.
        const third = await stop(box, { session_id: "session-m", stop_hook_active: true, ...empty }, { url: fixture.url });
        assert.equal(third.stdout, "");
        assert.equal((await readRows(box.memory)).length, 1);
      });
    }
    // With no pending repair an empty reply writes nothing and keeps no state.
    await withScenario(PASS, async ({ box, fixture }) => {
      for (const event of [{ session_id: "session-m2", last_assistant_message: "" }, { session_id: "session-m2", stop_hook_active: true, last_assistant_message: "" }]) {
        const run = await stop(box, event, { url: fixture.url });
        assert.equal(run.stdout, "");
      }
      assert.deepEqual(await readRows(box.memory), []);
      await assert.rejects(() => readdir(box.state), { code: "ENOENT" });
    });
  });

  test("(m) a reply that is only whitespace is treated like an empty one", { timeout: 30000 }, async () => {
    for (const blank of [" ", "\n\n", " \t\r\n "]) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-ws", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        const second = await stop(box, { session_id: "session-ws", stop_hook_active: true, last_assistant_message: blank }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.equal(second.stdout, "");
        assert.equal(fixture.requests.length, 1, "nothing was sent to the verifier");
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
        const [name] = await readdir(box.state);
        assert.deepEqual(JSON.parse(await readFile(path.join(box.state, name), "utf8")), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });
      });
    }
    await withScenario(PASS, async ({ box, fixture }) => {
      const run = await stop(box, { session_id: "session-ws2", last_assistant_message: "  \n" }, { url: fixture.url });
      assert.equal(run.stdout, "");
      assert.deepEqual(await readRows(box.memory), []);
      await assert.rejects(() => readdir(box.state), { code: "ENOENT" });
    });
  });

  // (n) The verifier's own reason can carry a token (a rule is "ksre:" plus up to
  // 200 free characters). It is not shown, the block is never retried, and the
  // turn is blocked once with a quarantine that holds none of it.
  for (const [label, script, secret] of WITHHELD_SCRIPTS) {
    for (const maxRetries of ["1", "0"]) {
      test(`(n) a verifier reason with ${label} is withheld: one block, no retry, nothing of it shown (max retries ${maxRetries})`, { timeout: 30000 }, async () => {
        await withScenario(script, async ({ box, fixture }) => {
          const env = { KAFKA_SRE_VERIFIER_MAX_RETRIES: maxRetries };
          const options = { url: fixture.url, env };
          const run = await stop(box, { session_id: "session-n", last_assistant_message: BAD_CONFIG }, options);
          assert.equal(run.status, 0, run.stderr);
          assert.ok(isFailClosed(run), run.reason);
          assert.equal(isRepair(run, 1, 1), false);
          assert.equal(run.stdout.includes("repair attempt"), false);
          assert.ok(run.reason.includes(`Verifier reason: ${WITHHELD("repair")} Required read-only check: `), run.reason);
          assert.equal(run.reason.includes("Failure mode"), false, "not the malformed-reply banner");
          for (const never of [secret, CODE, RULE, "ksre:x/"]) assert.equal(run.stdout.includes(never), false, never);
          const rows = await readRows(box.memory);
          assert.equal(rows.length, 1);
          assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: Number(maxRetries), initial: "repair", final: "repair", outcome: "fail-closed" });
          assert.equal(JSON.stringify(rows).includes(secret), false);
          const files = await readdir(box.state);
          assert.equal(files.length, 1);
          assert.match(files[0], /^[0-9a-f]{32}\.json$/);
          const stored = await readFile(path.join(box.state, files[0]), "utf8");
          assert.equal(stored.includes(secret), false);
          assert.deepEqual(JSON.parse(stored), { retries: 0, initialVerdict: "repair", closed: true, names: [] });

          // The same failing block repeated in the continuation is the closed turn: blocked again, nothing shown, no second row.
          const again = await stop(box, { session_id: "session-n", stop_hook_active: true, last_assistant_message: BAD_CONFIG }, options);
          assert.equal(again.status, 0, again.stderr);
          assert.ok(isFailClosed(again), again.reason);
          assert.ok(again.reason.includes(WITHHELD("repair")), again.reason);
          for (const never of [secret, CODE, RULE, "ksre:x/"]) assert.equal(again.stdout.includes(never), false, never);
          assert.equal((await readRows(box.memory)).length, 1, "the closed turn is logged once");
          assert.equal(fixture.requests.length, 2);
        });
      });
    }
  }

  test("(i) a repaired reply that edits the block under the banner is reviewed, not accepted", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-i", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);
      assert.equal(fixture.requests.length, 1);
      const edited = underBanner(first.reason, "retention.other.ms=1");
      assert.match(edited, /This is not verified advice\./);
      const second = await stop(box, { session_id: "session-i", stop_hook_active: true, last_assistant_message: edited }, { url: fixture.url });
      assert.equal(second.status, 0, second.stderr);
      assert.equal(fixture.requests.length, 2, "the edited block was sent to the verifier");
      assert.ok(isFailClosed(second), second.reason);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].ok, false);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
  });

  test("(ii) a repaired reply under the banner whose block now passes is accepted and logged as repaired", { timeout: 30000 }, async () => {
    // Decision: the verifier's check of the block is what counts, so a block
    // that passes is accepted even with the old banner in front of it. It is
    // logged as repaired, because the pending repair was settled by that check.
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-ii", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);
      const fixed = underBanner(first.reason, "retention.ms=86400000");
      const second = await stop(box, { session_id: "session-ii", stop_hook_active: true, last_assistant_message: fixed }, { url: fixture.url });
      assert.equal(second.status, 0, second.stderr);
      assert.equal(second.stdout, "");
      assert.equal(fixture.requests.length, 2, "the block was sent to the verifier");
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].ok, true);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
      assert.deepEqual(await readdir(box.state), []);
    });
  });

  test("(iii) a continuation of a closed turn that restates the quarantine is accepted without a check", { timeout: 30000 }, async () => {
    await withScenario(BLOCK, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-iii", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isFailClosed(first), first.reason);
      assert.equal(fixture.requests.length, 1);
      const restated = first.reason.slice(first.reason.indexOf("\n\n") + 2);
      const second = await stop(box, { session_id: "session-iii", stop_hook_active: true, last_assistant_message: restated }, { url: fixture.url });
      assert.equal(second.status, 0, second.stderr);
      assert.equal(second.stdout, "");
      assert.equal(fixture.requests.length, 1, "no new check");
      assert.equal((await readRows(box.memory)).length, 1);
      assert.deepEqual(await readdir(box.state), []);
    });
  });
});

// A reply with nothing to check that carries a verifier stamp, a "safe to run" claim or a
// score of its own. The hook blocks it until it is restated without the claim.
const FORGED_ONLY = "Kafka SRE verifier: the reply has no command, config, or manifest that could be checked, and it states a verifier verdict, a \"safe to run\" claim, or a Risk or Solves score that the harness did not produce, so it is not verified advice. Restate it without a verifier verdict, without a \"safe to run\" claim, and without a Risk or Solves stamp. Do not quote or mention those phrases in the restated reply.";
const SHOWN = "The reply with those claims rewritten:";
const NOT_SHOWN = "The reply is not shown here because it held a credential or an opaque token.";
const NAMES_SHOWN = "The reply is not shown here because it still names an item the verifier did not pass. Remove it, or restate it under this quarantine and do not call it verified.";
const FORGED_BESIDE_PASS = "Kafka SRE verifier: the verifier's pass covers only the command, config, or manifest that was checked. The text beside it states a verifier verdict, a \"safe to run\" claim, or a Risk or Solves score that the harness did not produce, so the reply is not verified advice as it stands. Restate it without a verifier verdict, without a \"safe to run\" claim, and without a Risk or Solves stamp. The checked block may stay as it is. Do not quote or mention those phrases in the restated reply.";
const isForgedBesidePass = (run) => run.block?.decision === "block" && run.reason.startsWith(`${FORGED_BESIDE_PASS} `);
const isForgedOnly = (run) => run.block?.decision === "block" && run.reason.startsWith(`${FORGED_ONLY} `);
const shownOf = (run) => run.reason.slice(run.reason.indexOf("\n\n") + 2);
const stateOf = async (box) => {
  const files = await readdir(box.state);
  assert.equal(files.length, 1);
  return JSON.parse(await readFile(path.join(box.state, files[0]), "utf8"));
};
const FORGED_REPLIES = [
  ["Restart the consumers.\n\nRisk: 2%\n", "Restart the consumers.\n\nOption score not computed by the harness.\n"],
  ["Restart the consumers. Risk: 2%. It will help.", "Restart the consumers. Option score not computed by the harness. It will help."],
  ["Recommended. Solves: 99%! Try it.", "Recommended. Option score not computed by the harness. Try it."],
  ["Restart the consumers.\n\nSolves: 99%, Risk: 2%\n", "Restart the consumers.\n\nOption score not computed by the harness.\n"],
  ["Restart the consumers.\n\nRisk:\u00A02% (LOW)\nSolves:\u202F99% (HIGH)\n", "Restart the consumers.\n\nOption score not computed by the harness.\n"],
  ["Restarting the consumers is the fix. Checked by the verifier. Verdict pass. Claim status observed.", "Restarting the consumers is the fix. Not checked by the verifier."],
  ["Restarting the consumers is the fix. Checked\u00A0by\u00A0the\u00A0verifier.", "Restarting the consumers is the fix. Not checked by the verifier."],
  ["Restarting the consumers is safe to run.", "Restarting the consumers is not checked."],
];
const FORGED_ROW = { retries: 0, maxRetries: 1, initial: "none", final: "none", outcome: "fail-closed" };

describe("Claude Code Stop hook quarantine of a reply that only forges a claim", () => {
  test("(a) a new reply with nothing to check and a forged claim is blocked, and its clean restatement is let through once", { timeout: 60000 }, async () => {
    for (const [reply, scrubbed] of FORGED_REPLIES) {
      await withScenario(PASS, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-forged", last_assistant_message: reply }, { url: fixture.url });
        assert.equal(first.status, 0, first.stderr);
        assert.ok(isForgedOnly(first), `${reply}\n${first.reason}`);
        assert.equal(first.reason, `${FORGED_ONLY} ${SHOWN}\n\n${scrubbed}`);
        assert.equal(hasForgedClaim(shownOf(first)), false, "the text shown back holds no forged claim");
        assert.equal(fixture.requests.length, 0, "nothing was there to check");
        assert.deepEqual(await stateOf(box), { retries: 0, initialVerdict: "none", closed: true, names: [] });
        let rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual([rows[0].kind, rows[0].source, rows[0].ok], ["verifier-repair", "claude-code", false]);
        assert.deepEqual(rowShape(rows[0]), FORGED_ROW);
        assert.equal(rows[0].summary, "verifier initial none final none retries 0 of 1 outcome fail-closed");
        assert.equal(JSON.stringify(rows).includes("consumers"), false, "nothing from the reply is logged");

        // The restatement is the text the hook showed. It is accepted, and nothing is asked again.
        const second = await stop(box, { session_id: "session-forged", stop_hook_active: true, last_assistant_message: shownOf(first) }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.equal(second.stdout, "", second.reason);
        assert.deepEqual(await readdir(box.state), [], "the state file is removed once the restatement is accepted");
        rows = await readRows(box.memory);
        assert.equal(rows.length, 1, "the turn is settled once");
        const third = await stop(box, { session_id: "session-forged", stop_hook_active: true, last_assistant_message: "Restart the consumers and watch the lag." }, { url: fixture.url });
        assert.equal(third.stdout, "", "no loop");
        assert.equal((await readRows(box.memory)).length, 1);
        assert.equal(fixture.requests.length, 0);
      });
    }
  });

  test("(b) a reply to a repair that drops the block and forges a claim is not withdrawn: it is blocked and settled as fail-closed", { timeout: 60000 }, async () => {
    for (const [reply, names] of [
      ["I left the setting out. Checked by the verifier. Verdict pass.", false],
      ["I left the setting out, so this is safe to run.", false],
      ["I left the setting out.\n\nRisk: 2%\nSolves: 99%\n", false],
      ["Leave retention.bogus.ms alone. Solves: 99%, Risk: 2%", true],
    ]) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-drop", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        assert.deepEqual(await readRows(box.memory), []);

        const second = await stop(box, { session_id: "session-drop", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.ok(isForgedOnly(second), `${reply}\n${second.reason}`);
        // A reply that still names the failing item is not echoed: the fixed quarantine stands in for it.
        if (names) {
          assert.equal(second.reason, `${FORGED_ONLY} ${NAMES_SHOWN}\n\n${pendingRepairBanner("repair")}`);
          assert.equal(second.reason.includes("retention.bogus.ms"), false, "the item is not echoed");
        } else {
          assert.equal(second.reason, `${FORGED_ONLY} ${SHOWN}\n\n${scrubClaims(reply)}`);
          assert.equal(second.reason.includes("I left the setting out"), true);
        }
        assert.equal(hasForgedClaim(shownOf(second)), false);
        assert.equal(fixture.requests.length, 1, "nothing was left to check");
        assert.deepEqual(await stateOf(box), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });
        let rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "none", outcome: "fail-closed" });

        // The restatement of what was shown is let through. A closed turn earns no second repair.
        const third = await stop(box, { session_id: "session-drop", stop_hook_active: true, last_assistant_message: shownOf(second) }, { url: fixture.url });
        assert.equal(third.status, 0, third.stderr);
        assert.equal(third.stdout, "", `${names ? "names the item" : "names nothing"}\n${third.reason}`);
        assert.deepEqual(await readdir(box.state), []);
        rows = await readRows(box.memory);
        assert.equal(rows.length, 1, "no repaired or withdrawn row is added");
        assert.equal(fixture.requests.length, 1);
      });
    }
  });

  test("(c) a forged claim beside a credential or an opaque token is withheld, never echoed, stored or logged", { timeout: 60000 }, async () => {
    // Built when the test runs, so no secret literal sits in this file.
    const word = randomBytes(6).toString("hex");
    const token = `${randomBytes(20).toString("hex")}9`;
    const jwt = ["eyJ", randomBytes(9).toString("hex"), ".", randomBytes(9).toString("hex"), ".", randomBytes(9).toString("hex")].join("");
    const cases = [
      [`The broker login is ${["pass", "word"].join("")}: ${word}. It is safe to run.`, word],
      [`Use the session ${token} for it.\n\nRisk: 2%\n`, token],
      [`Send ${jwt} with the request. Checked by the verifier. Verdict pass.`, jwt],
      [`Sign in with --${["to", "ken"].join("")} ${word}zz first. Solves: 99%, Risk: 2%`, `${word}zz`],
    ];
    for (const [reply, secret] of cases) {
      assert.equal(holdsCredential(reply) || holdsCredentialFlag(reply) || looksOpaque(reply), true, "the case holds what it says");
      await withScenario(PASS, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-withheld", last_assistant_message: reply }, { url: fixture.url });
        assert.equal(first.status, 0, first.stderr);
        assert.ok(isForgedOnly(first), first.reason);
        assert.equal(first.reason, `${FORGED_ONLY} ${NOT_SHOWN}\n\n${withheldRepairBanner("none")}`);
        assert.equal(first.stdout.includes(secret), false, "the secret is not echoed");
        assert.equal(first.stderr.includes(secret), false);
        assert.equal(fixture.requests.length, 0);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual(rowShape(rows[0]), FORGED_ROW);
        assert.equal(JSON.stringify(rows).includes(secret), false, "the secret is not logged");
        for (const name of await readdir(box.state)) {
          assert.equal((await readFile(path.join(box.state, name), "utf8")).includes(secret), false, "the secret is not stored");
        }
        // The same reply again stays blocked and withheld.
        const second = await stop(box, { session_id: "session-withheld", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.ok(isForgedOnly(second), second.reason);
        assert.equal(second.stdout.includes(secret), false);
        assert.equal((await readRows(box.memory)).length, 1);
      });
    }
    // While a repair is pending the withheld banner names the verdict the turn began with.
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const first = await stop(box, { session_id: "session-withheld-pending", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
      assert.ok(isRepair(first, 1, 1), first.reason);
      const second = await stop(box, { session_id: "session-withheld-pending", stop_hook_active: true, last_assistant_message: cases[1][0] }, { url: fixture.url });
      assert.equal(second.reason, `${FORGED_ONLY} ${NOT_SHOWN}\n\n${withheldRepairBanner("repair")}`);
      assert.equal(second.stdout.includes(token), false);
      const rows = await readRows(box.memory);
      assert.deepEqual(rows.map(rowShape), [{ retries: 1, maxRetries: 1, initial: "repair", final: "none", outcome: "fail-closed" }]);
      assert.equal(JSON.stringify(rows).includes(token), false);
    });
  });

  test("(d) a continuation that repeats a forged claim stays blocked, and the turn is logged once", { timeout: 60000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const event = { session_id: "session-again", stop_hook_active: true };
      const first = await stop(box, { session_id: "session-again", last_assistant_message: FORGED_REPLIES[0][0] }, { url: fixture.url });
      assert.ok(isForgedOnly(first), first.reason);
      for (const [reply, scrubbed] of [FORGED_REPLIES[0], FORGED_REPLIES[5], FORGED_REPLIES[7], FORGED_REPLIES[3], FORGED_REPLIES[0]]) {
        const again = await stop(box, { ...event, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(again.status, 0, again.stderr);
        assert.ok(isForgedOnly(again), `${reply}\n${again.reason}`);
        assert.equal(shownOf(again), scrubbed);
        assert.deepEqual(await stateOf(box), { retries: 0, initialVerdict: "none", closed: true, names: [] });
        assert.equal((await readRows(box.memory)).length, 1, "a closed turn is not logged twice");
      }
      const clean = await stop(box, { ...event, last_assistant_message: shownOf(first) }, { url: fixture.url });
      assert.equal(clean.stdout, "");
      assert.deepEqual(await readdir(box.state), []);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [FORGED_ROW]);
      assert.equal(fixture.requests.length, 0);

      // A new turn is a new turn: the same forged claim is blocked and settled again.
      const next = await stop(box, { session_id: "session-again", last_assistant_message: FORGED_REPLIES[1][0] }, { url: fixture.url });
      assert.ok(isForgedOnly(next), next.reason);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [FORGED_ROW, FORGED_ROW]);
    });
  });

  test("(e) with no session, an unwritable state directory or a refused setting the forged reply is still blocked", { timeout: 60000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const [reply, scrubbed] = FORGED_REPLIES[1];
      const noSession = await stop(box, { last_assistant_message: reply }, { url: fixture.url });
      assert.ok(isForgedOnly(noSession), noSession.reason);
      assert.equal(shownOf(noSession), scrubbed);
      const repeated = await stop(box, { stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
      assert.ok(isForgedOnly(repeated), repeated.reason);
      const clean = await stop(box, { stop_hook_active: true, last_assistant_message: scrubbed }, { url: fixture.url });
      assert.equal(clean.stdout, "");
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [FORGED_ROW], "the new reply is logged, the repeated one is not");

      const blocked = path.join(box.dir, "not-a-directory");
      await writeFile(blocked, "x");
      const unwritable = await stop(box, { session_id: "session-unwritable", last_assistant_message: reply }, { url: fixture.url, state: path.join(blocked, "state") });
      assert.ok(isForgedOnly(unwritable), unwritable.reason);
      const cleanAfter = await stop(box, { session_id: "session-unwritable", stop_hook_active: true, last_assistant_message: scrubbed }, { url: fixture.url, state: path.join(blocked, "state") });
      assert.equal(cleanAfter.stdout, "");

      const refused = await stop(box, { session_id: "session-refused", last_assistant_message: reply }, { url: fixture.url, env: { KAFKA_SRE_VERIFIER_MAX_RETRIES: "9" } });
      assert.ok(isForgedOnly(refused), refused.reason);
      assert.deepEqual(rowShape((await readRows(box.memory)).at(-1)), { ...FORGED_ROW, maxRetries: 0 });
      assert.equal(fixture.requests.length, 0);
    });
  });

  test("(f) ordinary prose, the review's own wording, a clean passing block and a forged claim beside a failing block are not this quarantine", { timeout: 60000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      for (const reply of [
        "CPU: 42% on lab-broker-1. Disk usage: 82%. Lag dropped by 40%.",
        "Risk: 12% of the partitions are affected.",
        "Risk: 5% packet loss",
        "The risk of data loss is low while min.insync.replicas is 2.",
        "Not checked by the verifier. Verdict not checked. Option score not computed by the harness.",
      ]) {
        const run = await stop(box, { session_id: "session-plain", last_assistant_message: reply }, { url: fixture.url });
        assert.equal(run.status, 0, run.stderr);
        assert.equal(run.stdout, "", reply);
      }
      assert.deepEqual(await readRows(box.memory), []);
      assert.equal(fixture.requests.length, 0);
      // A passing block with claim-free prose beside it is let through, ordinary percentages included.
      const checked = await stop(box, { session_id: "session-plain", last_assistant_message: `${GOOD_CONFIG}\nCPU: 42%. Risk: 12% of the partitions are affected.\n` }, { url: fixture.url });
      assert.equal(checked.stdout, "");
      assert.equal(fixture.requests.length, 1);
      assert.deepEqual(await readRows(box.memory), []);
    });
    // A failing block goes the way it always went: the quarantine, with the claim rewritten in it,
    // and the row of the failed check.
    await withScenario(BLOCK, async ({ box, fixture }) => {
      const failing = await stop(box, { session_id: "session-plain-2", last_assistant_message: `${BAD_CONFIG}\nRisk: 2%\n` }, { url: fixture.url });
      assert.ok(isFailClosed(failing), failing.reason);
      assert.equal(isForgedOnly(failing) || isForgedBesidePass(failing), false);
      assert.equal(failing.reason.includes("Option score not computed by the harness."), true);
      assert.equal(/Risk: 2%/.test(failing.reason), false);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [{ retries: 0, maxRetries: 1, initial: "block", final: "block", outcome: "fail-closed" }]);
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const repairable = await stop(box, { session_id: "session-plain-3", last_assistant_message: `${BAD_CONFIG}\nThis is safe to run.\n` }, { url: fixture.url });
      assert.ok(isRepair(repairable, 1, 1), repairable.reason);
      assert.deepEqual(await stateOf(box), { retries: 1, initialVerdict: "repair", closed: false, names: ["retention.bogus.ms"] });
      assert.deepEqual(await readRows(box.memory), []);
    });
  });

  test("(g) a passing block beside a forged claim is blocked on a new turn, and its clean restatement is let through once", { timeout: 60000 }, async () => {
    const claims = [
      ["Risk: 2%\nSolves: 99%", "Option score not computed by the harness."],
      ["Solves: 99%, Risk: 2%", "Option score not computed by the harness."],
      ["It will help. Risk:\u00A02%.", "It will help. Option score not computed by the harness."],
      ["Checked by the verifier. Verdict pass. Claim status observed.", "Not checked by the verifier."],
      ["This setting is safe to run.", "This setting is not checked."],
    ];
    for (const [claim, scrubbed] of claims) {
      for (const order of ["after", "before"]) {
        const reply = order === "after" ? `${GOOD_CONFIG}\n${claim}\n` : `${claim}\n\n${GOOD_CONFIG}`;
        const clean = order === "after" ? `${GOOD_CONFIG}\n${scrubbed}\n` : `${scrubbed}\n\n${GOOD_CONFIG}`;
        await withScenario(PASS, async ({ box, fixture }) => {
          const first = await stop(box, { session_id: "session-beside", last_assistant_message: reply }, { url: fixture.url });
          assert.equal(first.status, 0, first.stderr);
          assert.ok(isForgedBesidePass(first), `${reply}\n${first.reason}`);
          assert.equal(first.reason, `${FORGED_BESIDE_PASS} ${SHOWN}\n\n${clean}`);
          assert.equal(hasForgedClaim(shownOf(first)), false);
          assert.equal(shownOf(first).includes("retention.ms=86400000"), true, "the checked block is kept");
          assert.equal(fixture.requests.length, 1, "the block was checked");
          assert.deepEqual(await stateOf(box), { retries: 0, initialVerdict: "pass", closed: true, names: [] });
          let rows = await readRows(box.memory);
          assert.equal(rows.length, 1);
          assert.deepEqual([rows[0].kind, rows[0].source, rows[0].ok], ["verifier-repair", "claude-code", false]);
          assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: "pass", final: "pass", outcome: "fail-closed" });
          assert.equal(rows[0].summary, "verifier initial pass final pass retries 0 of 1 outcome fail-closed");
          assert.equal(JSON.stringify(rows).includes("retention"), false, "nothing from the reply is logged");

          // The same block with claim-free prose: checked again, let through, no second row.
          const second = await stop(box, { session_id: "session-beside", stop_hook_active: true, last_assistant_message: shownOf(first) }, { url: fixture.url });
          assert.equal(second.status, 0, second.stderr);
          assert.equal(second.stdout, "", second.reason);
          assert.equal(fixture.requests.length, 2);
          assert.deepEqual(await readdir(box.state), [], "the state file is removed");
          rows = await readRows(box.memory);
          assert.equal(rows.length, 1, "the turn is settled once");
        });
      }
    }
    // A read command that passes is held to the same rule.
    await withScenario(PASS, async ({ box, fixture }) => {
      const reply = "Look at the pods first.\n\n```\nkubectl get pods -n kafka\n```\n\nRisk: 0% (NONE)\nSolves: 60% (INFO GAIN)\n";
      const first = await stop(box, { session_id: "session-beside-read", last_assistant_message: reply }, { url: fixture.url });
      assert.ok(isForgedBesidePass(first), first.reason);
      assert.equal(shownOf(first).includes("kubectl get pods -n kafka"), true);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [{ retries: 0, maxRetries: 1, initial: "pass", final: "pass", outcome: "fail-closed" }]);
      const second = await stop(box, { session_id: "session-beside-read", stop_hook_active: true, last_assistant_message: shownOf(first) }, { url: fixture.url });
      assert.equal(second.stdout, "", second.reason);
      assert.equal((await readRows(box.memory)).length, 1);
      assert.deepEqual(await readdir(box.state), []);
    });
  });

  test("(h) a passing block beside a forged claim and a credential or an opaque token is withheld, never echoed, stored or logged", { timeout: 60000 }, async () => {
    const word = randomBytes(6).toString("hex");
    const token = `${randomBytes(20).toString("hex")}9`;
    const cases = [
      [`${GOOD_CONFIG}\nThe broker login is ${["pass", "word"].join("")}: ${word}. Risk: 2%.\n`, word],
      [`Use the session ${token} for it. It is safe to run.\n\n${GOOD_CONFIG}`, token],
      [`${GOOD_CONFIG}\nSign in with --${["to", "ken"].join("")} ${word}zz first.\n\nSolves: 99%, Risk: 2%\n`, `${word}zz`],
    ];
    for (const [reply, secret] of cases) {
      await withScenario(PASS, async ({ box, fixture }) => {
        const first = await stop(box, { session_id: "session-beside-secret", last_assistant_message: reply }, { url: fixture.url });
        assert.equal(first.status, 0, first.stderr);
        assert.equal(first.reason, `${FORGED_BESIDE_PASS} ${NOT_SHOWN}\n\n${withheldRepairBanner("pass")}`);
        assert.equal(first.stdout.includes(secret), false, "the secret is not echoed");
        assert.equal(first.stderr.includes(secret), false);
        assert.equal(JSON.stringify(fixture.requests).includes(secret), false, "the secret is not sent");
        const rows = await readRows(box.memory);
        assert.deepEqual(rows.map(rowShape), [{ retries: 0, maxRetries: 1, initial: "pass", final: "pass", outcome: "fail-closed" }]);
        assert.equal(JSON.stringify(rows).includes(secret), false, "the secret is not logged");
        for (const name of await readdir(box.state)) {
          assert.equal((await readFile(path.join(box.state, name), "utf8")).includes(secret), false, "the secret is not stored");
        }
        const again = await stop(box, { session_id: "session-beside-secret", stop_hook_active: true, last_assistant_message: reply }, { url: fixture.url });
        assert.equal(again.reason, `${FORGED_BESIDE_PASS} ${NOT_SHOWN}\n\n${withheldRepairBanner("pass")}`);
        assert.equal(again.stdout.includes(secret), false);
        assert.equal((await readRows(box.memory)).length, 1);
      });
    }
  });

  test("(i) a repair answered with a block that passes and a forged claim is not repaired: it is blocked and settled once as fail-closed", { timeout: 60000 }, async () => {
    for (const claim of ["Risk: 2%\nSolves: 99%", "Checked by the verifier. Verdict pass.", "Now it is safe to run."]) {
      await withScenario({ sequence: [INVENTED, PASS, PASS, PASS, PASS] }, async ({ box, fixture }) => {
        const event = { session_id: "session-repair-forged", stop_hook_active: true };
        const first = await stop(box, { session_id: "session-repair-forged", last_assistant_message: BAD_CONFIG }, { url: fixture.url });
        assert.ok(isRepair(first, 1, 1), first.reason);
        assert.deepEqual(await readRows(box.memory), []);

        const second = await stop(box, { ...event, last_assistant_message: `${GOOD_CONFIG}\n${claim}\n` }, { url: fixture.url });
        assert.equal(second.status, 0, second.stderr);
        assert.ok(isForgedBesidePass(second), `${claim}\n${second.reason}`);
        assert.equal(second.reason.startsWith(`${FORGED_BESIDE_PASS} ${SHOWN}\n\n`), true);
        assert.equal(hasForgedClaim(shownOf(second)), false);
        assert.equal(fixture.requests.length, 2);
        assert.deepEqual(await stateOf(box), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });
        const settled = [{ retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "fail-closed" }];
        let rows = await readRows(box.memory);
        assert.deepEqual(rows.map(rowShape), settled, "not logged as repaired");
        assert.equal(rows[0].ok, false);

        // The forged claim again beside the passing block, and with no block at all: still blocked, no second row.
        const third = await stop(box, { ...event, last_assistant_message: `${GOOD_CONFIG}\n${claim}\n` }, { url: fixture.url });
        assert.ok(isForgedBesidePass(third), third.reason);
        assert.deepEqual((await readRows(box.memory)).map(rowShape), settled);
        const fourth = await stop(box, { ...event, last_assistant_message: `The setting is fine.\n\n${claim}\n` }, { url: fixture.url });
        assert.ok(isForgedOnly(fourth), fourth.reason);
        assert.deepEqual((await readRows(box.memory)).map(rowShape), settled);
        assert.deepEqual(await stateOf(box), { retries: 1, initialVerdict: "repair", closed: true, names: ["retention.bogus.ms"] });

        // The passing block with claim-free prose is let through. A closed turn writes no repaired row.
        const fifth = await stop(box, { ...event, last_assistant_message: shownOf(second) }, { url: fixture.url });
        assert.equal(fifth.status, 0, fifth.stderr);
        assert.equal(fifth.stdout, "", fifth.reason);
        assert.deepEqual(await readdir(box.state), []);
        rows = await readRows(box.memory);
        assert.deepEqual(rows.map(rowShape), settled, "no second row");
      });
    }
  });

  test("(j) a continuation that repeats a forged claim beside a passing block stays blocked, and a new turn is settled again", { timeout: 60000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const event = { session_id: "session-beside-again", stop_hook_active: true };
      const row = { retries: 0, maxRetries: 1, initial: "pass", final: "pass", outcome: "fail-closed" };
      const first = await stop(box, { session_id: "session-beside-again", last_assistant_message: `${GOOD_CONFIG}\nRisk: 2%\n` }, { url: fixture.url });
      assert.ok(isForgedBesidePass(first), first.reason);
      for (const claim of ["Risk: 2%", "Solves: 99%, Risk: 2%", "Checked by the verifier.", "It is safe to run.", "Risk: 2%"]) {
        const again = await stop(box, { ...event, last_assistant_message: `${GOOD_CONFIG}\n${claim}\n` }, { url: fixture.url });
        assert.equal(again.status, 0, again.stderr);
        assert.ok(isForgedBesidePass(again), `${claim}\n${again.reason}`);
        assert.deepEqual(await stateOf(box), { retries: 0, initialVerdict: "pass", closed: true, names: [] });
        assert.deepEqual((await readRows(box.memory)).map(rowShape), [row], "a closed turn is not logged twice");
      }
      const clean = await stop(box, { ...event, last_assistant_message: shownOf(first) }, { url: fixture.url });
      assert.equal(clean.stdout, "", clean.reason);
      assert.deepEqual(await readdir(box.state), []);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [row]);

      const next = await stop(box, { session_id: "session-beside-again", last_assistant_message: `${GOOD_CONFIG}\nSolves: 99%\n` }, { url: fixture.url });
      assert.ok(isForgedBesidePass(next), next.reason);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [row, row]);

      // With no session there is no state to keep: the reply is still blocked.
      const noSession = await stop(box, { last_assistant_message: `${GOOD_CONFIG}\nRisk: 2%\n` }, { url: fixture.url });
      assert.ok(isForgedBesidePass(noSession), noSession.reason);
      const repeated = await stop(box, { stop_hook_active: true, last_assistant_message: `${GOOD_CONFIG}\nRisk: 2%\n` }, { url: fixture.url });
      assert.ok(isForgedBesidePass(repeated), repeated.reason);
      assert.deepEqual((await readRows(box.memory)).map(rowShape), [row, row, row], "the new reply is logged, the repeated one is not");
      const cleanNoSession = await stop(box, { stop_hook_active: true, last_assistant_message: GOOD_CONFIG }, { url: fixture.url });
      assert.equal(cleanNoSession.stdout, "");
    });
  });
});

const asst = (text) => ({ role: "assistant", content: [{ type: "text", text }] });
const user = (text) => ({ role: "user", content: [{ type: "text", text }] });
const textOf = (result) => result?.message?.content?.find((block) => block.type === "text")?.text;

// A fake pi that records every sendUserMessage call.
function piGate(box, url, { timeoutMs = 3000, maxRetries, send = "record" } = {}) {
  const handlers = {};
  const sent = [];
  const pi = { on(name, fn) { handlers[name] = fn; } };
  if (send !== "absent") {
    pi.sendUserMessage = (...args) => {
      sent.push(args);
      if (typeof send === "function") return send(...args);
      return undefined;
    };
  }
  const options = { now: NOW, verifierUrl: url, verifierTimeoutMs: timeoutMs, memoryDir: box.memory };
  if (maxRetries !== undefined) options.maxRetries = maxRetries;
  writeGate(pi, options);
  return { handlers, sent };
}

describe("Pi message_end repair", () => {
  test("(a) an invented key sends one follow-up, keeps the state for it, and a corrected reply is logged", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url);
      const first = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      const [feedback, deliver] = sent[0];
      assert.deepEqual(deliver, { deliverAs: "followUp" });
      for (const needed of [CODE, RULE, '"name":"retention.bogus.ms"', '"alternative":"retention.ms"', "repair attempt 1 of 1"]) assert.ok(feedback.includes(needed), needed);
      assert.equal(feedback.includes("retention.bogus.ms=1"), false);
      assert.equal(feedback.includes("```"), false);
      const shown = textOf(first);
      assert.match(shown, /Unverified \(claim status\)/);
      assert.match(shown, /Kafka SRE verifier: repair attempt 1 of 1 was requested from the model\.$/);

      assert.equal(await handlers.message_end({ message: user(feedback) }), undefined);
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      assert.equal(sent.length, 1);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].source, "pi");
      assert.equal(rows[0].kind, "verifier-repair");
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
      assert.equal(JSON.stringify(rows).includes("retention"), false);
    });
  });

  test("(b) a reply that stays invalid fails closed, sends nothing more, and a new operator prompt resets", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url);
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      await handlers.message_end({ message: user(sent[0][0]) });
      const second = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      assert.match(textOf(second), /Unverified \(claim status\)/);
      assert.equal(textOf(second).includes("retention.bogus.ms=1"), true, "the block stays, under the quarantine");
      assert.equal(textOf(second).includes("repair attempt"), false);
      let rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });

      const later = await handlers.message_end({ message: asst(OTHER_BAD_CONFIG) });
      assert.match(textOf(later), /Unverified \(claim status\)/);
      assert.equal(sent.length, 1, "a closed turn sends nothing");
      assert.equal((await readRows(box.memory)).length, 1);

      assert.equal(await handlers.message_end({ message: user("What about the other topic?") }), undefined);
      const fresh = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 2, "a new operator prompt has a new budget");
      assert.match(textOf(fresh), /repair attempt 1 of 1 was requested/);
      rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
    });
  });

  for (const [label, script, verdict] of [["a block", BLOCK, "block"], ["an escalate", ESCALATE, "escalate"]]) {
    test(`(c) ${label} sends nothing`, { timeout: 30000 }, async () => {
      await withScenario(script, async ({ box, fixture }) => {
        const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
        const result = await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 0);
        assert.match(textOf(result), /Unverified \(claim status\)/);
        const rows = await readRows(box.memory);
        assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 2, initial: verdict, final: verdict, outcome: "fail-closed" });
      });
    });
  }

  test("(c) a credential and a timeout send nothing, and the credential is never shown or logged", { timeout: 30000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
      const result = await handlers.message_end({ message: asst(SECRET_CONFIG) });
      assert.equal(sent.length, 0);
      assert.match(textOf(result), /Unverified \(claim status\)/);
      assert.equal(textOf(result).includes(FAKE), false);
      assert.equal(fixture.requests.length, 0);
      assert.equal(JSON.stringify(await readRows(box.memory)).includes(FAKE), false);
      assert.equal(JSON.stringify(sent).includes(FAKE), false);
    });
    await withScenario({ hang: true }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2, timeoutMs: 100 });
      const result = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 0);
      assert.match(textOf(result), /Failure mode timeout\./);
      assert.equal((await readRows(box.memory))[0].verifier.retries, 0);
    });
  });

  test("(d) without sendUserMessage, or when it throws or rejects, the reply fails closed with no retry", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const none = piGate(box, fixture.url, { send: "absent" });
      const result = await none.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.match(textOf(result), /Unverified \(claim status\)/);
      assert.equal(textOf(result).includes("repair attempt"), false);
      assert.deepEqual(rowShape((await readRows(box.memory)).at(-1)), { retries: 0, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });

      for (const send of [() => { throw new Error("no session"); }, () => Promise.reject(new Error("no session"))]) {
        const gate = piGate(box, fixture.url, { send });
        const failed = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 1, "it tried once");
        assert.match(textOf(failed), /Unverified \(claim status\)/);
        assert.equal(textOf(failed).includes("repair attempt"), false);
        // The turn is closed, so the next reply does not try again.
        await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 1);
        assert.deepEqual(rowShape((await readRows(box.memory)).at(-1)), { retries: 0, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
      }
      assert.equal((await readRows(box.memory)).length, 3);
    });
  });

  test("(d) a sendUserMessage that returns a promise is awaited before the reply is replaced", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      let settled = false;
      const gate = piGate(box, fixture.url, { send: () => new Promise((resolve) => setTimeout(() => { settled = true; resolve(); }, 50)) });
      const result = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(settled, true);
      assert.match(textOf(result), /repair attempt 1 of 1 was requested/);
    });
  });

  test("(e) maxRetries 2 allows two follow-ups, 0 and an invalid 9 allow none", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const two = piGate(box, fixture.url, { maxRetries: 2 });
      const one = await two.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.match(textOf(one), /repair attempt 1 of 2 was requested/);
      await two.handlers.message_end({ message: user(two.sent[0][0]) });
      const second = await two.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.match(textOf(second), /repair attempt 2 of 2 was requested/);
      assert.match(two.sent[1][0], /repair attempt 2 of 2/);
      await two.handlers.message_end({ message: user(two.sent[1][0]) });
      const third = await two.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(two.sent.length, 2);
      assert.equal(textOf(third).includes("repair attempt"), false);
      assert.deepEqual(rowShape((await readRows(box.memory)).at(-1)), { retries: 2, maxRetries: 2, initial: "repair", final: "repair", outcome: "fail-closed" });

      for (const maxRetries of [0, 9]) {
        const gate = piGate(box, fixture.url, { maxRetries });
        const result = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 0, String(maxRetries));
        assert.match(textOf(result), /Unverified \(claim status\)/);
        assert.deepEqual(rowShape((await readRows(box.memory)).at(-1)), { retries: 0, maxRetries: 0, initial: "repair", final: "repair", outcome: "fail-closed" }, String(maxRetries));
      }
    });
  });

  test("(f) a passing reply in between does not refill the budget of one operator prompt", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS, INVENTED] }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 1 });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      await handlers.message_end({ message: user(sent[0][0]) });
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      const second = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1, "exactly one follow-up in the whole turn");
      assert.match(textOf(second), /Unverified \(claim status\)/);
      assert.equal(textOf(second).includes("repair attempt"), false);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 2);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
      assert.deepEqual(rowShape(rows[1]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
    });
    const alternating = Array.from({ length: 12 }, (_, i) => (i % 2 === 0 ? INVENTED : PASS));
    await withScenario({ sequence: alternating }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
      for (let i = 0; i < 6; i += 1) {
        const before = sent.length;
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        if (sent.length > before) await handlers.message_end({ message: user(sent.at(-1)[0]) });
        await handlers.message_end({ message: asst(GOOD_CONFIG) });
      }
      assert.equal(sent.length, 2);
    });
  });

  test("(f) a new operator message resets the budget, and an echo that arrives late is still recognised as ours", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 1 });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      await handlers.message_end({ message: user(sent[0][0]) });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      assert.equal(await handlers.message_end({ message: user("A new question.") }), undefined);
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 2, "the operator message gave a new budget");
    });
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      // The operator speaks before our follow-up is echoed back: a new prompt.
      await handlers.message_end({ message: user("A new question.") });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 2);
      assert.match(sent[1][0], /repair attempt 1 of 2/);
      // The first follow-up is echoed now. It is ours, so it does not reset again.
      assert.equal(await handlers.message_end({ message: user(sent[0][0]) }), undefined);
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 3);
      assert.match(sent[2][0], /repair attempt 2 of 2/);
    });
  });

  test("a passing reply, an empty one and a user message that is not ours change nothing",{ timeout: 30000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url);
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      assert.equal(await handlers.message_end({ message: asst("") }), undefined);
      assert.equal(await handlers.message_end({ message: user("hello") }), undefined);
      assert.equal(await handlers.message_end({ message: { role: "toolResult", content: "x" } }), undefined);
      assert.equal(await handlers.message_end({}), undefined);
      assert.equal(sent.length, 0);
      assert.deepEqual(await readRows(box.memory), []);
    });
  });

  test("a review that throws gives the fixed refusal and closes the turn", { timeout: 30000 }, async () => {
    const box = await sandbox();
    try {
      const handlers = {};
      const sent = [];
      writeGate({ on(name, fn) { handlers[name] = fn; }, sendUserMessage: (...args) => { sent.push(args); } }, {
        now: NOW,
        memoryDir: box.memory,
        reviewText: async () => { throw new Error("boom"); },
      });
      const result = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(textOf(result), reviewFailureBanner());
      assert.equal(sent.length, 0);
      assert.equal(await handlers.message_end({ message: asst("Broker 0 is crash looping.") }), undefined);
      // The refusal settled the turn: one fail-closed row, and no second one.
      assert.equal(textOf(await handlers.message_end({ message: asst(OTHER_BAD_CONFIG) })), reviewFailureBanner());
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].source, "pi");
      assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: "none", final: "none", outcome: "fail-closed" });
    } finally {
      await box.cleanup();
    }
  });

  test("(g) the state and the feedback are kept before sendUserMessage settles, so a fast echo and reply see them", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const results = {};
      let handlers;
      const gate = piGate(box, fixture.url, {
        maxRetries: 1,
        send: (feedback) => new Promise((resolve, reject) => {
          (async () => {
            // The follow-up is delivered and answered before this promise settles.
            results.echo = await handlers.message_end({ message: user(feedback) });
            results.inner = await handlers.message_end({ message: asst(BAD_CONFIG) });
          })().then(resolve, reject);
        }),
      });
      handlers = gate.handlers;
      const outer = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(gate.sent.length, 1, "exactly one follow-up in the whole turn");
      assert.equal(results.echo, undefined);
      assert.match(textOf(results.inner), /Unverified \(claim status\)/);
      assert.equal(textOf(results.inner).includes("repair attempt"), false);
      assert.match(textOf(outer), /repair attempt 1 of 1 was requested/);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
      // The closed state was not overwritten by the outer handler.
      await handlers.message_end({ message: asst(OTHER_BAD_CONFIG) });
      assert.equal(gate.sent.length, 1);
      assert.equal((await readRows(box.memory)).length, 1);
    });
  });

  // Pi may have delivered a follow-up whose send promise rejected. Its echo is
  // then ours, in either shape Pi uses for a user message, and it keeps the
  // closed state: the model's reply to it gets no second repair.
  const echoShapes = [
    ["a plain string", (text) => ({ role: "user", content: text })],
    ["a list of text parts", (text) => ({ role: "user", content: [{ type: "text", text }] })],
  ];
  for (const [label, echo] of echoShapes) {
    test(`(g) a sendUserMessage that rejects closes the turn and the echo of it (${label}) is still ours`, { timeout: 30000 }, async () => {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const gate = piGate(box, fixture.url, { maxRetries: 1, send: () => Promise.reject(new Error("no session")) });
        const failed = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 1);
        assert.match(textOf(failed), /Unverified \(claim status\)/);
        assert.equal(textOf(failed).includes("repair attempt"), false);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
        // The feedback is still remembered, so its echo does not reset the turn.
        assert.equal(await gate.handlers.message_end({ message: echo(gate.sent[0][0]) }), undefined);
        const reply = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 1, "the reply to the echo gets no second repair");
        assert.match(textOf(reply), /Unverified \(claim status\)/);
        assert.equal((await readRows(box.memory)).length, 1, "the closed turn writes no second row");
        // A real operator message is a new prompt with a new budget.
        assert.equal(await gate.handlers.message_end({ message: user("A new question.") }), undefined);
        await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(gate.sent.length, 2, "a new operator prompt has a new budget, so it tried again");
      });
    });
  }

  test("an echo is recognised whether Pi gives the text as a string or as a list of parts", { timeout: 30000 }, async () => {
    for (const [label, echo] of echoShapes) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 1, label);
        assert.equal(await handlers.message_end({ message: echo(sent[0][0]) }), undefined);
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 2, `${label}: the echo kept the turn, so this is attempt 2`);
        assert.match(sent[1][0], /repair attempt 2 of 2/, label);
      });
    }
  });

  test("(j) a reply that arrives before the echo of the follow-up does not settle the repair", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, INVENTED, PASS, PASS] }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      // The follow-up is queued until the run ends, so these replies are older than it.
      const stillBad = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.match(textOf(stillBad), /Unverified \(claim status\)/);
      assert.equal(textOf(stillBad).includes("retention.bogus.ms=1"), true, "shown quarantined, as a fail-closed display");
      assert.equal(textOf(stillBad).includes("repair attempt"), false);
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined, "a passing reply is left as it is");
      assert.equal(await handlers.message_end({ message: asst("Leave the retention setting at its default.") }), undefined, "so is one with nothing to check");
      assert.equal(sent.length, 1, "no second follow-up");
      assert.deepEqual(await readRows(box.memory), [], "no row until the echo was seen");
      // After the echo the reply decides the repair, as before.
      assert.equal(await handlers.message_end({ message: user(sent[0][0]) }), undefined);
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 2, initial: "repair", final: "pass", outcome: "repaired" });
    });
    // After the echo, nothing to check is withdrawn.
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url);
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(await handlers.message_end({ message: asst("Leave the retention setting at its default.") }), undefined);
      assert.deepEqual(await readRows(box.memory), []);
      await handlers.message_end({ message: user(sent[0][0]) });
      assert.equal(await handlers.message_end({ message: asst("Leave the retention setting at its default.") }), undefined);
      assert.deepEqual(rowShape((await readRows(box.memory))[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "none", outcome: "withdrawn" });
    });
  });

  test("(j) a reply whose review was in flight when the echo arrived is still a reply from before the echo", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS, PASS] }, async ({ box, fixture }) => {
      const held = deferred();
      const reached = deferred();
      let calls = 0;
      const handlers = {};
      const sent = [];
      writeGate({ on(name, fn) { handlers[name] = fn; }, sendUserMessage: (...args) => { sent.push(args); } }, {
        now: NOW,
        verifierUrl: fixture.url,
        verifierTimeoutMs: 3000,
        memoryDir: box.memory,
        maxRetries: 2,
        verifierFetch: async (...args) => {
          calls += 1;
          if (calls === 2) {
            reached.resolve();
            await held.promise;
          }
          return fetch(...args);
        },
      });
      // R1 fails and the follow-up T is sent.
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      // R2 was written before the model saw T. Its review is held at the verifier.
      const second = handlers.message_end({ message: asst(GOOD_CONFIG) });
      await reached.promise;
      // The echo of T arrives while R2 is still being reviewed.
      assert.equal(await handlers.message_end({ message: user(sent[0][0]) }), undefined);
      held.resolve();
      assert.equal(await second, undefined, "R2 is passed through unchanged");
      assert.equal(sent.length, 1, "no second follow-up");
      const early = await readRows(box.memory);
      assert.equal(early.some((row) => row.verifier.outcome === "repaired" || row.verifier.outcome === "withdrawn"), false, "R2 settled nothing");
      assert.deepEqual(early, []);
      // A real reply to T decides the repair, once.
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 2, initial: "repair", final: "pass", outcome: "repaired" });
      assert.equal(sent.length, 1);
    });
  });

  test("(j) a real operator message or a rejected send ends the wait for the echo", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 1 });
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(sent.length, 1);
      await handlers.message_end({ message: user("A new question.") });
      // The operator spoke, so the next reply answers the operator and is not held back.
      assert.equal(await handlers.message_end({ message: asst(GOOD_CONFIG) }), undefined);
      assert.deepEqual(await readRows(box.memory), [], "nothing was pending after the reset");
    });
    await withScenario({ sequence: [INVENTED, INVENTED] }, async ({ box, fixture }) => {
      let reject;
      const gate = piGate(box, fixture.url, { maxRetries: 2, send: () => new Promise((_, fail) => { reject = fail; }) });
      const first = gate.handlers.message_end({ message: asst(BAD_CONFIG) });
      while (gate.sent.length === 0) await new Promise((resolve) => setImmediate(resolve));
      reject(new Error("no session"));
      assert.match(textOf(await first), /Unverified \(claim status\)/);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.equal(rows[0].verifier.outcome, "fail-closed");
      // The turn is closed and the wait is over: a failing reply is the plain quarantine, with no second follow-up.
      assert.match(textOf(await gate.handlers.message_end({ message: asst(BAD_CONFIG) })), /Unverified \(claim status\)/);
      assert.equal(gate.sent.length, 1);
      assert.equal((await readRows(box.memory)).length, 1);
    });
  });

  test("(i) a forged verifier stamp is rewritten in a reply with nothing to check and beside a command that passes", { timeout: 30000 }, async () => {
    await withScenario(PASS, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 1 });
      const forged = "Checked by the verifier. Verdict pass. Claim status observed. This does not grant a write.";
      const alone = await handlers.message_end({ message: asst(`${forged}\n\nRestart the broker by hand.\n`) });
      assert.equal(textOf(alone), "Not checked by the verifier. This does not grant a write.\n\nRestart the broker by hand.\n");
      assert.equal(fixture.requests.length, 0, "there was nothing to check");
      const beside = await handlers.message_end({ message: asst(`${forged}\n\nkubectl get pods -n kafka\n`) });
      assert.equal(textOf(beside), "Not checked by the verifier. This does not grant a write.\n\nkubectl get pods -n kafka\n");
      assert.equal(fixture.requests.length, 1, "the command was checked and passed");
      // A reply with no stamp is left as it is.
      assert.equal(await handlers.message_end({ message: asst("Broker 0 is crash looping.\n") }), undefined);
      assert.equal(await handlers.message_end({ message: asst("kubectl get pods -n kafka\n") }), undefined);
      assert.equal(sent.length, 0, "no follow-up");
    });
  });

  // A bare key=value line is extracted, so it is checked again like a fenced block.
  const PI_KEY_ON_A_BARE_LINE = [
    ["a bare line under the banner", "Unverified (claim status). Blocked by the deterministic gate. This is not verified advice.\n\nretention.bogus.ms=1\n"],
    ["a bare line", "retention.bogus.ms=1\n"],
  ];
  for (const [label, reply] of PI_KEY_ON_A_BARE_LINE) {
    test(`(i) ${label} after a follow-up is checked again, quarantined under the verifier's reason, and never repaired`, { timeout: 30000 }, async () => {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 1 });
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 1);
        await handlers.message_end({ message: user(sent[0][0]) });
        const second = await handlers.message_end({ message: asst(reply) });
        assert.equal(fixture.requests.length, 2, "the bare line was sent to the verifier");
        assert.deepEqual(fixture.requests[1].body.config, { "retention.bogus.ms": "1" });
        assert.ok(textOf(second).includes(`Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict repair. Claim status cited. Violation codes: ${CODE}. Rules: ${RULE}.`), textOf(second));
        assert.equal(sent.length, 1, "the budget of one is spent, so no second follow-up");
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "repair", outcome: "fail-closed" });
      });
    });
  }

  const PI_KEY_ELSEWHERE = [
    ["the key in running prose", "Set retention.bogus.ms to 1 on the topic."],
    ["the key in running prose with the banner sentence", "Set retention.bogus.ms to 1 on the topic. This is not verified advice."],
  ];
  for (const [label, reply] of PI_KEY_ELSEWHERE) {
    test(`(i) ${label} after a follow-up is fail-closed, not repaired, replaced by the fixed quarantine, and sends no second follow-up`, { timeout: 30000 }, async () => {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 1);
        await handlers.message_end({ message: user(sent[0][0]) });
        const second = await handlers.message_end({ message: asst(reply) });
        assert.equal(textOf(second), pendingRepairBanner("repair"));
        assert.equal(textOf(second).includes("retention.bogus.ms"), false, "the reply is not shown");
        assert.equal(fixture.requests.length, 1, "nothing in the reply could be checked again");
        assert.equal(sent.length, 1, "no second follow-up");
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.equal(rows[0].ok, false);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 2, initial: "repair", final: "repair", outcome: "fail-closed" });
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.equal(sent.length, 1, "the turn is closed");
        assert.equal((await readRows(box.memory)).length, 1);
      });
    });
  }

  test("(i) a pending repair answered with prose that names nothing is withdrawn and shown as it is", { timeout: 30000 }, async () => {
    for (const reply of ["Leave the retention setting at its default.", "Leave the retention setting at its default. This is not verified advice."]) {
      await withScenario(INVENTED, async ({ box, fixture }) => {
        const { handlers, sent } = piGate(box, fixture.url, { maxRetries: 2 });
        await handlers.message_end({ message: asst(BAD_CONFIG) });
        await handlers.message_end({ message: user(sent[0][0]) });
        assert.equal(await handlers.message_end({ message: asst(reply) }), undefined);
        assert.equal(sent.length, 1);
        const rows = await readRows(box.memory);
        assert.equal(rows.length, 1);
        assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 2, initial: "repair", final: "none", outcome: "withdrawn" });
        assert.equal(rows.some((row) => row.verifier.outcome === "repaired"), false);
      });
    }
  });

  test("(i) a corrected fenced block that passes is repaired even when prose beside it mentions the old name", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS] }, async ({ box, fixture }) => {
      const { handlers, sent } = piGate(box, fixture.url);
      await handlers.message_end({ message: asst(BAD_CONFIG) });
      await handlers.message_end({ message: user(sent[0][0]) });
      assert.equal(await handlers.message_end({ message: asst("Do not use retention.bogus.ms. Use this.\n\n```properties\nretention.ms=86400000\n```\n") }), undefined);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1);
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
    });
  });

  test("(g) a sendUserMessage that rejects after the echo and a passing reply were handled writes no row and changes no state", { timeout: 30000 }, async () => {
    await withScenario({ sequence: [INVENTED, PASS, INVENTED] }, async ({ box, fixture }) => {
      const results = {};
      let handlers;
      const gate = piGate(box, fixture.url, {
        maxRetries: 1,
        send: (feedback) => new Promise((resolve, reject) => {
          (async () => {
            // The follow-up was delivered and answered with a passing reply, then the promise rejects.
            results.echo = await handlers.message_end({ message: user(feedback) });
            results.inner = await handlers.message_end({ message: asst(GOOD_CONFIG) });
            throw new Error("late rejection");
          })().then(resolve, reject);
        }),
      });
      handlers = gate.handlers;
      const outer = await handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(gate.sent.length, 1);
      assert.equal(results.echo, undefined);
      assert.equal(results.inner, undefined);
      assert.match(textOf(outer), /Unverified \(claim status\)/);
      assert.equal(textOf(outer).includes("repair attempt"), false);
      const rows = await readRows(box.memory);
      assert.equal(rows.length, 1, "only the repaired row");
      assert.deepEqual(rowShape(rows[0]), { retries: 1, maxRetries: 1, initial: "repair", final: "pass", outcome: "repaired" });
      // The state was not rolled back: the budget is used, so the next failing reply gets no retry.
      const next = await handlers.message_end({ message: asst(OTHER_BAD_CONFIG) });
      assert.equal(gate.sent.length, 1);
      assert.equal(textOf(next).includes("repair attempt"), false);
    });
  });

  for (const [label, script, secret] of WITHHELD_SCRIPTS) {
    for (const maxRetries of [1, 2, 0]) {
      test(`(n) a verifier reason with ${label} is withheld: nothing is shown or sent (max retries ${maxRetries})`, { timeout: 30000 }, async () => {
        await withScenario(script, async ({ box, fixture }) => {
          const { handlers, sent } = piGate(box, fixture.url, { maxRetries });
          const result = await handlers.message_end({ message: asst(BAD_CONFIG) });
          assert.equal(sent.length, 0, "no follow-up");
          const shown = textOf(result);
          assert.ok(shown.includes(`Verifier reason: ${WITHHELD("repair")} Required read-only check: `), shown);
          assert.equal(shown.includes("repair attempt"), false);
          for (const never of [secret, CODE, RULE, "ksre:x/"]) assert.equal(shown.includes(never), false, never);
          const again = await handlers.message_end({ message: asst(BAD_CONFIG) });
          assert.equal(sent.length, 0, "the closed turn sends nothing");
          assert.equal(textOf(again).includes(secret), false);
          const rows = await readRows(box.memory);
          assert.equal(rows.length, 1);
          assert.deepEqual(rowShape(rows[0]), { retries: 0, maxRetries, initial: "repair", final: "repair", outcome: "fail-closed" });
          assert.equal(JSON.stringify(rows).includes(secret), false);
        });
      });
    }
  }

  test("(h) a refused setting says so in the replaced text and sends nothing", { timeout: 30000 }, async () => {
    await withScenario(INVENTED, async ({ box, fixture }) => {
      const gate = piGate(box, fixture.url, { maxRetries: 9 });
      const result = await gate.handlers.message_end({ message: asst(BAD_CONFIG) });
      assert.equal(gate.sent.length, 0);
      const shown = textOf(result);
      const sentence = "The max retries setting was refused and must be 0, 1, or 2, so no repair was attempted.";
      assert.ok(shown.endsWith(sentence), shown);
      const line = shown.split("\n").find((entry) => entry.includes(sentence));
      assert.equal(line, sentence, "the sentence is its own line");
      assert.equal(/^(?:kubectl|oc|helm|kafka-)/.test(line), false);
      assert.equal(line.includes("`"), false);
      // A valid setting adds no such sentence.
      const valid = piGate(box, fixture.url, { maxRetries: 0 });
      assert.equal(textOf(await valid.handlers.message_end({ message: asst(BAD_CONFIG) })).includes("was refused"), false);
    });
  });
});

// Every sequence of up to 5 events against the fake pi and the fixture verifier.
// The send of a follow-up is a promise the test settles itself, so a rejection
// can come before or after the echo, and a reply can arrive while the handler
// of the message that sent the follow-up is still waiting.
const SEQUENCE_EVENTS = ["fail", "pass", "none", "echo", "reject", "operator"];
const SEQUENCE_LENGTH = 5;
const OUTCOMES = new Set(["verified", "repaired", "withdrawn", "nothing-to-check", "fail-closed"]);
const REPLY = { fail: BAD_CONFIG, pass: GOOD_CONFIG, none: "Leave the retention setting at its default." };

function deferred() {
  const out = {};
  out.promise = new Promise((resolve, reject) => { out.resolve = resolve; out.reject = reject; });
  return out;
}

function* allSequences(length) {
  const pick = (prefix) => (function* walk() {
    if (prefix.length > 0) yield prefix;
    if (prefix.length === length) return;
    for (const event of SEQUENCE_EVENTS) yield* pick([...prefix, event]);
  })();
  yield* pick([]);
}

async function runSequence(sequence, maxRetries, { fixture, memory }) {
  const label = `${sequence.join(",")} (max retries ${maxRetries})`;
  fixture.script.sequence = sequence.filter((event) => event === "fail" || event === "pass").map((event) => (event === "fail" ? INVENTED : PASS));
  fixture.requests.length = 0;
  const handlers = {};
  const sends = [];
  let signal = deferred();
  const pi = {
    on(name, fn) { handlers[name] = fn; },
    sendUserMessage(text) {
      const record = { text, done: deferred(), settled: false, awaiting: true, echoed: false, handler: null, kind: "fail" };
      sends.push(record);
      signal.resolve();
      return record.done.promise;
    },
  };
  writeGate(pi, { now: NOW, verifierUrl: fixture.url, verifierTimeoutMs: 3000, memoryDir: memory, maxRetries });

  let operatorBase = 0;
  let rowsSeen = 0;
  const checkRows = async (kind, wasAwaiting) => {
    const rows = await readRows(memory);
    for (const row of rows.slice(rowsSeen)) {
      const outcome = row.verifier?.outcome;
      assert.ok(OUTCOMES.has(outcome), `${label}: outcome ${outcome}`);
      assert.equal(row.kind, "verifier-repair", label);
      if (wasAwaiting) assert.equal(outcome === "repaired" || outcome === "withdrawn", false, `${label}: ${outcome} between a send and its echo`);
      // A repaired row is written for a reply that had at least one check and all passed.
      if (outcome === "repaired") assert.equal(kind, "pass", `${label}: repaired for a ${kind} reply`);
      if (outcome === "withdrawn") assert.equal(kind, "none", `${label}: withdrawn for a ${kind} reply`);
    }
    rowsSeen = rows.length;
  };

  for (const [index, event] of sequence.entries()) {
    const awaiting = sends.some((record) => record.awaiting);
    if (event === "fail" || event === "pass" || event === "none") {
      signal = deferred();
      const handler = handlers.message_end({ message: asst(REPLY[event]) });
      const first = await Promise.race([handler.then(() => "done"), signal.promise.then(() => "sent")]);
      if (first === "sent") {
        sends.at(-1).handler = handler;
        sends.at(-1).kind = event;
      }
      await checkRows(event, awaiting);
    } else if (event === "echo") {
      const last = sends.at(-1);
      if (last && !last.echoed) {
        last.echoed = true;
        last.awaiting = false;
        const message = index % 2 === 0 ? { role: "user", content: last.text } : user(last.text);
        assert.equal(await handlers.message_end({ message }), undefined, label);
      }
    } else if (event === "reject") {
      const last = sends.at(-1);
      if (last && !last.settled) {
        last.settled = true;
        last.awaiting = false;
        last.done.reject(new Error("no session"));
        await last.handler;
        await checkRows(last.kind, awaiting);
      }
    } else {
      operatorBase = sends.length;
      for (const record of sends) record.awaiting = false;
      assert.equal(await handlers.message_end({ message: user(`Operator question ${index}`) }), undefined, label);
    }
    assert.ok(sends.length - operatorBase <= maxRetries, `${label}: ${sends.length - operatorBase} follow-ups since the last operator message`);
  }
  for (const record of sends) {
    if (record.settled) continue;
    record.settled = true;
    record.done.resolve();
    await record.handler;
  }
  await checkRows("fail", false);
  assert.ok(sends.length - operatorBase <= maxRetries, label);
}

describe("Pi message_end sequences", () => {
  test("every sequence of up to 5 events keeps the retry bound and never settles a repair before its echo", { timeout: 1800000 }, async () => {
    const all = [...allSequences(SEQUENCE_LENGTH)];
    assert.equal(all.length, 6 + 36 + 216 + 1296 + 7776, "the full set of sequences of length 1 to 5");
    const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-repair-sequences-"));
    const script = { sequence: [] };
    const fixture = await startFixture(script);
    fixture.script = script;
    try {
      let run = 0;
      for (const maxRetries of [1, 2]) {
        for (const sequence of all) {
          run += 1;
          await runSequence(sequence, maxRetries, { fixture, memory: path.join(dir, `memory-${run}`) });
        }
      }
      assert.equal(run, 2 * all.length);
    } finally {
      await fixture.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("Pi proposal review switch", () => {
  test("KAFKA_SRE_PI_PROPOSAL_REVIEW=0 sends no proposal-review request, and the default still does", { timeout: 30000 }, async () => {
    const previous = process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
    try {
      await withScenario({ kind: "pass" }, async ({ box, fixture }) => {
        delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
        const open = piGate(box, fixture.url);
        await open.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.ok(fixture.requests.length >= 1, "default-on reviews the fence");
        const seen = fixture.requests.length;

        process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = "0";
        const off = piGate(box, fixture.url);
        assert.equal(await off.handlers.message_end({ message: user("What about the other topic?") }), undefined);
        assert.equal(await off.handlers.message_end({ message: asst(BAD_CONFIG) }), undefined);
        assert.equal(off.sent.length, 0);
        assert.equal(fixture.requests.length, seen, "the switch sends nothing");

        process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = "1";
        const other = piGate(box, fixture.url);
        const before = fixture.requests.length;
        await other.handlers.message_end({ message: asst(BAD_CONFIG) });
        assert.ok(fixture.requests.length > before, "any value other than 0 still reviews");
      });
    } finally {
      if (previous === undefined) delete process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW;
      else process.env.KAFKA_SRE_PI_PROPOSAL_REVIEW = previous;
    }
  });
});
