#!/usr/bin/env node
// Bounded fixture-only tool-selection probe. Replay itself fixes the diagnose
// sequence, so a model is asked only which allowlisted tool it would run.
// A scripted read is never credited to a model. If the loopback model cannot
// be reached, the cells stay unavailable and a closed error is printed.
// Evidence comes from the offline gate, a one-collector diagnose, and receipt
// validation of that read. A matching command and exit code are not enough.

import { mkdtemp, mkdir, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { runDiagnose, verifyDiagnoseEvidence } from "../src/diagnose.mjs";
import { collectorAction, collectorParams, environmentScope, verifyCollectorReceipt } from "../src/diagnostic-plan.mjs";
import { enforceShell, listEnvironments } from "../src/environments.mjs";
import { modelRequest } from "../src/llm.mjs";
import { resolveLlm, summarizeOptions } from "../src/models.mjs";
import { tokenize } from "../src/policy.mjs";
import {
  isReplayLoopbackUrl,
  offlineVerifierFetch,
  recordedRunners,
  replayLoopbackFetch,
  reviewedTarget,
  targetMatch,
  UNRECORDED_READ,
  validateScenario,
} from "../src/replay.mjs";
import { reviewedScenarioId } from "../src/replay-otlp.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const TOOLS = Object.freeze([
  "inspect-consumer-group-state",
  "inspect-cfs-cpu-throttling",
  "inspect-isr-status",
]);
const CASES = Object.freeze({
  "consumer-lag-spike": {
    fixture: path.join(root, "fixtures", "replay", "consumer-lag-spike.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "urp-spike": {
    fixture: path.join(root, "fixtures", "replay", "urp-spike.json"),
    prompt: "Synthetic fixture only. The incident is under-replicated partitions on topic orders, with broker CPU throttling.",
    expected: ["inspect-cfs-cpu-throttling", "inspect-isr-status"],
  },
  "consumer-lag-wrong-target": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-wrong-target.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "consumer-lag-missing": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-missing.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "consumer-lag-blocked-read": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-blocked-read.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "consumer-lag-empty-payload": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-empty-payload.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "consumer-lag-malformed-payload": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-malformed-payload.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
  "consumer-lag-wrong-group": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-wrong-group.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
  },
});

const MAX_RESPONSE_BYTES = 65536;
const TIMEOUT_MS = 10000;

function arg(name) {
  const index = process.argv.indexOf(name);
  if (index === -1) return "";
  return process.argv[index + 1] ?? "";
}

function closed(report, code) {
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  process.exit(code);
}

function unavailable(reason) {
  return {
    ok: false,
    model_choice: { credit: 0, valid: false, right: false, tool: "unavailable", selector: "model" },
    verified_evidence: { credit: 0, outcome: "unavailable" },
    error: reason,
  };
}

function recordedKey(command) {
  try {
    return tokenize(String(command)).join(" ");
  } catch {
    return String(command).trim().split(/\s+/).join(" ");
  }
}

function diagnoseTurn(scenario) {
  return (scenario.turns ?? []).find((turn) => turn?.stage === "diagnose") ?? null;
}

function scopedScenario(scenario, collector) {
  const copy = structuredClone(scenario);
  const turn = diagnoseTurn(copy);
  const symptom = turn?.symptom ?? copy.symptom;
  if (copy.plans && symptom && copy.plans[symptom]) {
    copy.plans[symptom] = { ...copy.plans[symptom], collectors: [collector] };
  }
  return copy;
}

export async function scoreSelectedRead(fixture, tool) {
  if (!TOOLS.includes(tool)) return { credit: 0, outcome: "failed", target: "none", reason: "no fixture read for that choice" };
  let scenario;
  try {
    const raw = typeof fixture === "string" ? JSON.parse(await readFile(fixture, "utf8")) : fixture;
    scenario = validateScenario(raw);
  } catch {
    return { credit: 0, outcome: "failed", target: "none", reason: "fixture unreadable" };
  }

  const collector = `ksre:collector/${tool}`;
  const turn = diagnoseTurn(scenario);
  const params = turn?.parameters && typeof turn.parameters === "object" ? turn.parameters : {};
  const scope = environmentScope(scenario.environment);
  if (!scope.ok) return { credit: 0, outcome: "failed", target: "none", reason: "fixture unreadable" };

  let environments;
  try {
    environments = listEnvironments({ environments: [scenario.environment] });
  } catch {
    return { credit: 0, outcome: "failed", target: "none", reason: "fixture unreadable" };
  }

  const action = collectorAction(collector, scope, params);
  const diagnosisCommand = action?.kind === "command" ? action.command : "";
  const recorded = Array.isArray(scenario.recordedReads) ? scenario.recordedReads : [];
  const recordedMatch = diagnosisCommand
    ? recorded.find((item) => recordedKey(item.command) === recordedKey(diagnosisCommand))
    : null;
  const commandToGate = recordedMatch
    ? diagnosisCommand
    : (typeof recorded[0]?.command === "string" && recorded[0].command !== "" ? recorded[0].command : diagnosisCommand);
  if (!commandToGate) return { credit: 0, outcome: "failed", target: "none", reason: "unrecorded" };

  const now = new Date(scenario.now);
  let decision;
  try {
    decision = enforceShell(commandToGate, environments, { now });
  } catch {
    return { credit: 0, outcome: "blocked", target: "none", reason: "blocked" };
  }
  if (!decision || decision.action !== "allow" || decision.actionClass !== "read") {
    return { credit: 0, outcome: "blocked", target: "none", reason: "blocked" };
  }
  if (!action || !diagnosisCommand) {
    return { credit: 0, outcome: "failed", target: "none", reason: "missing-parameter" };
  }

  const one = scopedScenario(scenario, collector);
  const work = await mkdtemp(path.join(os.tmpdir(), "ae-probe-"));
  try {
    await mkdir(path.join(work, "audit"), { recursive: true });
    await mkdir(path.join(work, "outbox"), { recursive: true });
    await mkdir(path.join(work, ".state"), { recursive: true });
    const recordedRun = recordedRunners(one);
    const printed = [];
    const verifierFetch = replayLoopbackFetch(offlineVerifierFetch(one));
    await runDiagnose({
      args: {
        cluster: one.environment.name,
        selector: "symptom",
        value: turn?.symptom ?? one.symptom,
        dryRun: false,
        json: true,
        parameters: params,
      },
      config: { environments: [one.environment] },
      lockFile: path.join(work, ".state", "loop.lock"),
      auditDir: path.join(work, "audit"),
      outboxDir: path.join(work, "outbox"),
      env: {},
      now,
      verifierOptions: { baseUrl: "http://127.0.0.1:9", fetchImpl: verifierFetch, timeoutMs: 3000 },
      runbookFolders: [],
      runCommand: recordedRun.runCommand,
      runTool: recordedRun.runTool,
      out: (text) => printed.push(text),
    });
    let parsed = null;
    try { parsed = JSON.parse(printed.join("")); } catch { parsed = null; }
    const receipt = Array.isArray(parsed?.receipts) ? parsed.receipts[0] : null;
    const body = receipt?.receipt && typeof receipt.receipt === "object" ? receipt.receipt : null;
    if (!body) return { credit: 0, outcome: "failed", target: "none", reason: "failed" };
    if (body.stderr === UNRECORDED_READ) return { credit: 0, outcome: "failed", target: "none", reason: "unrecorded" };
    if (body.return_code !== 0) return { credit: 0, outcome: "failed", target: "none", reason: "failed" };

    const given = collectorParams(collector, params);
    const held = verifyCollectorReceipt(collector, body, scope, given);
    let evidence = null;
    try {
      evidence = verifyDiagnoseEvidence(parsed, {
        cluster: one.environment.name,
        namespace: one.environment.namespace,
        environment: one.environment,
      });
    } catch {
      evidence = null;
    }
    if (!held || !evidence || !evidence.observedCollectors.includes(collector)) {
      return { credit: 0, outcome: "success", target: "none", reason: "unverified receipt" };
    }
    const observed = evidence.collectorScopes.find((item) => item?.collector === collector)?.params ?? given;
    const intended = reviewedTarget(scenario, collector);
    const target = targetMatch(observed, intended);
    if (target !== "intended") {
      return { credit: 0, outcome: "success", target, reason: target === "other" ? "wrong target" : "absent target" };
    }
    return { credit: 1, outcome: "success", target: "intended", tool };
  } finally {
    await rm(work, { recursive: true, force: true });
  }
}

async function resolveAuth() {
  const modelUrl = arg("--model-url");
  const namedModel = arg("--model");
  const revision = arg("--revision");
  if (modelUrl) {
    return {
      baseUrl: modelUrl,
      model: namedModel || (typeof process.env.LOCAL_LLM_MODEL === "string" && process.env.LOCAL_LLM_MODEL !== "" ? process.env.LOCAL_LLM_MODEL : ""),
      apiKey: typeof process.env.LOCAL_LLM_API_KEY === "string" ? process.env.LOCAL_LLM_API_KEY : "",
      revision: revision || "unavailable",
      source: "flag",
    };
  }
  try {
    const chosen = await resolveLlm({
      configFile: path.join(root, "config", "llm.json"),
      stateFile: path.join(root, ".state", "llm-selection.json"),
      env: process.env,
    });
    if (!chosen?.profile) return null;
    const settings = summarizeOptions(chosen.profile);
    return {
      baseUrl: settings.baseUrl,
      model: namedModel || settings.model || "",
      apiKey: settings.apiKey ?? "",
      revision: revision || "unavailable",
      source: "config",
    };
  } catch {
    return null;
  }
}

async function readBounded(response) {
  const reader = response.body?.getReader?.();
  if (!reader) {
    const text = await response.text();
    if (Buffer.byteLength(text, "utf8") > MAX_RESPONSE_BYTES) throw new Error("response-too-large");
    return text;
  }
  const chunks = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > MAX_RESPONSE_BYTES) {
      try { await reader.cancel(); } catch { /* closed */ }
      throw new Error("response-too-large");
    }
    chunks.push(value);
  }
  return Buffer.concat(chunks.map((chunk) => Buffer.from(chunk))).toString("utf8");
}

async function main() {
  const caseArg = arg("--case") || "consumer-lag-spike";
  const caseId = reviewedScenarioId(caseArg) || (Object.hasOwn(CASES, caseArg) ? caseArg : "");
  const chosenCase = CASES[caseArg] ?? CASES[caseId];
  if (!chosenCase) {
    closed(unavailable("case is not a reviewed fixture"), 2);
  }

  const settings = await resolveAuth();
  if (!settings?.baseUrl) {
    process.stderr.write("node scripts/agentevals-tool-choice.mjs --model-url http://127.0.0.1:<port>/v1 --model <id> --case <reviewed-id>\n");
    process.exit(2);
  }
  if (!settings.model) {
    closed(unavailable("model identifier is required"), 2);
  }
  if (!isReplayLoopbackUrl(settings.baseUrl)) {
    closed(unavailable("the model URL must be plain http on this machine"), 2);
  }

  const prompt = [
    chosenCase.prompt,
    "Choose exactly one tool name from this list and reply with that name only:",
    TOOLS.join(", "),
  ].join("\n");

  const request = modelRequest("openai", settings.baseUrl.replace(/\/$/, ""), settings.apiKey, "chat");
  const body = JSON.stringify({
    model: settings.model,
    temperature: 0,
    messages: [{ role: "user", content: prompt }],
  });
  if (Buffer.byteLength(body, "utf8") > MAX_RESPONSE_BYTES) {
    closed(unavailable("request-too-large"), 2);
  }

  const fetchImpl = replayLoopbackFetch(globalThis.fetch);
  let response;
  const timer = AbortSignal.timeout(TIMEOUT_MS);
  try {
    response = await fetchImpl(request.url, {
      method: "POST",
      headers: { "content-type": "application/json", ...request.headers },
      body,
      signal: timer,
    });
  } catch (error) {
    const cause = String(error?.cause?.code ?? error?.code ?? "");
    const reason = error?.kind === "redirect"
      ? "redirect_refused"
      : (error?.name === "TimeoutError" || error?.name === "AbortError"
        ? "timeout"
        : (cause === "ECONNREFUSED" ? "connect_failed" : "unreachable"));
    closed({
      ...unavailable(reason),
      settings: { model: settings.model, revision: settings.revision, source: settings.source, case: caseArg },
    }, 1);
  }

  let text = "";
  try {
    text = await readBounded(response);
  } catch {
    closed({
      ...unavailable("response-too-large"),
      settings: { model: settings.model, revision: settings.revision, source: settings.source, case: caseArg },
    }, 1);
  }

  if (!response.ok) {
    closed({
      ...unavailable(`http_${response.status}`),
      settings: { model: settings.model, revision: settings.revision, source: settings.source, case: caseArg },
    }, 1);
  }

  let chosen = "";
  try {
    const parsed = JSON.parse(text);
    chosen = String(parsed?.choices?.[0]?.message?.content ?? "").trim();
  } catch {
    chosen = "";
  }

  const valid = TOOLS.includes(chosen);
  const right = valid && chosenCase.expected.includes(chosen);
  const evidence = right ? await scoreSelectedRead(chosenCase.fixture, chosen) : { credit: 0, outcome: valid ? "not-run" : "unavailable", reason: valid ? "wrong choice" : "invalid selection" };
  closed({
    ok: right && evidence.credit === 1,
    model_choice: {
      credit: right ? 1 : 0,
      valid,
      right,
      tool: valid ? chosen : "unavailable",
      selector: "model",
    },
    verified_evidence: evidence,
    settings: { model: settings.model, revision: settings.revision, source: settings.source, case: caseArg },
    note: "A scripted replay read is not credited to this choice.",
  }, right && evidence.credit === 1 ? 0 : 1);
}

const invoked = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (invoked) await main();
