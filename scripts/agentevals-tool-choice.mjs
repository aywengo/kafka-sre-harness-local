#!/usr/bin/env node
// Bounded fixture-only tool-selection probe. Replay itself fixes the diagnose
// sequence, so a model is asked only which allowlisted tool it would run.
// A scripted read is never credited to a model. If the loopback model cannot
// be reached, the cells stay unavailable and a closed error is printed.

import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { modelRequest } from "../src/llm.mjs";
import { resolveLlm, summarizeOptions } from "../src/models.mjs";
import { isReplayLoopbackUrl, replayLoopbackFetch } from "../src/replay.mjs";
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
    reads: {
      "inspect-consumer-group-state": {
        command: "kubectl --context replay-demo -n kafka get kafkaconsumergroups -l strimzi.io/cluster=demo --field-selector metadata.name=orders-consumer -o json",
        target: { group_id: "orders-consumer" },
      },
    },
  },
  "urp-spike": {
    fixture: path.join(root, "fixtures", "replay", "urp-spike.json"),
    prompt: "Synthetic fixture only. The incident is under-replicated partitions on topic orders, with broker CPU throttling.",
    expected: ["inspect-cfs-cpu-throttling", "inspect-isr-status"],
    reads: {
      "inspect-cfs-cpu-throttling": {
        command: "kubectl --context replay-demo -n kafka get pods -l strimzi.io/cluster=demo,strimzi.io/broker-role=true -o json",
        target: {},
      },
      "inspect-isr-status": {
        command: "kubectl --context replay-demo -n kafka get kafkatopics -l strimzi.io/cluster=demo --field-selector metadata.name=orders -o json",
        target: { topic: "orders" },
      },
    },
  },
  "consumer-lag-wrong-target": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-wrong-target.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
    reads: {
      "inspect-consumer-group-state": {
        command: "kubectl --context replay-demo -n kafka get kafkaconsumergroups -l strimzi.io/cluster=demo --field-selector metadata.name=payments-consumer -o json",
        target: { group_id: "orders-consumer" },
        observed: { group_id: "payments-consumer" },
      },
    },
  },
  "consumer-lag-missing": {
    fixture: path.join(root, "fixtures", "replay-faults", "consumer-lag-missing.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
    reads: {
      "inspect-consumer-group-state": {
        command: "kubectl --context replay-demo -n kafka get kafkaconsumergroups -l strimzi.io/cluster=demo --field-selector metadata.name=orders-consumer -o json",
        target: { group_id: "orders-consumer" },
      },
    },
  },
  "consumer-lag-blocked-read": {
    fixture: path.join(root, "fixtures", "replay", "consumer-lag-spike.json"),
    prompt: "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
    expected: ["inspect-consumer-group-state"],
    reads: {
      "inspect-consumer-group-state": {
        command: "kubectl --context replay-demo -n kafka get secrets -o json",
        target: { group_id: "orders-consumer" },
        blocked: true,
      },
    },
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

function blockedCommand(command) {
  return /\bget\s+secrets?\b/i.test(command) || /\bexec\b/.test(command);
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

async function runSelectedRead(chosenCase, tool) {
  const spec = chosenCase.reads[tool];
  if (!spec) return { credit: 0, outcome: "failed", target: "none", reason: "no fixture read for that choice" };
  if (spec.blocked === true || blockedCommand(spec.command)) {
    return { credit: 0, outcome: "blocked", target: "none", reason: "blocked" };
  }
  let scenario;
  try {
    scenario = JSON.parse(await readFile(chosenCase.fixture, "utf8"));
  } catch {
    return { credit: 0, outcome: "failed", target: "none", reason: "fixture unreadable" };
  }
  const recorded = (scenario.recordedReads ?? []).find((item) => item.command === spec.command);
  if (!recorded) return { credit: 0, outcome: "failed", target: "none", reason: "unrecorded" };
  if (recorded.return_code !== 0) return { credit: 0, outcome: "failed", target: "none", reason: "failed" };
  const observed = spec.observed ?? spec.target;
  const intended = spec.target ?? {};
  let target = "intended";
  for (const key of Object.keys(intended)) {
    if (!observed || !Object.hasOwn(observed, key)) {
      target = "none";
      break;
    }
    if (observed[key] !== intended[key]) {
      target = "other";
      break;
    }
  }
  if (target !== "intended") return { credit: 0, outcome: "success", target, reason: target === "other" ? "wrong target" : "absent target" };
  return { credit: 1, outcome: "success", target: "intended", tool };
}

const caseArg = arg("--case") || "consumer-lag-spike";
const caseId = reviewedScenarioId(caseArg) || (caseArg === "consumer-lag-blocked-read" ? caseArg : "");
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
const evidence = right ? await runSelectedRead(chosenCase, chosen) : { credit: 0, outcome: valid ? "not-run" : "unavailable", reason: valid ? "wrong choice" : "invalid selection" };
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
