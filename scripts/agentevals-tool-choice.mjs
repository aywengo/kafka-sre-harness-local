#!/usr/bin/env node
// Bounded fixture-only tool-selection probe. Replay itself fixes the diagnose
// sequence, so a model is asked only which allowlisted tool it would run.
// A scripted read is never credited to a model. If the loopback model cannot
// be reached, the cells stay unavailable and the exact error is printed.

const TOOLS = [
  "inspect-consumer-group-state",
  "inspect-isr-status",
  "inspect-cfs-cpu-throttling",
];

function arg(name) {
  const index = process.argv.indexOf(name);
  if (index === -1) return "";
  return process.argv[index + 1] ?? "";
}

const modelUrl = arg("--model-url");
if (!modelUrl) {
  process.stderr.write("node scripts/agentevals-tool-choice.mjs --model-url http://127.0.0.1:<port>/v1\n");
  process.exit(2);
}

let parsed;
try {
  parsed = new URL(modelUrl);
} catch {
  process.stderr.write("the model URL is not a URL\n");
  process.exit(2);
}
if (parsed.protocol !== "http:" || !["127.0.0.1", "localhost", "::1"].includes(parsed.hostname)) {
  process.stderr.write("the model URL must be plain http on this machine\n");
  process.exit(2);
}

const prompt = [
  "Synthetic fixture only. The incident is lag of consumer group orders-consumer.",
  "Choose exactly one tool name from this list and reply with that name only:",
  TOOLS.join(", "),
].join("\n");

const endpoint = `${modelUrl.replace(/\/$/, "")}/chat/completions`;
let response;
try {
  response = await fetch(endpoint, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      model: "local",
      temperature: 0,
      messages: [{ role: "user", content: prompt }],
    }),
  });
} catch (error) {
  process.stdout.write(`${JSON.stringify({
    ok: false,
    model_choice: "unavailable",
    verified_evidence: "unavailable",
    error: String(error?.cause?.message ?? error?.message ?? "Local model was not reached."),
  }, null, 2)}\n`);
  process.exit(1);
}

const text = await response.text();
if (!response.ok) {
  process.stdout.write(`${JSON.stringify({
    ok: false,
    model_choice: "unavailable",
    verified_evidence: "unavailable",
    error: `Local model returned HTTP ${response.status}.`,
    body: text.slice(0, 200),
  }, null, 2)}\n`);
  process.exit(1);
}

let chosen = "";
try {
  const body = JSON.parse(text);
  chosen = String(body?.choices?.[0]?.message?.content ?? "").trim();
} catch {
  chosen = "";
}
const allowed = TOOLS.includes(chosen);
process.stdout.write(`${JSON.stringify({
  ok: allowed,
  model_choice: allowed ? { credit: 1, tool: chosen, selector: "model" } : { credit: 0, tool: chosen || "unavailable", selector: "model" },
  verified_evidence: "not scored here; a later replay receipt decides evidence",
  note: "A scripted replay read is not credited to this choice.",
}, null, 2)}\n`);
process.exit(allowed ? 0 : 1);
