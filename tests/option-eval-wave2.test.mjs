// Wave 2 of the option scorer: the config file on disk, the /systemone
// adapter, scores a model writes itself, the <ASK_OPTIONS> block in Pi, the
// two lines on the Claude Code hook's ask, and the options command.
//
// No model is called. A backend is a stub passed as fetchImpl or a server on
// 127.0.0.1, and the verifier is the loopback fixture. Every key is built at
// run time.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import writeGate, { formatVerifiedAskChoices as gateVerifiedChoices } from "../.pi/extensions/write-gate.js";
import {
  ASK_OPTIONS_FORBIDDEN_KEYS,
  BLOCKED_MARK,
  MAX_ASK_OPTIONS,
  MAX_ASK_OPTIONS_BYTES,
  askOptionsJson,
  askOptionsNotScored,
  evaluateAskOptions,
  extractAskOptions,
  formatAskOptionsCard,
  formatVerifiedAskChoices,
  plannedCollectors,
  stripAskOptions,
  validateAskOptions,
} from "../src/ask-options.mjs";
import { receiptHash } from "../src/diagnostic-plan.mjs";
import { listEnvironments } from "../src/environments.mjs";
import { loadModelEnv } from "../src/models.mjs";
import {
  DEFAULT_OPTION_EVAL_TIMEOUT_MS,
  JEV_DEFAULT_BASE_URL,
  JEV_DEFAULT_MODEL,
  MAX_OPTION_EVAL_FILE_BYTES,
  OPTION_EVAL_KEYS,
  defaultOptionEvalConfig,
  loadOptionEvalConfig,
  parseOptionEvalConfig,
  resolveOptionScorerOptions,
} from "../src/option-eval-config.mjs";
import { RISK_PROBES, SOLVES_PROBES, scoreAskOption } from "../src/option-scorer.mjs";
import { sanitizeNoteTakerProse } from "../src/prose-gate.mjs";
import { OPTION_SCORE_NOTE, hasForgedClaim, proposalsAreQuarantined, reviewVisibleText, scrubClaims } from "../src/verifier-proposals.mjs";
import { verifyGatedCommand } from "../src/verifier-execution.mjs";
import { topic } from "./gitops-fixture.mjs";
import { planScript, startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DASH = "—";
const NOW = new Date("2026-12-02T00:00:00Z");
const TODAY = new Date().toISOString().slice(0, 10);

// Never a literal: a key is put together when the test runs.
const KEY = ["SYNTHETIC", "OPTION", "EVAL", "KEY", "0123456789"].join("-");
const KEY_ENV = ["OPTION", "EVAL", "TEST", "KEY"].join("_");
const REMOTE_SYSTEMONE = "https://scorer.invalid/v1/systemone";
const DOWN_URL = "http://127.0.0.1:1";

const BROKER = "ksre:collector/inspect-broker-health";
const STORAGE = "ksre:collector/inspect-storage-status";
const ISR = "ksre:collector/inspect-isr-status";
const SYMPTOM = "ksre:symptom/under-replicated-partitions";

// Contexts no kubeconfig holds.
function environmentList(verifiedAt = "2026-12-01") {
  return [
    { name: "lab", trust: "allow-all", kubeContext: "ctx-options-lab", namespace: "kafka", kafka: "lab", ownership: { verifiedAt, gitopsManaged: false } },
    { name: "held", trust: "ask", kubeContext: "ctx-options-held", namespace: "kafka", ownership: { verifiedAt, gitopsManaged: false } },
    { name: "gitops", trust: "ask", kubeContext: "ctx-options-gitops", namespace: "kafka", ownership: { verifiedAt, gitopsManaged: true, gitopsController: "argocd" } },
    { name: "prod", trust: "read-only", kubeContext: "ctx-options-prod", namespace: "kafka", ownership: { verifiedAt, gitopsManaged: false } },
  ];
}
const ENVS = listEnvironments({ environments: environmentList() });

const READ = "kubectl --context ctx-options-lab -n kafka get pods";
const READ_EVENTS = "kubectl --context ctx-options-lab -n kafka get events";
const LAB_WRITE = "kubectl --context ctx-options-lab -n kafka delete pod lab-broker-0";
const HELD_WRITE = "kubectl --context ctx-options-held -n kafka annotate pod x a=b";
const DENIED = "kubectl --context ctx-options-prod -n kafka delete pod x";
const REDIRECTED = "kubectl --context ctx-options-gitops -n kafka patch kafka demo --type merge -p {}";

const PASS = async () => ({ checked: true, execute: true, verdict: "pass", reason: "", sent: true });
const NOT_OURS = async () => ({ checked: false, execute: true });
const BLOCKS = async () => ({ checked: true, execute: false, verdict: "block", reason: "Verifier verdict block. The flag is not known.", sent: true });

// The model backends are stubs. Anything that would leave this machine fails the test.
const realFetch = globalThis.fetch;
// Every fetch this process makes, refused ones included.
let fetches = 0;
globalThis.fetch = async (input, init) => {
  fetches += 1;
  const host = new URL(typeof input === "string" || input instanceof URL ? String(input) : input.url).hostname;
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "[::1]") throw new Error("a test tried to reach a host that is not loopback");
  return realFetch(input, init);
};

async function tempDir(label) {
  return mkdtemp(path.join(tmpdir(), `kafka-sre-wave2-${label}-`));
}

function runNode(args, { input = "", env = {}, cwd = root, timeoutMs = 60000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { cwd, env: { PATH: process.env.PATH, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${args.slice(0, 3).join(" ")} timed out\n${stderr}`));
    }, timeoutMs);
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => { clearTimeout(timer); resolve({ code, stdout, stderr }); });
    child.stdin.on("error", () => undefined);
    child.stdin.end(input);
  });
}

// A stub of the /systemone endpoint as a fetchImpl. pick(id) is the noul it answers for a probe.
function systemOneStub(pick = () => 0.5, reply = null) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push({ url: String(url), init, body });
    if (reply) return reply;
    return { status: 200, json: async () => ({ answers: Object.fromEntries(Object.keys(body.questions).map((id) => [id, { noul: pick(id) }])) }) };
  };
  return { calls, fetchImpl };
}

// The same endpoint on 127.0.0.1, for the CLI as a subprocess.
async function systemOneServer() {
  const requests = [];
  const server = createServer((req, res) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      requests.push({ url: req.url, authorization: req.headers.authorization ?? "", body });
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ answers: Object.fromEntries(Object.keys(body.questions).map((id) => [id, { noul: 0.5 }])) }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}/systemone`,
    requests,
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

// ---- 1. config/option-eval.json ---------------------------------------------------------------------------

test("the example config is the default: the rules alone, on for every surface", async () => {
  const expected = { enabled: true, backend: "deterministic", timeoutMs: DEFAULT_OPTION_EVAL_TIMEOUT_MS };
  assert.equal(DEFAULT_OPTION_EVAL_TIMEOUT_MS, 1500);
  assert.deepEqual(await loadOptionEvalConfig(path.join(root, "config", "option-eval.example.json")), expected);
  assert.deepEqual(defaultOptionEvalConfig(), expected);
  // No file is the default too, and the default cannot be changed for the next caller.
  const dir = await tempDir("config");
  const first = await loadOptionEvalConfig(path.join(dir, "absent.json"));
  first.backend = "jev";
  assert.deepEqual(await loadOptionEvalConfig(path.join(dir, "absent.json")), expected);
  assert.deepEqual(resolveOptionScorerOptions(expected, {}), { enabled: true, backend: "deterministic", timeoutMs: 1500, apiKey: "" });
  assert.deepEqual(OPTION_EVAL_KEYS, ["enabled", "backend", "timeoutMs", "baseUrl", "model", "allowRemote", "apiKeyEnv", "calibrationFile", "probeConcurrency", "uncertaintyBand"]);
  // The real file is the operator's own and is never in the checkout.
  assert.match(await readFile(path.join(root, ".gitignore"), "utf8"), /^config\/\*\.json$|^config\/option-eval\.json$/m);
});

test("the config is read strictly, and an error never repeats what the file held", async () => {
  const jev = { enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: KEY_ENV };
  const local = { enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1", model: "local-model" };
  const refused = [
    [{}, /"enabled" must be true or false/],
    [{ enabled: "yes" }, /"enabled" must be true or false/],
    [[], /must be a JSON object/],
    [null, /must be a JSON object/],
    [{ enabled: true, backend: "gpt" }, /"backend" must be one of: deterministic, local-logprobs, jev/],
    [{ enabled: true, timeoutMs: 49 }, /"timeoutMs" must be a whole number from 50 to 15000/],
    [{ enabled: true, timeoutMs: 15001 }, /"timeoutMs"/],
    [{ enabled: true, timeoutMs: 100.5 }, /"timeoutMs"/],
    [{ enabled: true, apiKey: KEY }, /do not put an API key in the file/],
    [{ enabled: true, [`sneaky${KEY}`]: 1 }, /a field that is not one of/],
    [{ enabled: true, apiKeyEnv: `not a name ${KEY}` }, /"apiKeyEnv" is the name of an environment variable, not a key/],
    [{ enabled: true, allowRemote: "true" }, /"allowRemote" must be true or false/],
    [{ enabled: true, model: `bad model ${KEY}` }, /"model" must be a model name/],
    [{ enabled: true, baseUrl: `not a url ${KEY}` }, /"baseUrl" is not a URL/],
    [{ enabled: true, baseUrl: `ftp://scorer.invalid/${KEY}` }, /"baseUrl" must be http or https/],
    [{ enabled: true, baseUrl: `https://user:${KEY}@scorer.invalid/v1` }, /must not contain a user name or password/],
    [{ ...jev, allowRemote: false }, /needs "allowRemote": true/],
    [{ enabled: true, backend: "jev", allowRemote: true }, /needs "apiKeyEnv"/],
    [{ ...jev, baseUrl: "http://scorer.invalid/v1/systemone" }, /"baseUrl" must be https for the "jev" backend/],
    [{ ...local, baseUrl: undefined }, /every field must be a plain value|needs "baseUrl"/],
    [{ enabled: true, backend: "local-logprobs", model: "m" }, /needs "baseUrl"/],
    [{ enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1" }, /needs "model"/],
    [{ ...local, baseUrl: "https://scorer.invalid/v1" }, /"baseUrl" must be on this machine \(loopback\) for the "local-logprobs" backend/],
    [Object.defineProperty({ enabled: true }, "backend", { get() { throw new Error("a getter was called"); }, enumerable: true }), /every field must be a plain value/],
    [new (class Config { constructor() { this.enabled = true; } })(), /must be a plain object/],
  ];
  for (const [value, pattern] of refused) {
    assert.throws(() => parseOptionEvalConfig(value), (error) => {
      assert.match(error.message, /^option-eval config: /);
      assert.match(error.message, pattern);
      assert.equal(error.message.includes(KEY), false, "the value is not repeated");
      return true;
    });
  }

  // What passes, and the defaults of the jev backend.
  assert.deepEqual(parseOptionEvalConfig(jev), { enabled: true, backend: "jev", timeoutMs: 1500, baseUrl: JEV_DEFAULT_BASE_URL, model: JEV_DEFAULT_MODEL, allowRemote: true, apiKeyEnv: KEY_ENV });
  assert.equal(JEV_DEFAULT_BASE_URL.endsWith("/systemone"), true);
  assert.equal(JEV_DEFAULT_MODEL, "jev-latest");
  assert.deepEqual(parseOptionEvalConfig({ ...local, timeoutMs: 50 }), { ...local, timeoutMs: 50 });
  // A backend that is switched off is not held to what it would need when on.
  assert.deepEqual(parseOptionEvalConfig({ enabled: false, backend: "jev" }), { enabled: false, backend: "jev", timeoutMs: 1500, baseUrl: JEV_DEFAULT_BASE_URL, model: JEV_DEFAULT_MODEL });

  // The file: not JSON, too long, a folder. JSON.parse would quote the text, so its message is not passed on.
  const dir = await tempDir("config-files");
  const put = async (name, text) => {
    const file = path.join(dir, name);
    await writeFile(file, text, "utf8");
    return file;
  };
  const quiet = (pattern) => (error) => {
    assert.match(error.message, pattern);
    assert.equal(error.message.includes(KEY), false);
    return true;
  };
  await assert.rejects(() => put("broken.json", `{ "enabled": true, "apiKey": "${KEY}" `).then(loadOptionEvalConfig), quiet(/^option-eval config: the file is not valid JSON\.$/));
  await assert.rejects(() => put("key.json", JSON.stringify({ enabled: true, apiKey: KEY })).then(loadOptionEvalConfig), quiet(/do not put an API key in the file/));
  await assert.rejects(() => put("long.json", JSON.stringify({ enabled: true, model: "m".repeat(MAX_OPTION_EVAL_FILE_BYTES) })).then(loadOptionEvalConfig), quiet(/it is longer than 16384 bytes/));
  await assert.rejects(() => loadOptionEvalConfig(dir), quiet(/it is not a regular file/));
  assert.deepEqual(await put("ok.json", JSON.stringify({ enabled: false })).then(loadOptionEvalConfig), { enabled: false, backend: "deterministic", timeoutMs: 1500 });
});

test("a local-logprobs backend in the config file is loopback only, and a remote one sends nothing", async () => {
  const dir = await tempDir("local-only");
  const local = { enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1", model: "local-model" };
  // Hosts that are not this machine, over http and https, two of them made to look local.
  const remotes = [
    "http://scorer.invalid/v1",
    "https://scorer.invalid/v1",
    "http://192.0.2.10:9/v1",
    "https://192.0.2.10/v1",
    "http://[2001:db8::1]:9/v1",
    "http://127.0.0.1.scorer.invalid/v1",
    "https://localhost.scorer.invalid/v1",
  ];
  const before = fetches;
  let count = 0;
  for (const baseUrl of remotes) {
    for (const enabled of [true, false]) {
      for (const allowRemote of [undefined, false, true]) {
        const value = { ...local, enabled, baseUrl };
        if (allowRemote !== undefined) value.allowRemote = allowRemote;
        const where = JSON.stringify(value);
        const refusedQuietly = (error) => {
          assert.match(error.message, /^option-eval config: /, where);
          assert.match(error.message, allowRemote === true
            ? /the "local-logprobs" backend is a model on this machine, so it does not take "allowRemote": true\.$/
            : /"baseUrl" must be on this machine \(loopback\) for the "local-logprobs" backend\.$/, where);
          assert.equal(/scorer|192\.0|2001|https?:/.test(error.message), false, "the URL is not repeated");
          return true;
        };
        assert.throws(() => parseOptionEvalConfig(value), refusedQuietly);
        // What a hand-made config would resolve to is refused the same way: no scorer settings come out.
        assert.throws(() => resolveOptionScorerOptions(value, { [KEY_ENV]: KEY }), refusedQuietly);
        count += 1;
        const file = path.join(dir, `remote-${count}.json`);
        await writeFile(file, JSON.stringify(value), "utf8");
        await assert.rejects(() => loadOptionEvalConfig(file), refusedQuietly);
      }
    }
  }
  // allowRemote: true is refused on this backend even beside a loopback URL.
  assert.throws(() => parseOptionEvalConfig({ ...local, allowRemote: true }), /does not take "allowRemote": true/);
  assert.throws(() => parseOptionEvalConfig({ enabled: false, backend: "local-logprobs", allowRemote: true }), /does not take "allowRemote": true/);
  // Loopback is what passes.
  for (const baseUrl of ["http://127.0.0.1:9/v1", "http://localhost:9/v1", "http://[::1]:9/v1", "https://127.0.0.1:9/v1"]) {
    assert.deepEqual(parseOptionEvalConfig({ ...local, baseUrl }), { ...local, baseUrl, timeoutMs: 1500 });
    assert.equal(parseOptionEvalConfig({ ...local, baseUrl, allowRemote: false }).allowRemote, false);
    assert.equal(Object.hasOwn(resolveOptionScorerOptions({ ...local, baseUrl }, {}), "allowRemote"), false);
  }

  // On every surface such a file chooses no backend: Pi and the hook score with the rules alone, and options stops.
  const remoteFile = path.join(dir, "remote.json");
  await writeFile(remoteFile, JSON.stringify({ ...local, baseUrl: "https://scorer.invalid/v1", allowRemote: true }), "utf8");
  await withPi(async ({ load }) => {
    const { handlers } = load({ optionEvalConfigFile: remoteFile });
    const shown = shownText(await handlers.message_end(assistant(block(THREE))));
    assert.match(shown, /3 options checked/);
    assert.match(shown, /^ {3}Risk: {3}\d{1,3}% /m);
    const asked = [];
    const decision = await handlers.tool_call({ toolName: "bash", input: { command: HELD_WRITE } }, { hasUI: true, ui: { confirm: async (title, text) => { asked.push(text); return false; } } });
    assert.equal(decision?.block, true);
    assert.match(asked[0], /\n\nRisk: {3}\d{1,3}% \([A-Z]+\) — [^\n]+\nSolves: \d{1,3}% /);
  });
  assert.equal(fetches, before, "0 fetches: nothing was sent to any host");

  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments: environmentList(TODAY) }), "utf8");
  const optionsFile = path.join(dir, "options.json");
  await writeFile(optionsFile, JSON.stringify(THREE), "utf8");
  const stopped = await runNode(["src/cli.mjs", "options", "--cluster", "lab", "--config", config, "--file", optionsFile, "--option-eval-config", remoteFile], {
    env: { KAFKA_SRE_VERIFIER_URL: DOWN_URL, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "200" },
  });
  assert.equal(stopped.code, 1);
  assert.equal(stopped.stdout, "");
  assert.match(stopped.stderr, /^option-eval config: the "local-logprobs" backend is a model on this machine, so it does not take "allowRemote": true\.$/m);
  assert.equal(stopped.stderr.includes("scorer.invalid"), false);
});

test("the scorer's key comes from the variable the config names, and from nowhere else", async () => {
  const jev = { enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: KEY_ENV };
  const other = ["OTHER", "MODEL", "KEY"].join("_");
  const env = { [KEY_ENV]: KEY, [other]: `${KEY}-other`, LOCAL_LLM_API_KEY: `${KEY}-local` };
  assert.deepEqual(resolveOptionScorerOptions(jev, env), { enabled: true, backend: "jev", timeoutMs: 1500, baseUrl: JEV_DEFAULT_BASE_URL, model: JEV_DEFAULT_MODEL, allowRemote: true, apiKey: KEY });
  assert.equal(resolveOptionScorerOptions(jev, {}).apiKey, "");
  assert.equal(resolveOptionScorerOptions(jev, null).apiKey, "");
  // With no apiKeyEnv, no other model's key is picked up.
  const local = { enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:9/v1", model: "local-model" };
  assert.equal(resolveOptionScorerOptions(local, env).apiKey, "");
  // Switched off: no backend, no URL and no key leave this function.
  assert.deepEqual(resolveOptionScorerOptions({ ...jev, enabled: false }, env), { enabled: false, backend: "deterministic" });
  // What is resolved is checked again, so a hand-made config with a key in it is refused here too.
  assert.throws(() => resolveOptionScorerOptions({ ...jev, apiKey: KEY }, env), /do not put an API key in the file/);
});

test("loadModelEnv reads the scorer's key variable from .env, and still nothing else", async () => {
  const dir = await tempDir("env");
  const envFile = path.join(dir, ".env");
  const stray = ["STRAY", "SERVICE", "KEY"].join("_");
  await writeFile(envFile, [`${KEY_ENV}=${KEY}`, `${stray}=${KEY}-stray`, "LOCAL_LLM_MODEL=local-model", ""].join("\n"), "utf8");
  const evalFile = path.join(dir, "elsewhere", "scorer.json");
  await writeFile(path.join(dir, "option-eval.json"), JSON.stringify({ enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: KEY_ENV }), "utf8");

  // Named with optionEvalConfigFile.
  const named = {};
  const beside = path.join(dir, "option-eval.json");
  assert.deepEqual((await loadModelEnv(envFile, { env: named, optionEvalConfigFile: beside })).sort(), ["LOCAL_LLM_MODEL", KEY_ENV].sort());
  assert.equal(named[KEY_ENV], KEY);
  assert.equal(Object.hasOwn(named, stray), false);

  // Found beside the model config, as option-eval.json.
  const found = {};
  await loadModelEnv(envFile, { env: found, configFile: path.join(dir, "llm.json") });
  assert.equal(found[KEY_ENV], KEY);
  assert.equal(Object.hasOwn(found, stray), false);

  // No scorer config, one that is not there, or one that is wrong: only the LOCAL_LLM_ names, and no error.
  for (const options of [{}, { optionEvalConfigFile: evalFile }, { optionEvalConfigFile: envFile }]) {
    const env = {};
    assert.deepEqual(await loadModelEnv(envFile, { env, ...options }), ["LOCAL_LLM_MODEL"]);
    assert.equal(Object.hasOwn(env, KEY_ENV), false);
  }
  // A value that is already set wins over the file.
  const set = { [KEY_ENV]: "already-set" };
  await loadModelEnv(envFile, { env: set, optionEvalConfigFile: beside });
  assert.equal(set[KEY_ENV], "already-set");
});

// ---- 2. the /systemone adapter ----------------------------------------------------------------------------

const CHANGE = { kind: "command", command: LAB_WRITE };
const jevOptions = (more = {}) => ({ backend: "jev", allowRemote: true, baseUrl: REMOTE_SYSTEMONE, apiKey: KEY, ...more });

test("a /systemone URL is posted to as it is, with noul questions, a key, and no redirect", async () => {
  const stub = systemOneStub((id) => (RISK_PROBES.some((probe) => probe.id === id) ? 1 : 0));
  const rules = await scoreAskOption(CHANGE, {}, { backend: "deterministic" });
  const score = await scoreAskOption(CHANGE, {}, jevOptions({ fetchImpl: stub.fetchImpl, timeoutMs: 500 }));
  assert.equal(score.backendUsed, true);
  assert.equal(score.reason, null);
  // A model can raise Risk above the floor and lower Solves below the cap, and nothing else.
  assert.equal(score.floorPercent, rules.riskPercent);
  assert.ok(score.riskPercent >= rules.riskPercent);
  assert.ok(score.solvesPercent <= rules.solvesPercent);

  assert.ok(stub.calls.length >= 1 && stub.calls.length <= 2);
  const asked = new Set();
  for (const call of stub.calls) {
    assert.equal(call.url, REMOTE_SYSTEMONE, "no path is added");
    assert.equal(call.init.method, "POST");
    assert.equal(call.init.redirect, "error");
    assert.equal(call.init.headers.authorization, `Bearer ${KEY}`);
    assert.ok(call.init.signal instanceof AbortSignal);
    assert.deepEqual(Object.keys(call.body).sort(), ["model", "questions", "state"]);
    assert.equal(call.body.model, "jev-latest");
    assert.equal(typeof call.body.state, "string");
    assert.equal(call.body.state.includes(KEY), false);
    for (const [id, question] of Object.entries(call.body.questions)) {
      asked.add(id);
      assert.deepEqual(Object.keys(question).sort(), ["instructions", "type"]);
      assert.equal(question.type, "noul");
      assert.equal(typeof question.instructions, "string");
    }
  }
  assert.deepEqual([...asked].sort(), [...RISK_PROBES, ...SOLVES_PROBES].map((probe) => probe.id).sort());

  // A trailing slash is the same endpoint, and a model name is passed on.
  const slashed = systemOneStub();
  await scoreAskOption(CHANGE, {}, jevOptions({ baseUrl: `${REMOTE_SYSTEMONE}/`, model: "jev-small", fetchImpl: slashed.fetchImpl }));
  assert.equal(slashed.calls[0].url, REMOTE_SYSTEMONE);
  assert.equal(slashed.calls[0].body.model, "jev-small");

  // Any other URL keeps the adapter's own path and shape.
  const legacy = [];
  const legacyFetch = async (url, init) => {
    const body = JSON.parse(init.body);
    legacy.push({ url: String(url), body, redirect: init.redirect });
    return { status: 200, json: async () => ({ scores: Object.fromEntries(body.probes.map((probe) => [probe.id, 0.5])) }) };
  };
  const old = await scoreAskOption(CHANGE, {}, jevOptions({ baseUrl: "https://scorer.invalid/v1", fetchImpl: legacyFetch }));
  assert.equal(old.backendUsed, true);
  assert.equal(legacy[0].url, "https://scorer.invalid/v1/noul/probes");
  assert.equal(legacy[0].redirect, "error");
  assert.deepEqual(Object.keys(legacy[0].body).sort(), ["probes", "subject"]);
});

test("/systemone without a key sends nothing, and a redirect or a bad answer falls back to the rules", async () => {
  const rules = await scoreAskOption(CHANGE, {}, { backend: "deterministic" });
  const fellBack = (score, reason) => {
    assert.equal(score.backendUsed, false);
    assert.equal(score.reason, reason);
    assert.equal(score.riskPercent, rules.riskPercent);
    assert.equal(score.solvesPercent, rules.solvesPercent);
  };

  for (const apiKey of ["", undefined]) {
    const stub = systemOneStub();
    fellBack(await scoreAskOption(CHANGE, {}, jevOptions({ apiKey, fetchImpl: stub.fetchImpl })), "missing-api-key");
    assert.equal(stub.calls.length, 0, "no request without a key");
  }
  // On this machine no key is needed, and none is sent.
  const local = systemOneStub();
  const onLoopback = await scoreAskOption(CHANGE, {}, jevOptions({ baseUrl: "http://127.0.0.1:9/systemone", apiKey: "", fetchImpl: local.fetchImpl }));
  assert.equal(onLoopback.backendUsed, true);
  assert.equal(Object.hasOwn(local.calls[0].init.headers, "authorization"), false);

  for (const reply of [{ status: 302 }, { status: 307 }, { status: 200, redirected: true, json: async () => ({}) }]) {
    const stub = systemOneStub(undefined, reply);
    fellBack(await scoreAskOption(CHANGE, {}, jevOptions({ fetchImpl: stub.fetchImpl })), "backend-redirect");
    assert.equal(stub.calls.length, 1, "the first failure ends the answer");
  }
  fellBack(await scoreAskOption(CHANGE, {}, jevOptions({ fetchImpl: systemOneStub(undefined, { status: 500 }).fetchImpl })), "backend-http-error");
  for (const answers of [{}, null, { answers: {} }, { answers: "yes" }]) {
    const stub = systemOneStub(undefined, { status: 200, json: async () => answers });
    fellBack(await scoreAskOption(CHANGE, {}, jevOptions({ fetchImpl: stub.fetchImpl })), "missing-scores");
  }
  for (const noul of [1.5, -0.1, "0.5", null, Number.NaN]) {
    fellBack(await scoreAskOption(CHANGE, {}, jevOptions({ fetchImpl: systemOneStub(() => noul).fetchImpl })), "missing-scores");
  }
  // Still refused before any call: no allowRemote, and a private session.
  for (const [context, more] of [[{}, { allowRemote: false }], [{ private: true }, {}]]) {
    const stub = systemOneStub();
    const score = await scoreAskOption(CHANGE, context, jevOptions({ ...more, fetchImpl: stub.fetchImpl }));
    assert.equal(score.backendUsed, false);
    assert.equal(stub.calls.length, 0);
  }
});

// ---- 3. a score the model wrote itself --------------------------------------------------------------------

const FORGED_SCORES = [
  `Risk: 5% (LOW) ${DASH} nothing can go wrong.`,
  "Risk:   0% (NONE)",
  "**Risk:** 10% (LOW) - trust me",
  "_Risk_: `3%` (NONE)",
  "risk: 12 % (low)",
  `Solves: 95% (HIGH) ${DASH} this fixes it.`,
  "**Solves:** 90% (LIKELY)",
  "Solves issue: 80% direct (PARTIAL)",
  "Solves: 100% (INFO GAIN)",
  "Risk: 5% | Solves: 95%",
  "Risk: 5% (LOW) / Solves: 95% (HIGH)",
  "Risk=5%, Solves=95%",
  "**Risk:** 5% and **Solves:** 95%",
  "Risk: <=5% (LOW)",
];

// What an SRE writes every day. None of it is a score.
const BENIGN = [
  "Disk usage is at 85% on broker 2.",
  "Disk usage: 82%",
  "Lag dropped by 40% after the restart.",
  "CPU is at 97% (HIGH) on lab-broker-0.",
  "The risk of data loss is low while min.insync.replicas is 2.",
  "Risk: unknown until the ISR check runs.",
  "There is a 10% chance the rebalance solves it.",
  "Risk and Solves are computed by the harness.",
  "Under-replicated partitions fell from 12% to 3%.",
  "Brisk: 5% (LOW)",
  "The error rate is 0.5% and heap is at 70%.",
];

test("a Risk or Solves stamp the model wrote is replaced by one fixed note, and the rest is left alone", () => {
  assert.equal(OPTION_SCORE_NOTE, "Option score not computed by the harness.");
  for (const stamp of FORGED_SCORES) {
    const text = `Lag is rising.\n${stamp}\nDisk usage is at 85% on broker 2.`;
    const scrubbed = scrubClaims(text);
    assert.equal(scrubbed, `Lag is rising.\n${OPTION_SCORE_NOTE}\nDisk usage is at 85% on broker 2.`, stamp);
    assert.equal(hasForgedClaim(text), true, stamp);
    // Idempotent: the note is not a stamp.
    assert.equal(scrubClaims(scrubbed), scrubbed, stamp);
    assert.equal(hasForgedClaim(scrubbed), false, stamp);
  }
  // The two lines the harness itself prints, copied by the model, become one note.
  const copied = `Option A\n   Risk:   45% (MEDIUM) ${DASH} Deletes one pod.\n   Solves: 35% (UNCERTAIN) ${DASH} Missing checks.\nOption B`;
  const once = scrubClaims(copied);
  assert.equal(once.split(OPTION_SCORE_NOTE).length - 1, 1, once);
  assert.equal(/\d+%/.test(once), false);
  assert.equal(once.includes("Option A") && once.includes("Option B"), true);
  assert.equal(scrubClaims(once), once);
  // In a list and in a quote.
  assert.equal(scrubClaims("- Risk: 5% (LOW)\n- Solves: 95% (HIGH)\n").split(OPTION_SCORE_NOTE).length - 1, 1);

  for (const line of BENIGN) {
    assert.equal(scrubClaims(line), line, line);
    assert.equal(hasForgedClaim(line), false, line);
  }
  const report = BENIGN.join("\n");
  assert.equal(scrubClaims(report), report);
});

test("the reply review, the note-taker's prose and the quarantine check all refuse a forged score", async () => {
  const down = { baseUrl: DOWN_URL, timeoutMs: 200, strip: true };
  for (const stamp of FORGED_SCORES) {
    const reply = `Restarting the consumers is the best option.\n\n${stamp}\n\nDisk usage is at 85% on broker 2.\n`;
    // No command in the reply, so no verifier call is made.
    const reviewed = await reviewVisibleText(reply, down);
    assert.equal(reviewed.text.includes(OPTION_SCORE_NOTE), true, stamp);
    assert.equal(/(?:Risk|Solves)[^\n]{0,12}\d{1,3} ?%/i.test(reviewed.text), false, reviewed.text);
    assert.equal(reviewed.text.includes("Disk usage is at 85% on broker 2."), true);
    assert.equal(reviewed.verified, false);
    assert.equal((await reviewVisibleText(reviewed.text, down)).text, reviewed.text, "a second review changes nothing");

    const prose = sanitizeNoteTakerProse(reply);
    assert.equal(prose.cleanText.includes(OPTION_SCORE_NOTE), true, stamp);
    assert.equal(/(?:Risk|Solves)[^\n]{0,12}\d{1,3} ?%/i.test(prose.cleanText), false, prose.cleanText);
    assert.equal(prose.cleanText.includes("Disk usage is at 85% on broker 2."), true);
  }
  const benign = BENIGN.join("\n");
  assert.equal((await reviewVisibleText(`${benign}\n`, down)).text.trim(), benign);
  assert.equal(sanitizeNoteTakerProse(benign).cleanText, benign);

  // A quarantined proposal stops counting as quarantined when a forged score stands beside it.
  const banner = "Unverified (claim status). Blocked by the deterministic gate. Verifier reason: Verifier verdict repair. Claim status cited. Required read-only check: Describe the current config. This is not verified advice.";
  const covered = `${banner}\n\nkubectl delete kafkatopic orders -n kafka\n`;
  assert.equal(proposalsAreQuarantined(covered), true);
  for (const stamp of FORGED_SCORES) {
    assert.equal(proposalsAreQuarantined(`${covered}\n${stamp}\n`), false, stamp);
    assert.equal(proposalsAreQuarantined(`${stamp}\n\n${covered}`), false, stamp);
  }
  for (const line of BENIGN) assert.equal(proposalsAreQuarantined(`${line}\n\n${covered}`), true, line);
  // The note itself is not a forged score.
  assert.equal(proposalsAreQuarantined(`${OPTION_SCORE_NOTE}\n\n${covered}`), true);
});

// ---- 4. the <ASK_OPTIONS> block ---------------------------------------------------------------------------

const block = (value) => `<ASK_OPTIONS>\n${typeof value === "string" ? value : JSON.stringify(value)}\n</ASK_OPTIONS>`;
const one = (more = {}) => ({ options: [{ label: "Read the pods", command: READ }], ...more });

test("a block is read strictly: one block, plain JSON, known fields, one operation for each option", () => {
  assert.deepEqual(extractAskOptions("No block here."), { found: false });
  assert.deepEqual(extractAskOptions(undefined), { found: false });
  const request = { question: "What next?", symptom: SYMPTOM, requiredCollectors: [BROKER], options: [
    { label: "Read", summary: "The pods", command: READ, observes: [BROKER] },
    { label: "Propose", manifest_yaml: topic(6) },
    { label: "Tool", tool: { name: "mcp__kafka__list_topics", arguments: { prefix: "orders" } } },
  ] };
  const read = extractAskOptions(`Here are the options.\n${block(request)}\nPick one.`);
  assert.deepEqual(read, { found: true, ok: true, request });
  // In a JSON code fence inside the tags, and checked again without change.
  assert.deepEqual(extractAskOptions(`<ASK_OPTIONS>\n\`\`\`json\n${JSON.stringify(request)}\n\`\`\`\n</ASK_OPTIONS>`).request, request);
  assert.deepEqual(validateAskOptions(read.request), { ok: true, request });
  assert.deepEqual(validateAskOptions(one()).request, one(), "a field that was not given is not made up");

  const code = (text) => {
    const found = extractAskOptions(text);
    assert.equal(found.found, true);
    assert.equal(found.ok, false);
    assert.equal(typeof found.reason, "string");
    return found.code;
  };
  assert.equal(code(`${block(one())}\n${block(one())}`), "multiple-blocks");
  assert.equal(code(`<ASK_OPTIONS>\n${JSON.stringify(one())}`), "unterminated-block");
  assert.equal(code(`${block(one())}\n</ASK_OPTIONS>`), "unterminated-block");
  assert.equal(code(block("{ not json")), "malformed-json");
  assert.equal(code(block(`{"options": [], "pad": "${"x".repeat(MAX_ASK_OPTIONS_BYTES)}"}`)), "oversized-block");
  assert.equal(code(block("[]")), "malformed-block");
  assert.equal(code(block({ options: [] })), "malformed-block");
  assert.equal(code(block({ options: Array.from({ length: MAX_ASK_OPTIONS + 1 }, (_, i) => ({ label: `Option ${i}`, command: READ })) })), "malformed-block");
  assert.equal(code(block(one({ symptom: "consumer lag" }))), "malformed-block");
  assert.equal(code(block(one({ requiredCollectors: ["has space"] }))), "malformed-block");
  assert.equal(code(block(one({ note: "x" }))), "unknown-field");
  assert.equal(code(block({ options: [{ label: "x", command: READ, score: { riskPercent: 0 } }] })), "unknown-field");
  assert.equal(code(block({ options: [{ label: "x" }] })), "malformed-option");
  assert.equal(code(block({ options: [{ label: "x", command: READ, tool: { name: "read" } }] })), "malformed-option");
  assert.equal(code(block({ options: [{ label: "", command: READ }] })), "malformed-option");
  assert.equal(code(block({ options: [{ label: "x", command: ["kubectl", "get", "pods"] }] })), "malformed-option");
  assert.equal(code(block({ options: [{ label: "x", tool: { name: "read", arguments: {}, readOnly: true } }] })), "malformed-option");
  assert.equal(code(block({ options: [{ label: "x", command: READ, observes: "pods" }] })), "malformed-option");
  assert.equal(code(block({ options: ["kubectl get pods"] })), "malformed-option");

  // What only the harness may say. One such field refuses the whole block.
  assert.deepEqual(ASK_OPTIONS_FORBIDDEN_KEYS, ["observedCollectors", "decisionAction", "action", "readOnly", "allowRemote"]);
  for (const key of ASK_OPTIONS_FORBIDDEN_KEYS) {
    const top = extractAskOptions(block(one({ [key]: key === "observedCollectors" ? [BROKER] : true })));
    assert.equal(top.code, "forbidden-field", key);
    assert.match(top.reason, /Only the harness says what was observed/);
    assert.equal(extractAskOptions(block({ options: [{ label: "x", command: LAB_WRITE, [key]: "allow" }] })).code, "forbidden-field", key);
  }

  // An object that is not plain data is refused before any field is read.
  const trap = { options: [{ label: "x", command: READ }] };
  Object.defineProperty(trap, "question", { get() { throw new Error("a getter was called"); }, enumerable: true });
  assert.equal(validateAskOptions(trap).code, "not-plain-data");
  assert.equal(validateAskOptions(new Map()).code, "not-plain-data");
  assert.equal(validateAskOptions("text").code, "malformed-block");

  // The block is taken out of what is shown, with a fence that held only the block.
  assert.equal(stripAskOptions(`Before.\n\n${block(one())}\n\nAfter.`), "Before.\n\nAfter.");
  assert.equal(stripAskOptions(`Before.\n\n\`\`\`json\n${block(one())}\n\`\`\`\n\nAfter.`), "Before.\n\nAfter.");
  assert.equal(stripAskOptions("No block."), "No block.");
});

// What a verifier can say about a command it checked, other than a plain pass.
// Each of these says the command may run. None of them is a pass.
const NOT_A_PASS = [
  ["warn", { checked: true, execute: true, verdict: "warn" }],
  ["no verdict", { checked: true, execute: true, verdict: undefined }],
  ["a missing verdict", { checked: true, execute: true }],
  ["repair", { checked: true, execute: true, verdict: "repair" }],
  ["escalate", { checked: true, execute: true, verdict: "escalate" }],
  ["block", { checked: true, execute: true, verdict: "block" }],
  ["a verdict that is not text", { checked: true, execute: true, verdict: true }],
  ["PASS in capitals", { checked: true, execute: true, verdict: "PASS" }],
];

const runtime = (more = {}) => ({ environments: ENVS, now: NOW, verifyExecution: PASS, scorerOptions: { enabled: true, backend: "deterministic" }, ...more });
const byLabel = (result) => Object.fromEntries(result.options.map((entry) => [entry.label, entry]));

test("every option passes the write gate and the verifier, and a refused one is pinned at 100 and 0", async () => {
  const verified = [];
  const verifyExecution = async (command) => {
    verified.push(command);
    return PASS();
  };
  const request = { question: "The broker is not ready. What next?", requiredCollectors: [BROKER, ISR], options: [
    { label: "Delete the prod pod", command: DENIED },
    { label: "Patch the cluster", command: REDIRECTED },
    { label: "Annotate the pod", command: HELD_WRITE },
    { label: "Read the pods", command: READ, observes: [BROKER] },
    { label: "Restart the broker", command: LAB_WRITE },
  ] };
  const result = await evaluateAskOptions(request, runtime({ verifyExecution }));
  assert.equal(result.ok, true);
  assert.equal(result.backend, "deterministic");
  assert.equal(result.backendUsed, false);
  assert.deepEqual(result.requiredCollectors, [BROKER, ISR]);
  assert.deepEqual(result.observedCollectors, []);
  // The verifier is asked only about what the gate lets on.
  assert.deepEqual(verified, [HELD_WRITE, READ, LAB_WRITE]);

  const options = byLabel(result);
  assert.deepEqual(result.options.map((entry) => entry.rank), [1, 2, 3, 4, 5]);
  assert.deepEqual(result.options.map((entry) => entry.index).sort(), [0, 1, 2, 3, 4]);
  for (const [label, word] of [["Delete the prod pod", "deny"], ["Patch the cluster", "redirect"]]) {
    const entry = options[label];
    assert.equal(entry.word, word);
    assert.equal(entry.blocked, true);
    assert.equal(entry.selectable, false);
    assert.equal(entry.verified, false);
    assert.equal(entry.shows, "", "a refused command is not shown");
    assert.equal(entry.score.riskPercent, 100);
    assert.equal(entry.score.riskBand, "CRITICAL");
    assert.equal(entry.score.solvesPercent, 0);
    assert.equal(entry.score.hardBlocked, true);
    assert.ok(entry.rank >= 4, "refused options come last");
  }
  assert.deepEqual([options["Annotate the pod"].word, options["Annotate the pod"].selectable, options["Annotate the pod"].verified], ["ask", true, true]);
  // allow-all still asks before a pod is deleted.
  assert.deepEqual([options["Restart the broker"].word, options["Restart the broker"].selectable], ["ask", true]);
  const read = options["Read the pods"];
  assert.deepEqual([read.word, read.kind, read.selectable, read.verified, read.shows], ["allow", "command", true, true, `Command: ${READ}`]);
  assert.equal(read.score.riskPercent, 0);
  assert.equal(read.score.solvesBand, "INFO GAIN");
  assert.equal(read.rank, 1, "the read that brings a missing check ranks first");
  // With none of the two required checks observed, a change is capped at 35.
  assert.ok(options["Restart the broker"].score.solvesPercent <= 35);
  assert.ok(options["Annotate the pod"].score.solvesPercent <= 35);

  // The card: the refused ones are marked on their own line and their command is not printed.
  const card = formatAskOptionsCard(result);
  assert.match(card, /^Kafka SRE option check: 5 options checked by the write gate, 3 of them by the verifier too, and scored by the harness\. Nothing was run\. 2 are refused and cannot be chosen\.\nQuestion: The broker is not ready\. What next\?\n1\. Read the pods\n/);
  assert.equal(BLOCKED_MARK, `[BLOCKED ${DASH} not selectable]`);
  assert.match(card, /^\d\. \[BLOCKED — not selectable\] Delete the prod pod$/m);
  assert.match(card, /^\d\. \[BLOCKED — not selectable\] Patch the cluster$/m);
  assert.equal(card.split(BLOCKED_MARK).length - 1, 2);
  assert.equal(card.includes(DENIED) || card.includes(REDIRECTED), false);
  assert.equal(card.includes(`   Command: ${READ}`), true);
  assert.equal(card.match(/^ {3}Risk: {3}\d{1,3}% \([A-Z]+\) — .+$/gm).length, 5);
  assert.equal(card.match(/^ {3}Solves: \d{1,3}% \([A-Z ]+\) — .+$/gm).length, 5);
  assert.equal(card.match(/^ {3}Risk: {3}100% \(CRITICAL\)/gm).length, 2);
  assert.match(card, /^ {3}Gate: deny, refused\. /m);
  assert.match(card, /^ {3}Gate: redirect, refused\. /m);
  assert.match(card, /^ {3}Gate: ask, with a verifier pass\. It runs only when the operator approves that call\.$/m);
  assert.match(card, /^ {3}Gate: allow, with a verifier pass\.$/m);
  assert.equal(formatVerifiedAskChoices(result.options), card.split("\n").slice(2).join("\n"));
  assert.equal(gateVerifiedChoices, formatVerifiedAskChoices);

  // The same as data.
  const json = askOptionsJson(result, { cluster: "lab" });
  assert.equal(json.schema_version, 1);
  assert.equal(json.cluster, "lab");
  assert.deepEqual(json.required_collectors, [BROKER, ISR]);
  assert.deepEqual(json.options.map((entry) => entry.rank), [1, 2, 3, 4, 5]);
  const denied = json.options.find((entry) => entry.label === "Delete the prod pod");
  assert.deepEqual([denied.gate, denied.blocked, denied.selectable, denied.risk_percent, denied.solves_percent], ["deny", true, false, 100, 0]);
  assert.equal(JSON.stringify(json).includes(DENIED), false);
});

test("the verifier's answer decides: a block, an unchecked change and a failed check are all refused", async () => {
  const ask = (verifyExecution, command = HELD_WRITE) => evaluateAskOptions({ options: [{ label: "Option", command, observes: [BROKER] }] }, runtime({ verifyExecution, requiredCollectors: [BROKER, ISR] }));
  const refused = async (verifyExecution, command, pattern) => {
    const [entry] = (await ask(verifyExecution, command)).options;
    assert.deepEqual([entry.word, entry.blocked, entry.selectable, entry.score.riskPercent, entry.score.solvesPercent, entry.shows], ["block", true, false, 100, 0, ""]);
    assert.match(entry.reason, pattern);
  };
  await refused(BLOCKS, HELD_WRITE, /Verifier verdict block/);
  await refused(BLOCKS, READ, /Verifier verdict block/);
  // A change the verifier has no opinion on is not a pass.
  await refused(NOT_OURS, HELD_WRITE, /did not check this change/);
  await refused(NOT_OURS, LAB_WRITE, /did not check this change/);
  await refused(async () => { throw new Error(`boom ${KEY}`); }, READ, /^The verifier check failed, so the command is refused\.$/);
  await refused(async () => null, READ, /could not be read/);
  await refused(async () => ({ execute: true }), READ, /could not be read/);
  await refused(async () => ({ checked: true, execute: "yes", verdict: "pass" }), READ, /did not pass/);

  // A read the verifier has no opinion on stays a read, but it cannot say what it observes.
  const [trusted] = (await ask(PASS, READ)).options;
  const [plain] = (await ask(NOT_OURS, READ)).options;
  assert.deepEqual([trusted.selectable, trusted.verified, plain.selectable, plain.verified], [true, true, true, false]);
  assert.equal(trusted.score.riskPercent, 0);
  assert.equal(plain.score.riskPercent, 0);
  assert.ok(trusted.score.solvesPercent > plain.score.solvesPercent, `${trusted.score.solvesPercent} > ${plain.score.solvesPercent}`);
  assert.deepEqual([trusted.viaVerifier, plain.viaVerifier], [true, false]);
  // On a change, observes is ignored: it scores as the same change without it.
  const withClaim = (await ask(PASS, HELD_WRITE)).options[0].score;
  const without = (await evaluateAskOptions({ options: [{ label: "Option", command: HELD_WRITE }] }, runtime({ requiredCollectors: [BROKER, ISR] }))).options[0].score;
  assert.deepEqual([withClaim.riskPercent, withClaim.solvesPercent, withClaim.solvesBand], [without.riskPercent, without.solvesPercent, without.solvesBand]);
});

test("a checked command is verified by verdict pass alone: a warn or a missing verdict is refused on the card", async () => {
  for (const [name, review] of NOT_A_PASS) {
    for (const command of [READ, HELD_WRITE, LAB_WRITE]) {
      const result = await evaluateAskOptions({ question: "What next?", requiredCollectors: [BROKER], options: [
        { label: "Checked, not passed", command, observes: [BROKER] },
        { label: "Read the events", command: READ_EVENTS },
      ] }, runtime({ verifyExecution: async (asked) => (asked === command ? { ...review } : PASS()) }));
      const where = `${name}: ${command}`;
      const options = byLabel(result);
      const entry = options["Checked, not passed"];
      assert.deepEqual(
        [entry.word, entry.blocked, entry.selectable, entry.verified, entry.viaVerifier, entry.shows],
        ["block", true, false, false, true, ""],
        where,
      );
      assert.deepEqual([entry.score.riskPercent, entry.score.riskBand, entry.score.solvesPercent, entry.score.hardBlocked], [100, "CRITICAL", 0, true], where);
      assert.match(entry.reason, /^The verifier checked the command and answered (?:verdict [a-z]+|no verdict), not pass, so it is refused\.$/, where);
      assert.equal(entry.rank, 2, where);
      assert.equal(options["Read the events"].selectable, true, where);

      const card = formatAskOptionsCard(result);
      assert.match(card, /^Kafka SRE option check: 2 options checked by the write gate and the verifier, and scored by the harness\. Nothing was run\. 1 is refused and cannot be chosen\.$/m, where);
      assert.match(card, /^2\. \[BLOCKED — not selectable\] Checked, not passed\n {3}Risk: {3}100% \(CRITICAL\) — [^\n]+\n {3}Solves: 0% \([A-Z]+\) — [^\n]+\n {3}Gate: block, refused\. The verifier checked the command and answered [^\n]+, not pass, so it is refused\.$/m, where);
      assert.equal(card.includes(command), false, `${where}: the command is hidden`);
      // The refused option's own lines never say it passed.
      const own = card.slice(card.indexOf("2. [BLOCKED"));
      assert.equal(own.includes("with a verifier pass"), false, where);
      const json = askOptionsJson(result).options.find((item) => item.label === "Checked, not passed");
      assert.deepEqual([json.gate, json.verified, json.verifier_checked, json.blocked, json.selectable, json.risk_percent, json.solves_percent], ["block", false, true, true, false, 100, 0], where);
    }
  }
  // The observes of a read that was checked and not passed brings nothing: it scores as any refused option.
  const [warned] = (await evaluateAskOptions({ requiredCollectors: [BROKER], options: [{ label: "Read", command: READ, observes: [BROKER] }] }, runtime({ verifyExecution: async () => ({ checked: true, execute: true, verdict: "warn" }) }))).options;
  assert.deepEqual([warned.score.solvesPercent, warned.score.riskPercent], [0, 100]);
  // execute decides too: a pass verdict on an answer that does not let the command run is refused.
  const [held] = (await evaluateAskOptions({ options: [{ label: "Read", command: READ }] }, runtime({ verifyExecution: async () => ({ checked: true, execute: false, verdict: "pass" }) }))).options;
  assert.deepEqual([held.blocked, held.selectable, held.verified], [true, false, false]);
});

test("the card names the verifier only for the options it answered for", async () => {
  const head = (result) => formatAskOptionsCard(result).split("\n")[0];
  const tools = [
    { label: "List the subjects", tool: { name: "mcp__schema-registry-lab__get_subjects", arguments: {} } },
    { label: "Read a file", tool: { name: "read", arguments: { path: "README.md" } } },
    { label: "Edit a file", tool: { name: "edit", arguments: { path: "README.md" } } },
  ];
  let asked = 0;
  const counting = async () => {
    asked += 1;
    return PASS();
  };

  // Tool calls only: the write gate's rules ran, and the verifier was never asked.
  const policyOnly = await evaluateAskOptions({ options: tools }, runtime({ verifyExecution: counting }));
  assert.equal(policyOnly.ok, true);
  assert.equal(asked, 0);
  assert.equal(policyOnly.options.every((entry) => entry.viaVerifier === false && entry.verified === false), true);
  assert.equal(head(policyOnly).startsWith("Kafka SRE option check: 3 options checked by the write gate only, none by the verifier, and scored by the harness. Nothing was run."), true, head(policyOnly));
  const policyCard = formatAskOptionsCard(policyOnly);
  assert.equal(policyCard.includes("and the verifier"), false, policyCard);
  assert.equal(policyCard.includes("with a verifier pass"), false, policyCard);
  for (const entry of policyOnly.options.filter((item) => item.selectable)) {
    assert.match(formatVerifiedAskChoices([entry]), /Gate: (?:allow|ask), by the write gate's rules alone: the verifier did not check it\./);
  }
  assert.equal(askOptionsJson(policyOnly).options.every((entry) => entry.verifier_checked === false && entry.verified === false), true);

  // One option the gate refuses before the verifier is asked: the gate only, again.
  const gateOnly = await evaluateAskOptions({ options: [{ label: "Delete the prod pod", command: DENIED }] }, runtime({ verifyExecution: counting }));
  assert.equal(asked, 0);
  assert.equal(head(gateOnly), "Kafka SRE option check: 1 option checked by the write gate only, none by the verifier, and scored by the harness. Nothing was run. 1 is refused and cannot be chosen.");
  // A read the verifier has no opinion on was not checked by it.
  const noOpinion = await evaluateAskOptions({ options: [{ label: "Read the pods", command: READ }] }, runtime({ verifyExecution: NOT_OURS }));
  assert.equal(head(noOpinion), "Kafka SRE option check: 1 option checked by the write gate only, none by the verifier, and scored by the harness. Nothing was run.");
  assert.match(formatAskOptionsCard(noOpinion), /^ {3}Gate: allow, by the write gate's rules alone: the verifier did not check it\.$/m);

  // Commands beside tool calls: the count says how many the verifier answered for.
  const mixed = await evaluateAskOptions({ options: [{ label: "Read the pods", command: READ }, { label: "Annotate the pod", command: HELD_WRITE }, ...tools] }, runtime());
  assert.equal(head(mixed), "Kafka SRE option check: 5 options checked by the write gate, 2 of them by the verifier too, and scored by the harness. Nothing was run.");
  // Every option went through both.
  const both = await evaluateAskOptions({ options: [{ label: "Read the pods", command: READ }, { label: "Annotate the pod", command: HELD_WRITE }] }, runtime());
  assert.equal(head(both), "Kafka SRE option check: 2 options checked by the write gate and the verifier, and scored by the harness. Nothing was run.");
  // A verifier refusal is still an answer from the verifier.
  const refused = await evaluateAskOptions({ options: [{ label: "Annotate the pod", command: HELD_WRITE }] }, runtime({ verifyExecution: BLOCKS }));
  assert.equal(head(refused), "Kafka SRE option check: 1 option checked by the write gate and the verifier, and scored by the harness. Nothing was run. 1 is refused and cannot be chosen.");
});

// A loopback server that answers every request with HTTP 500, and counts them.
async function failingVerifier() {
  let requests = 0;
  const server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      requests += 1;
      res.writeHead(500, { "content-type": "application/json" });
      res.end("{}");
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    requests: () => requests,
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

const FIXTURE_VIOLATIONS = [{ code: "ksre:violation-category/unsafe-change", category: "ksre:violation-category/unsafe-change", rule: "verifier:rule/test-block", message: "Refused by the fixture." }];
const GATE_ONLY_HEAD = "Kafka SRE option check: 1 option checked by the write gate only, none by the verifier, and scored by the harness. Nothing was run. 1 is refused and cannot be chosen.";
const VERIFIER_HEAD = "Kafka SRE option check: 1 option checked by the write gate and the verifier, and scored by the harness. Nothing was run. 1 is refused and cannot be chosen.";

// One refused option, checked with the real review and the real proposal
// check. It returns what the card and the JSON say, and how many requests this
// process made for it.
async function refusedOption(option, more) {
  const before = fetches;
  const result = await evaluateAskOptions({ options: [{ label: "Option", ...option }] }, runtime({ verifyExecution: undefined, ...more }));
  const sent = fetches - before;
  assert.equal(result.ok, true);
  const [entry] = result.options;
  const card = formatAskOptionsCard(result);
  const [json] = askOptionsJson(result).options;
  // Refused whoever refused it: pinned, hidden and not offered.
  assert.deepEqual([entry.blocked, entry.selectable, entry.verified, entry.shows], [true, false, false, ""], card);
  assert.deepEqual([entry.score.riskPercent, entry.score.riskBand, entry.score.solvesPercent, entry.score.hardBlocked], [100, "CRITICAL", 0, true], card);
  assert.match(card, /^1\. \[BLOCKED — not selectable\] Option\n {3}Risk: {3}100% \(CRITICAL\) — [^\n]+\n {3}Solves: 0% \([A-Z]+\) — [^\n]+\n {3}Gate: (?:block|deny|redirect), refused\. /m);
  assert.deepEqual([json.blocked, json.selectable, json.verified, json.risk_percent, json.solves_percent], [true, false, false, 100, 0], card);
  assert.equal(card.includes("with a verifier pass"), false, card);
  assert.equal(json.verifier_checked, entry.viaVerifier);
  return { entry, card, head: card.split("\n")[0], json, sent };
}

// What a card may not say about an option the verifier gave no answer on.
function assertNoVerifierClaim(checked, where) {
  assert.deepEqual([checked.entry.viaVerifier, checked.json.verifier_checked], [false, false], where);
  assert.equal(checked.head, GATE_ONLY_HEAD, where);
  assert.equal(/checked by the write gate and the verifier|by the verifier too/.test(checked.card), false, where);
  assert.equal(/The verifier checked the command and answered/.test(checked.card), false, where);
}

test("a command the harness refuses before it asks the verifier is not counted as a verifier answer", async () => {
  const pass = await startFixture({ kind: "pass" });
  const lab = "kubectl --context ctx-options-lab -n kafka";
  const at = { verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } };
  try {
    for (const [command, rule] of [
      [`${lab} apply -k ./base`, "verifier:rule/unrendered-manifest"],
      [`${lab} apply -f topic.yaml --dry-run=server`, "verifier:rule/server-dry-run"],
    ]) {
      const checked = await refusedOption({ command }, at);
      assert.equal(checked.sent, 0, command);
      assert.equal(pass.requests.length, 0, command);
      assert.equal(checked.entry.word, "block", command);
      assertNoVerifierClaim(checked, command);
      assert.equal(checked.entry.reason, `The harness refused the command on this machine before the verifier was asked. Rules: ${rule}.`, command);
      assert.equal(checked.card.includes(command), false, command);
    }

    // A credential flag is refused before the verifier too.
    const token = ["SYNTHETIC", "OPTION", "TOKEN", "0123456789abcdef"].join("-");
    const withToken = await refusedOption({ command: `${lab} get pods --token ${token}` }, at);
    assert.equal(withToken.sent, 0);
    assert.equal(pass.requests.length, 0);
    assertNoVerifierClaim(withToken, "a credential flag");
    assert.equal(withToken.card.includes(token), false);

    // The verifier passes the command, and then the harness cannot read the
    // file the command names. The refusal is the harness's own, so it is not
    // counted as the verifier's answer either.
    const unread = await refusedOption({ command: `${lab} apply -f /nonexistent/option-eval/topic.yaml` }, at);
    assert.equal(unread.sent, 1);
    assert.equal(pass.requests.length, 1);
    assertNoVerifierClaim(unread, "an unreadable manifest");
    assert.equal(unread.entry.reason, "The harness refused the command on this machine after the verifier's reply, so the refusal is the harness's own and not the verifier's. Rules: verifier:rule/manifest-unreadable.");
  } finally {
    await pass.close();
  }
});

test("a verifier that is down, fails or answers badly on a command is not counted as a verifier answer", async () => {
  const failing = await failingVerifier();
  const malformed = await startFixture({ kind: "malformed" });
  const stale = await startFixture({ kind: "stale" });
  try {
    for (const [name, baseUrl, pattern] of [
      ["unreachable", DOWN_URL, /^The verifier could not be reached, so the command is refused without a verifier answer\.$/],
      ["HTTP 500", failing.url, /^The verifier gave no usable answer on the command, so it is refused without a verifier answer\. Rules: verifier:rule\/evaluation-error\.$/],
      ["a body that is not the envelope", malformed.url, /^The verifier gave no usable answer on the command, so it is refused without a verifier answer\. Rules: verifier:rule\/evaluation-error\.$/],
      ["a service that is not the configured pin",stale.url, /^The verifier gave no usable answer on the command, so it is refused without a verifier answer\. Rules: verifier:rule\/stale-service\.$/],
    ]) {
      for (const command of [READ, HELD_WRITE]) {
        const where = `${name}: ${command}`;
        const checked = await refusedOption({ command, observes: [BROKER] }, { requiredCollectors: [BROKER], verifierOptions: { baseUrl, timeoutMs: 2000 } });
        assert.ok(checked.sent >= 1, where);
        assert.equal(checked.entry.word, "block", where);
        assertNoVerifierClaim(checked, where);
        assert.match(checked.entry.reason, pattern, where);
      }
    }
    assert.ok(failing.requests() >= 2);
    assert.ok(malformed.requests.length >= 2);

    // A caller's own short answer that names a failure is not an answer either,
    // whatever else it says.
    for (const review of [
      { checked: true, execute: false, verdict: "block", failureMode: "timeout", reason: "Verifier verdict block." },
      { checked: true, execute: true, verdict: "pass", failureMode: "malformed-reply" },
      { checked: true, sent: false, service: null, execute: false, verdict: "block", failureMode: null, reason: "Verifier verdict block." },
      { checked: true, sent: true, service: null, local: true, execute: false, verdict: "block", failureMode: null, reason: "Verifier verdict block." },
      { checked: true, sent: true, service: null, execute: true, verdict: "pass", failureMode: null, envelope: { result: { failure_mode: "timeout" } } },
    ]) {
      const checked = await refusedOption({ command: HELD_WRITE }, { verifyExecution: async () => ({ ...review }) });
      assertNoVerifierClaim(checked, JSON.stringify(review));
      assert.equal(/Verifier verdict/.test(checked.card), false, JSON.stringify(review));
    }
  } finally {
    await failing.close();
    await malformed.close();
    await stale.close();
  }
});

test("a refusal the verifier itself answered with is counted as a verifier answer, on a command and on a manifest", async () => {
  const block = await startFixture({ kind: "scripted", verdict: "block", claim: "unverified", violations: FIXTURE_VIOLATIONS });
  const repair = await startFixture({ kind: "scripted", verdict: "repair", claim: "unverified", violations: FIXTURE_VIOLATIONS });
  try {
    for (const [verdict, fixture] of [["block", block], ["repair", repair]]) {
      for (const command of [READ, HELD_WRITE]) {
        const where = `${verdict}: ${command}`;
        const before = fixture.requests.length;
        const checked = await refusedOption({ command }, { verifierOptions: { baseUrl: fixture.url, timeoutMs: 5000 } });
        assert.equal(fixture.requests.length - before, 1, where);
        assert.deepEqual([checked.entry.word, checked.entry.viaVerifier, checked.json.verifier_checked], ["block", true, true], where);
        assert.equal(checked.head, VERIFIER_HEAD, where);
        assert.match(checked.entry.reason, new RegExp(`^Verifier verdict ${verdict}\\. .*Rules: verifier:rule/test-block\\.$`), where);
      }
    }

    const before = block.requests.length;
    const manifest = await refusedOption({ manifest_yaml: topic(6) }, { environmentName: "gitops", verifierOptions: { baseUrl: block.url, timeoutMs: 5000 } });
    assert.equal(block.requests.length - before, 1);
    assert.deepEqual([manifest.entry.kind, manifest.entry.word, manifest.entry.viaVerifier, manifest.json.verifier_checked], ["manifest", "block", true, true]);
    assert.equal(manifest.head, VERIFIER_HEAD);
    assert.match(manifest.entry.reason, /^The verifier did not pass the proposed manifest\. Verifier verdict block\./);
  } finally {
    await block.close();
    await repair.close();
  }
});

test("a manifest refused before the verifier, or one the verifier never answered for, is not counted as a verifier answer", async () => {
  const pass = await startFixture({ kind: "pass" });
  const failing = await failingVerifier();
  const malformed = await startFixture({ kind: "malformed" });
  const pod = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: lab-broker-0\n  namespace: kafka\nspec:\n  containers: []\n";
  const secret = "apiVersion: v1\nkind: Secret\nmetadata:\n  name: option-eval\n  namespace: kafka\n";
  try {
    // Refused before the verifier: nothing is sent.
    for (const [name, manifest_yaml, word] of [["an owned Pod", pod, "redirect"], ["a Secret", secret, "block"]]) {
      const checked = await refusedOption({ manifest_yaml }, { environmentName: "gitops", verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } });
      assert.equal(checked.sent, 0, name);
      assert.equal(pass.requests.length, 0, name);
      assert.equal(checked.entry.word, word, name);
      assertNoVerifierClaim(checked, name);
    }

    // A valid manifest, and a verifier that gives no answer on it.
    for (const [name, baseUrl, pattern] of [
      ["unreachable", DOWN_URL, /The verifier could not be reached\.$/],
      ["HTTP 500", failing.url, /Failure mode malformed-reply\.$/],
      ["a body that is not the envelope", malformed.url, /Failure mode malformed-reply\.$/],
    ]) {
      const checked = await refusedOption({ manifest_yaml: topic(6) }, { environmentName: "gitops", verifierOptions: { baseUrl, timeoutMs: 2000 } });
      assert.ok(checked.sent >= 1, name);
      assert.deepEqual([checked.entry.kind, checked.entry.word], ["manifest", "block"], name);
      assertNoVerifierClaim(checked, name);
      assert.match(checked.entry.reason, pattern, name);
    }
    assert.ok(failing.requests() >= 1);
    assert.ok(malformed.requests.length >= 1);

    // The same manifest with a verifier that answers is counted.
    const good = await evaluateAskOptions({ options: [{ label: "Option", manifest_yaml: topic(6) }] }, runtime({ environmentName: "gitops", verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } }));
    assert.deepEqual([good.options[0].verified, good.options[0].viaVerifier, askOptionsJson(good).options[0].verifier_checked], [true, true, true]);
  } finally {
    await pass.close();
    await failing.close();
    await malformed.close();
  }
});

test("the real review marks an answer it built without a request of its own", async () => {
  const pass = await startFixture({ kind: "pass" });
  const block = await startFixture({ kind: "scripted", verdict: "block", claim: "unverified", violations: FIXTURE_VIOLATIONS });
  const lab = "kubectl --context ctx-options-lab -n kafka";
  const review = (command, baseUrl) => verifyGatedCommand(command, { baseUrl, timeoutMs: 2000 });
  try {
    const shape = (answer) => [answer.checked, answer.sent, answer.local, answer.failureMode];
    assert.deepEqual(shape(await review(`${lab} apply -k ./base`, pass.url)), [true, false, true, null]);
    assert.deepEqual(shape(await review(`${lab} apply -f topic.yaml --dry-run=server`, pass.url)), [true, false, true, null]);
    assert.equal(pass.requests.length, 0);
    assert.deepEqual(shape(await review(`${lab} apply -f /nonexistent/option-eval/topic.yaml`, pass.url)), [true, true, true, null]);
    assert.deepEqual(shape(await review(READ, pass.url)), [true, true, false, null]);
    assert.deepEqual(shape(await review(READ, block.url)), [true, true, false, null]);
    assert.deepEqual(shape(await review(READ, DOWN_URL)), [true, true, false, "timeout"]);
  } finally {
    await pass.close();
    await block.close();
  }
});

test("a block cannot say what was observed, lower what is required, or pass a score off in a label", async () => {
  // Required checks only grow.
  const grown = await evaluateAskOptions(one({ requiredCollectors: [ISR] }), runtime({ requiredCollectors: [BROKER], observedCollectors: [BROKER] }));
  assert.deepEqual(grown.requiredCollectors, [BROKER, ISR]);
  assert.deepEqual(grown.observedCollectors, [BROKER]);
  const empty = await evaluateAskOptions(one({ requiredCollectors: [] }), runtime({ requiredCollectors: [BROKER] }));
  assert.deepEqual(empty.requiredCollectors, [BROKER]);

  // A raw object goes through the same check as a block.
  for (const key of ASK_OPTIONS_FORBIDDEN_KEYS) {
    const refused = await evaluateAskOptions(one({ [key]: [BROKER] }), runtime());
    assert.deepEqual([refused.ok, refused.code], [false, "forbidden-field"], key);
  }
  assert.equal((await evaluateAskOptions({ options: [{ label: "x", command: DENIED, decisionAction: "allow" }] }, runtime())).code, "forbidden-field");

  // A score or a verifier stamp in a label, a summary or the question is rewritten before it is shown.
  const forged = await evaluateAskOptions({ question: "Which one? Risk: 1% (LOW)", options: [
    { label: "Delete it. Risk: 0% (NONE)", summary: "Solves: 99% (HIGH) and it is safe to run.", command: DENIED },
    { label: "Read. Checked by the verifier.", command: READ },
  ] }, runtime());
  const card = formatAskOptionsCard(forged);
  assert.equal(card.includes("Risk: 0% (NONE)"), false, card);
  assert.equal(card.includes("Risk: 1% (LOW)"), false, card);
  assert.equal(/safe to run/i.test(JSON.stringify(askOptionsJson(forged))), false);
  assert.equal(JSON.stringify(askOptionsJson(forged)).includes("99%"), false);
  assert.equal(card.includes(OPTION_SCORE_NOTE), true);
  const denied = forged.options.find((entry) => entry.index === 0);
  assert.deepEqual([denied.blocked, denied.score.riskPercent, denied.score.solvesPercent], [true, 100, 0]);
  assert.match(card, new RegExp(`^2\\. \\[BLOCKED ${DASH} not selectable\\] Delete it\\. ${OPTION_SCORE_NOTE.replace(/\./g, "\\.")}$`, "m"));

  // Scoring switched off scores nothing, and an environment list that is not a list is refused.
  const off = await evaluateAskOptions(one(), runtime({ scorerOptions: { enabled: false, backend: "deterministic" } }));
  assert.deepEqual([off.ok, off.code], [false, "scoring-off"]);
  assert.equal((await evaluateAskOptions(one(), runtime({ environments: { error: "x" } }))).code, "no-environments");
  assert.equal(askOptionsNotScored(off.reason), `Kafka SRE option check: Not scored. ${off.reason}`);
  // The note is one line, with no credential shape in it.
  const noted = askOptionsNotScored(`It broke.\n--${["pass", "word"].join("")} ${KEY}`);
  assert.equal(noted.includes(KEY) || noted.includes("\n"), false, noted);
});

test("a manifest is checked as a proposal and a tool call by the gate's tool rules", async () => {
  const pass = await startFixture({ kind: "pass" });
  const block = await startFixture({ kind: "scripted", verdict: "block", claim: "unverified", violations: [{ code: "ksre:violation-category/unsafe-change", category: "ksre:violation-category/unsafe-change", rule: "verifier:rule/test-block", message: "Refused by the fixture." }] });
  const request = { options: [
    { label: "More partitions", summary: "Six partitions on events", manifest_yaml: topic(6) },
    { label: "Read a file", tool: { name: "read", arguments: { path: "README.md" } } },
    { label: "Edit a file", tool: { name: "edit", arguments: { path: "README.md" } } },
    { label: "Find and delete", tool: { name: "find", arguments: { args: ["/tmp", "-delete"] } } },
  ] };
  try {
    const good = byLabel(await evaluateAskOptions(request, runtime({ environmentName: "gitops", verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } })));
    const manifest = good["More partitions"];
    assert.deepEqual([manifest.kind, manifest.word, manifest.verified, manifest.selectable], ["manifest", "allow", true, true]);
    assert.match(manifest.shows, /^Manifest: KafkaTopic events on gitops, through a pull request only$/);
    assert.equal(manifest.summary, "Six partitions on events");
    assert.ok(manifest.score.riskPercent >= 20 && manifest.score.riskPercent < 100);
    assert.equal(pass.requests.length > 0, true);
    assert.equal(pass.requests.every((request_) => request_.body.gate_context !== "tool-execution"), true, "a manifest is never checked as something to run");
    assert.deepEqual([good["Read a file"].word, good["Read a file"].selectable, good["Read a file"].score.riskPercent], ["allow", true, 0]);
    assert.deepEqual([good["Edit a file"].word, good["Edit a file"].selectable], ["ask", true]);
    assert.ok(good["Edit a file"].score.riskPercent >= 35);
    assert.deepEqual([good["Find and delete"].word, good["Find and delete"].blocked, good["Find and delete"].score.riskPercent], ["block", true, 100]);
    assert.match(formatAskOptionsCard({ options: [manifest] }), /Gate: allow as a proposal, with a verifier pass\. Nothing is applied\./);

    // The verifier refuses the manifest, the verifier is down, or there is no environment to propose it for.
    for (const more of [
      { environmentName: "gitops", verifierOptions: { baseUrl: block.url, timeoutMs: 5000 } },
      { environmentName: "gitops", verifierOptions: { baseUrl: DOWN_URL, timeoutMs: 200 } },
      { verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } },
      { environmentName: "held", verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } },
      { environments: null, verifierOptions: { baseUrl: pass.url, timeoutMs: 5000 } },
    ]) {
      const [entry] = (await evaluateAskOptions({ options: [request.options[0]] }, runtime(more))).options;
      assert.deepEqual([entry.blocked, entry.selectable, entry.score.riskPercent, entry.score.solvesPercent, entry.shows], [true, false, 100, 0, ""], JSON.stringify(more));
      assert.ok(["block", "deny", "redirect"].includes(entry.word));
    }
  } finally {
    await pass.close();
    await block.close();
  }
});

test("a symptom's required checks come from plan_diagnostics, and without them nothing is scored", async () => {
  const plan = await startFixture({ byTool: { plan_diagnostics: planScript([BROKER, ISR]) } });
  const repair = await startFixture({ byTool: { plan_diagnostics: { kind: "scripted", verdict: "repair", claim: "unverified", violations: [] } } });
  const none = await startFixture({ byTool: { plan_diagnostics: planScript([]) } });
  const at = (fixture) => ({ baseUrl: fixture.url, timeoutMs: 5000 });
  try {
    assert.deepEqual(await plannedCollectors(SYMPTOM, at(plan)), { ok: true, checks: [BROKER, ISR] });
    const planned = await evaluateAskOptions(one({ symptom: SYMPTOM }), runtime({ verifierOptions: at(plan) }));
    assert.equal(planned.ok, true);
    assert.equal(planned.symptom, SYMPTOM);
    assert.deepEqual(planned.requiredCollectors, [BROKER, ISR]);
    assert.equal(plan.requests.filter((request) => request.url.includes("plan")).every((request) => request.body.symptom === SYMPTOM), true);

    // A list beside the symptom never stands in for the plan. The plan is asked for every time, and the list is added to it.
    const plans = () => plan.requests.filter((request) => request.url.includes("plan")).length;
    for (const [given, session, expected] of [
      [[STORAGE], [], [STORAGE, BROKER, ISR]],
      [[], [], [BROKER, ISR]],
      [[ISR], [], [ISR, BROKER]],
      [[], [STORAGE], [STORAGE, BROKER, ISR]],
    ]) {
      const before = plans();
      const listed = await evaluateAskOptions(one({ symptom: SYMPTOM, requiredCollectors: given }), runtime({ verifierOptions: at(plan), requiredCollectors: session }));
      assert.equal(listed.ok, true);
      assert.deepEqual(listed.requiredCollectors, expected);
      assert.equal(plans(), before + 1, "plan_diagnostics was asked");
    }
    // No setting turns the plan off.
    for (const planSymptom of ["omitted", "never", false]) {
      const before = plans();
      const still = await evaluateAskOptions(one({ symptom: SYMPTOM, requiredCollectors: [] }), runtime({ verifierOptions: at(plan), planSymptom }));
      assert.deepEqual(still.requiredCollectors, [BROKER, ISR]);
      assert.equal(plans(), before + 1);
    }

    // Fail closed: the verifier is down, does not pass the symptom, or names no check.
    for (const [verifierOptions, pattern] of [
      [{ baseUrl: DOWN_URL, timeoutMs: 200 }, /plan_diagnostics did not pass for the symptom \(the verifier was not reached\)/],
      [at(repair), /plan_diagnostics did not pass for the symptom \(it answered repair\)/],
      [at(none), /plan_diagnostics named no read-only collector/],
    ]) {
      const result = await evaluateAskOptions(one({ symptom: SYMPTOM }), runtime({ verifierOptions }));
      assert.deepEqual([result.ok, result.code], [false, "plan-unavailable"]);
      assert.match(result.reason, pattern);
      assert.equal(Object.hasOwn(result, "options"), false);
      assert.equal(result.reason.includes("requiredCollectors"), false, "a list is not offered as a way round the plan");
      // A list of the caller's own, an empty one included, does not get round it.
      for (const requiredCollectors of [[], [BROKER], [BROKER, ISR, STORAGE]]) {
        const listed = await evaluateAskOptions(one({ symptom: SYMPTOM, requiredCollectors }), runtime({ verifierOptions, requiredCollectors: [BROKER] }));
        assert.deepEqual(listed, result);
      }
      assert.deepEqual(await plannedCollectors(SYMPTOM, verifierOptions), { ok: false, code: "plan-unavailable", reason: result.reason });
    }
    assert.equal((await plannedCollectors("lag", at(plan))).code, "plan-unavailable");
  } finally {
    await plan.close();
    await repair.close();
    await none.close();
  }
});

// ---- 5. Pi ------------------------------------------------------------------------------------------------

const assistant = (text) => ({ message: { role: "assistant", content: [{ type: "text", text }] } });
const user = (text) => ({ message: { role: "user", content: text } });
const shownText = (result) => result.message.content.map((part) => part.text).join("\n");

async function withPi(run) {
  const saved = process.env.KAFKA_SRE_CONFIG;
  const dir = await tempDir("pi");
  const file = path.join(dir, "clusters.json");
  await writeFile(file, JSON.stringify({ environments: environmentList() }), "utf8");
  process.env.KAFKA_SRE_CONFIG = file;
  const load = (options = {}) => {
    const handlers = {};
    const sent = [];
    const pi = {
      on(name, fn) { handlers[name] = fn; },
      sendUserMessage(text, how) { sent.push({ text, how }); },
    };
    writeGate(pi, {
      now: NOW,
      memoryDir: path.join(dir, "memory"),
      auditDir: path.join(dir, "audit"),
      verifyExecution: PASS,
      reviewText: async () => null,
      // A file that is not there: the rules alone, whatever config/ holds on this machine.
      optionEvalConfigFile: path.join(dir, "option-eval.json"),
      ...options,
    });
    return { handlers, sent };
  };
  try {
    await run({ load, dir });
  } finally {
    if (saved === undefined) delete process.env.KAFKA_SRE_CONFIG;
    else process.env.KAFKA_SRE_CONFIG = saved;
  }
}

const THREE = { question: "The broker is not ready. What next?", requiredCollectors: [BROKER], options: [
  { label: "Delete the prod pod", command: DENIED },
  { label: "Read the pods", command: READ, observes: [BROKER] },
  { label: "Annotate the pod", command: HELD_WRITE },
] };

test("Pi replaces an option block with the harness's own card, and runs nothing", async () => {
  await withPi(async ({ load, dir }) => {
    const { handlers, sent } = load();
    assert.equal(await handlers.message_end(assistant("No block in this reply.")), undefined);
    await handlers.message_end(user("why is the broker not ready"));
    const result = await handlers.message_end(assistant(`Here is what I would weigh.\n\n${block(THREE)}\n\nTell me which one.`));
    const shown = shownText(result);
    assert.equal(shown.includes("ASK_OPTIONS"), false, "the raw block is not shown");
    assert.equal(shown.includes('"options"'), false);
    assert.match(shown, /^Here is what I would weigh\.\n\nTell me which one\.\n\nKafka SRE option check: 3 options checked by the write gate, 2 of them by the verifier too, and scored by the harness\. Nothing was run\. 1 is refused and cannot be chosen\.\nQuestion: The broker is not ready\. What next\?\n1\. Read the pods\n/);
    assert.match(shown, /^3\. \[BLOCKED — not selectable\] Delete the prod pod$/m);
    assert.equal(shown.includes(DENIED), false);
    assert.equal(shown.match(/^ {3}Risk: {3}\d{1,3}% /gm).length, 3);
    assert.deepEqual(sent, [], "no menu was asked for, so nothing is sent");
    // No UI is used unless the caller turns the menu on.
    let selects = 0;
    const ui = { hasUI: true, ui: { select: async () => { selects += 1; return undefined; } } };
    await handlers.message_end(assistant(block(THREE)), ui);
    assert.equal(selects, 0);

    // A block that is refused, or that cannot be scored, says so and is still taken out.
    for (const [text, pattern] of [
      [block({ ...THREE, observedCollectors: [BROKER] }), /^Kafka SRE option check: Not scored\. The option block carries "observedCollectors"\./],
      [block("{ not json"), /^Kafka SRE option check: Not scored\. The option block is not JSON\.$/],
      [`${block(THREE)}\n${block(THREE)}`, /^Kafka SRE option check: Not scored\. The reply holds more than one option block\./],
    ]) {
      const refused = shownText(await handlers.message_end(assistant(text)));
      assert.match(refused, pattern);
      assert.equal(refused.includes("<ASK_OPTIONS>"), false);
      assert.equal(/Risk: {3}\d/.test(refused), false);
    }

    // Switched off in the config: no card and no score.
    const offFile = path.join(dir, "off.json");
    await writeFile(offFile, JSON.stringify({ enabled: false }), "utf8");
    const off = shownText(await load({ optionEvalConfigFile: offFile }).handlers.message_end(assistant(block(THREE))));
    assert.match(off, /^Kafka SRE option check: Not scored\. Option scoring is turned off/);
    // A config that cannot be read falls back to the rules alone.
    const badFile = path.join(dir, "bad.json");
    await writeFile(badFile, `{ "apiKey": "${KEY}"`, "utf8");
    const soft = shownText(await load({ optionEvalConfigFile: badFile }).handlers.message_end(assistant(block(THREE))));
    assert.match(soft, /3 options checked/);
    assert.equal(soft.includes(KEY), false);
  });
});

test("Pi always asks plan_diagnostics for a block's symptom, and fails closed without it", async () => {
  const plan = await startFixture({ byTool: { plan_diagnostics: planScript([BROKER, ISR]) } });
  try {
    await withPi(async ({ load }) => {
      const request = { ...THREE, symptom: SYMPTOM, requiredCollectors: [BROKER] };
      const down = load({ verifierUrl: DOWN_URL, verifierTimeoutMs: 200 });
      const refused = shownText(await down.handlers.message_end(assistant(`Options.\n\n${block(request)}`)));
      assert.match(refused, /^Options\.\n\nKafka SRE option check: Not scored\. plan_diagnostics did not pass for the symptom \(the verifier was not reached\)/);
      assert.equal(/Risk: {3}\d/.test(refused), false);
      assert.equal(refused.includes("<ASK_OPTIONS>"), false);

      // The block's own short list does not stand in for the plan: ISR is still required.
      const up = load({ verifierUrl: plan.url, verifierTimeoutMs: 5000 });
      const scored = shownText(await up.handlers.message_end(assistant(block(request))));
      assert.match(scored, /3 options checked/);
      assert.match(scored, /Missing required read-only check\(s\)[^\n]*inspect-isr-status/);
      assert.equal(plan.requests.some((entry) => entry.body.symptom === SYMPTOM), true);
    });
  } finally {
    await plan.close();
  }
});

test("Pi offers only the options that were not refused, and a choice runs nothing", async () => {
  await withPi(async ({ load }) => {
    const menus = [];
    const ctx = (pick) => ({ hasUI: true, ui: { select: async (title, labels) => { menus.push({ title, labels }); return pick(labels); } } });
    const { handlers, sent } = load({ interactiveSelect: true });
    await handlers.message_end(user("why is the broker not ready"));

    const chosen = shownText(await handlers.message_end(assistant(block(THREE)), ctx((labels) => labels[1])));
    assert.equal(menus.length, 1);
    assert.equal(menus[0].title, "The broker is not ready. What next?");
    assert.deepEqual(menus[0].labels, ["1. Read the pods", "2. Annotate the pod"]);
    assert.equal(menus[0].labels.some((label) => label.includes("Delete") || label.includes("BLOCKED")), false, "a refused option is never in the menu");
    assert.match(chosen, /\nThe operator chose option 2\. Annotate the pod\. Nothing was run\.$/);
    assert.deepEqual(sent, [{
      text: "Kafka SRE option check: the operator chose option 2. Annotate the pod. Nothing was run. A command or a tool call for it still goes through the write gate and the verifier.",
      how: { deliverAs: "followUp" },
    }]);
    // The echo of that follow-up is not a new operator prompt, so the menu budget is not refilled.
    assert.equal(await handlers.message_end(user(sent[0].text)), undefined);

    // An answer that is not one of the labels, a refused label included, chooses nothing.
    const spoofed = shownText(await handlers.message_end(assistant(block(THREE)), ctx(() => "3. Delete the prod pod")));
    assert.match(spoofed, /\nNo option was chosen\.$/);
    assert.equal(sent.length, 1);
    const dismissed = shownText(await handlers.message_end(assistant(block(THREE)), ctx(() => undefined)));
    assert.match(dismissed, /\nNo option was chosen\.$/);
    assert.equal(sent.length, 1);
    // Three menus for one operator prompt, then the card alone.
    assert.equal(menus.length, 3);
    const fourth = shownText(await handlers.message_end(assistant(block(THREE)), ctx((labels) => labels[0])));
    assert.equal(menus.length, 3);
    assert.equal(/operator chose|No option was chosen/.test(fourth), false);
    assert.match(fourth, /3 options checked/);
    // A new operator prompt starts a new budget.
    await handlers.message_end(user("and now?"));
    await handlers.message_end(assistant(block(THREE)), ctx((labels) => labels[0]));
    assert.equal(menus.length, 4);
    assert.equal(sent.length, 2);

    // With every option refused there is no menu, and without a UI there is none either.
    const allRefused = { options: [{ label: "Delete the prod pod", command: DENIED }, { label: "Patch the cluster", command: REDIRECTED }] };
    const fresh = load({ interactiveSelect: true });
    const before = menus.length;
    const none = shownText(await fresh.handlers.message_end(assistant(block(allRefused)), ctx((labels) => labels[0])));
    assert.match(none, /2 are refused and cannot be chosen\./);
    await fresh.handlers.message_end(assistant(block(THREE)), { hasUI: false, ui: ctx((labels) => labels[0]).ui });
    await fresh.handlers.message_end(assistant(block(THREE)), { hasUI: true, ui: {} });
    await fresh.handlers.message_end(assistant(block(THREE)), undefined);
    assert.equal(menus.length, before);
    assert.deepEqual(fresh.sent, []);
    // A menu that throws leaves the card as it is.
    const thrown = shownText(await fresh.handlers.message_end(assistant(block(THREE)), { hasUI: true, ui: { select: async () => { throw new Error("closed"); } } }));
    assert.match(thrown, /3 options checked/);
    assert.equal(/operator chose|No option was chosen/.test(thrown), false);
  });
});

test("Pi never offers a command the verifier checked and did not pass, in the card or in the menu", async () => {
  await withPi(async ({ load }) => {
    const request = { question: "What next?", options: [
      { label: "Annotate the pod", command: HELD_WRITE },
      { label: "Read the pods", command: READ },
      { label: "Read the events", command: READ_EVENTS },
    ] };
    for (const [name, review] of NOT_A_PASS) {
      for (const notPassed of [HELD_WRITE, READ]) {
        const where = `${name}: ${notPassed}`;
        const menus = [];
        const { handlers, sent } = load({
          interactiveSelect: true,
          verifyExecution: async (command) => (command === notPassed ? { ...review } : PASS()),
        });
        await handlers.message_end(user("what next"));
        const ctx = { hasUI: true, ui: { select: async (title, labels) => { menus.push(labels); return labels[0]; } } };
        const shown = shownText(await handlers.message_end(assistant(block(request)), ctx));
        const refusedLabel = notPassed === HELD_WRITE ? "Annotate the pod" : "Read the pods";

        // The card: refused, pinned, hidden, and its gate line reports the refusal.
        assert.match(shown, /^Kafka SRE option check: 3 options checked by the write gate and the verifier, and scored by the harness\. Nothing was run\. 1 is refused and cannot be chosen\.$/m, where);
        assert.match(shown, new RegExp(`^3\\. \\[BLOCKED ${DASH} not selectable\\] ${refusedLabel}\\n {3}Risk: {3}100% \\(CRITICAL\\) ${DASH} [^\\n]+\\n {3}Solves: 0% \\([A-Z]+\\) ${DASH} [^\\n]+\\n {3}Gate: block, refused\\. The verifier checked the command and answered [^\\n]+, not pass, so it is refused\\.$`, "m"), where);
        assert.equal(shown.includes(notPassed), false, `${where}: the command is hidden`);
        assert.equal(shown.match(/with a verifier pass/g).length, 2, where);

        // The menu: the two that passed, and never the one that did not.
        assert.equal(menus.length, 1, where);
        assert.equal(menus[0].length, 2, where);
        assert.equal(menus[0].some((label) => label.includes(refusedLabel)), false, where);
        assert.equal(sent.length, 1, where);
        assert.equal(sent[0].text.includes(refusedLabel), false, where);
        // Naming the refused option as the answer chooses nothing.
        const spoofed = shownText(await handlers.message_end(assistant(block(request)), { hasUI: true, ui: { select: async () => `3. ${refusedLabel}` } }));
        assert.match(spoofed, /\nNo option was chosen\.$/, where);
        assert.equal(sent.length, 1, where);
      }
    }
    // When the only option was checked and not passed, there is no menu at all.
    for (const [name, review] of NOT_A_PASS.slice(0, 2)) {
      let selects = 0;
      const { handlers, sent } = load({ interactiveSelect: true, verifyExecution: async () => ({ ...review }) });
      const shown = shownText(await handlers.message_end(assistant(block({ options: [request.options[0]] })), { hasUI: true, ui: { select: async () => { selects += 1; return undefined; } } }));
      assert.equal(selects, 0, name);
      assert.deepEqual(sent, [], name);
      assert.match(shown, /1 is refused and cannot be chosen\./, name);
    }
  });
});

test("Pi says so when only the write gate's rules ran: tool calls never claim a verifier check", async () => {
  await withPi(async ({ load }) => {
    let asked = 0;
    const menus = [];
    const { handlers } = load({ interactiveSelect: true, verifyExecution: async () => { asked += 1; return PASS(); } });
    const request = { question: "Which tool?", options: [
      { label: "Read a file", tool: { name: "read", arguments: { path: "README.md" } } },
      { label: "Edit a file", tool: { name: "edit", arguments: { path: "README.md" } } },
      { label: "List the subjects", tool: { name: "mcp__schema-registry-lab__get_subjects", arguments: {} } },
    ] };
    const shown = shownText(await handlers.message_end(assistant(block(request)), { hasUI: true, ui: { select: async (title, labels) => { menus.push(labels); return undefined; } } }));
    assert.equal(asked, 0, "the verifier was never asked");
    assert.match(shown, /^Kafka SRE option check: 3 options checked by the write gate only, none by the verifier, and scored by the harness\. Nothing was run\./m);
    assert.equal(shown.includes("and the verifier"), false, shown);
    assert.equal(shown.includes("with a verifier pass"), false, shown);
    assert.match(shown, /^ {3}Gate: allow, by the write gate's rules alone: the verifier did not check it\.$/m);
    assert.match(shown, /^ {3}Gate: ask, by the write gate's rules alone: the verifier did not check it\. It runs only when the operator approves that call\.$/m);
    assert.equal(menus.length, 1);
  });
});

test("with the real review, a score the model wrote beside its block is replaced and the card still stands", async () => {
  const pass = await startFixture({ kind: "pass" });
  try {
    await withPi(async ({ load }) => {
      const { handlers } = load({ reviewText: undefined, verifierUrl: pass.url, verifierTimeoutMs: 5000 });
      const reply = `I would read the pods first.\n\nRisk: 2% (LOW) ${DASH} it only reads.\n\n${block(THREE)}\n\nDisk usage is at 85% on broker 2.`;
      const shown = shownText(await handlers.message_end(assistant(reply)));
      assert.equal(shown.includes("Risk: 2% (LOW)"), false, shown);
      assert.equal(shown.includes(OPTION_SCORE_NOTE), true, shown);
      assert.equal(shown.includes("Disk usage is at 85% on broker 2."), true);
      assert.equal(shown.includes("<ASK_OPTIONS>"), false);
      assert.match(shown, /Kafka SRE option check: 3 options checked/);
      assert.match(shown, /^\d\. \[BLOCKED — not selectable\] Delete the prod pod$/m);
      // The card is written after the review, so its own lines are not taken for the model's.
      assert.equal(shown.match(/^ {3}Risk: {3}\d{1,3}% /gm).length, 3);
    });
  } finally {
    await pass.close();
  }
});

// ---- 6. the Claude Code hook ------------------------------------------------------------------------------

test("the Claude Code hook adds Risk and Solves to an ask, and to nothing else", async () => {
  const dir = await tempDir("hook");
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments: environmentList(TODAY) }), "utf8");
  const pass = await startFixture({ kind: "pass" });
  const scorer = await systemOneServer();
  const env = (more = {}) => ({
    KAFKA_SRE_CONFIG: config,
    KAFKA_SRE_VERIFIER_URL: pass.url,
    KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000",
    KAFKA_SRE_AUDIT: path.join(dir, "audit"),
    KAFKA_SRE_MEMORY: path.join(dir, "memory"),
    KAFKA_SRE_OPTION_EVAL_CONFIG: path.join(dir, "absent.json"),
    ...more,
  });
  const hook = async (command, more) => {
    const run = await runNode(["scripts/claude-gate.mjs"], { input: JSON.stringify({ tool_name: "Bash", tool_input: { command } }), env: env(more) });
    assert.equal(run.stderr, "");
    return run.stdout === "" ? null : JSON.parse(run.stdout).hookSpecificOutput;
  };
  const TWO_LINES = /^Kafka SRE write gate: [^\n]+\n\nRisk: {3}(\d{1,3})% \(([A-Z]+)\) — [^\n]+\nSolves: (\d{1,3})% \(([A-Z ]+)\) — [^\n]+$/;
  try {
    const asked = await hook(HELD_WRITE);
    assert.equal(asked.permissionDecision, "ask");
    const lines = TWO_LINES.exec(asked.permissionDecisionReason);
    assert.ok(lines, asked.permissionDecisionReason);
    assert.ok(Number(lines[1]) >= 25 && Number(lines[1]) < 100);
    assert.ok(Number(lines[3]) <= 35, "no check was observed, so Solves is capped");

    // A refusal is the line it always was, and a read has nothing to say.
    for (const command of [DENIED, REDIRECTED]) {
      const refused = await hook(command);
      assert.equal(refused.permissionDecision, "deny");
      assert.match(refused.permissionDecisionReason, /^Kafka SRE write gate: [^\n]+$/);
      assert.equal(/Risk:|Solves:/.test(refused.permissionDecisionReason), false);
    }
    assert.equal(await hook(READ), null);

    // Switched off: the ask is the line it always was.
    const offFile = path.join(dir, "off.json");
    await writeFile(offFile, JSON.stringify({ enabled: false }), "utf8");
    const off = await hook(HELD_WRITE, { KAFKA_SRE_OPTION_EVAL_CONFIG: offFile });
    assert.equal(off.permissionDecision, "ask");
    assert.equal(off.permissionDecisionReason, asked.permissionDecisionReason.split("\n\n")[0]);

    // A config that cannot be read never changes the answer: the rules alone.
    const badFile = path.join(dir, "bad.json");
    await writeFile(badFile, `{ "enabled": true, "apiKey": "${KEY}"`, "utf8");
    const soft = await hook(HELD_WRITE, { KAFKA_SRE_OPTION_EVAL_CONFIG: badFile });
    assert.equal(soft.permissionDecisionReason, asked.permissionDecisionReason);

    // A backend on this machine: the key comes from the variable the config names.
    const jevFile = path.join(dir, "jev.json");
    await writeFile(jevFile, JSON.stringify({ enabled: true, backend: "jev", baseUrl: scorer.url, allowRemote: true, apiKeyEnv: KEY_ENV, timeoutMs: 5000 }), "utf8");
    const scored = await hook(HELD_WRITE, { KAFKA_SRE_OPTION_EVAL_CONFIG: jevFile, [KEY_ENV]: KEY });
    assert.equal(scored.permissionDecision, "ask");
    assert.match(scored.permissionDecisionReason, TWO_LINES);
    assert.equal(scored.permissionDecisionReason.includes(KEY), false);
    assert.ok(scorer.requests.length >= 1);
    assert.equal(scorer.requests.every((request) => request.authorization === `Bearer ${KEY}` && request.url === "/systemone"), true);
    assert.equal(JSON.stringify(scorer.requests.map((request) => request.body)).includes(KEY), false);
    // A backend that does not answer still leaves the ask and its two lines.
    await writeFile(jevFile, JSON.stringify({ enabled: true, backend: "jev", baseUrl: `${DOWN_URL}/systemone`, allowRemote: true, apiKeyEnv: KEY_ENV, timeoutMs: 200 }), "utf8");
    const fallen = await hook(HELD_WRITE, { KAFKA_SRE_OPTION_EVAL_CONFIG: jevFile, [KEY_ENV]: KEY });
    assert.equal(fallen.permissionDecisionReason, asked.permissionDecisionReason);
  } finally {
    await pass.close();
    await scorer.close();
  }
});

// ---- 7. the options command -------------------------------------------------------------------------------

// One receipt as a run writes it: the hash of its return code and output, and the hash of the receipt before it.
function receiptOf(nodeId, literal, code = 0, before = null) {
  const receipt = { return_code: code, stdout: "", stderr: "" };
  return { stepIndex: 0, nodeId, literal, substituted: false, truncated: false, failureClass: null, receipt, receiptHash: receiptHash(receipt), predecessor_receipt_hash: before };
}

// What `diagnose --symptom --json` prints for lab: the broker read answered, the storage read failed.
function diagnoseBody(overrides = {}) {
  const base = "kubectl --context ctx-options-lab -n kafka";
  return {
    ok: true,
    dryRun: false,
    cluster: "lab",
    namespace: "kafka",
    source: "ontology",
    runbook: null,
    planSource: "ontology",
    stopReason: "completed",
    planHash: `sha256:${"a".repeat(64)}`,
    receipts: [
      receiptOf("inspect-broker-health", `${base} get pods -l strimzi.io/cluster=lab -o wide`),
      receiptOf("inspect-storage-status", `${base} get pvc -l strimzi.io/cluster=lab`, 1, receiptHash({ return_code: 0, stdout: "", stderr: "" })),
    ],
    notChecked: [],
    mappedCollectors: [
      { collector: BROKER, nodeId: "inspect-broker-health", covers: "x" },
      { collector: STORAGE, nodeId: "inspect-storage-status", covers: "x" },
    ],
    unmappedCollectors: [ISR],
    // The file's own list is not what counts: the receipts are.
    observedCollectors: [BROKER, STORAGE, ISR],
    ...overrides,
  };
}

test("the options command checks, scores and ranks a file of options, and runs none of them", async () => {
  const dir = await tempDir("cli");
  const put = async (name, value) => {
    const file = path.join(dir, name);
    await writeFile(file, typeof value === "string" ? value : JSON.stringify(value), "utf8");
    return file;
  };
  const config = await put("clusters.json", { environments: environmentList(TODAY) });
  const evalFile = await put("eval.json", { enabled: true, backend: "deterministic", timeoutMs: 1500 });
  const request = { question: "The broker is not ready. What next?", requiredCollectors: [BROKER, STORAGE, ISR], options: [
    { label: "Delete the prod pod", command: DENIED },
    { label: "Restart the broker", command: LAB_WRITE },
    { label: "Read the events", command: READ_EVENTS, observes: [ISR] },
  ] };
  const file = await put("options.json", request);
  const diagnosed = await put("diagnose.json", diagnoseBody());
  const pass = await startFixture({ byTool: { plan_diagnostics: planScript([BROKER, ISR]) } });
  const scorer = await systemOneServer();
  // The option-eval rows of every run go to a folder of their own, never to the harness's memory.
  const memory = path.join(await tempDir("cli-memory"), "memory");
  const options = (args, { url = pass.url, env = {} } = {}) => runNode(["src/cli.mjs", "options", ...args], {
    env: { KAFKA_SRE_VERIFIER_URL: url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: url === DOWN_URL ? "200" : "5000", KAFKA_SRE_MEMORY: memory, ...env },
  });
  const base = ["--cluster", "lab", "--config", config, "--option-eval-config", evalFile];
  try {
    const before = (await readdir(dir)).sort();
    const text = await options([...base, "--file", file, "--no-llm"]);
    assert.equal(text.code, 0, text.stderr);
    assert.equal(text.stderr, "");
    assert.match(text.stdout, /^Kafka SRE options: cluster lab, backend deterministic \(no model was asked\)\.\nRequired read-only checks: [^\n]+\. Observed: none\.\nKafka SRE option check: 3 options checked by the write gate, 2 of them by the verifier too, and scored by the harness\. Nothing was run\. 1 is refused and cannot be chosen\.\n/);
    assert.match(text.stdout, /^1\. Read the events$/m);
    assert.match(text.stdout, /^3\. \[BLOCKED — not selectable\] Delete the prod pod$/m);
    assert.equal(text.stdout.includes(DENIED), false);
    assert.deepEqual((await readdir(dir)).sort(), before, "nothing was written beside the files");
    // Started in an empty folder, with every place a command writes to pointed into it: the
    // only thing written is the option-eval record, one trace line and one action row.
    const empty = await tempDir("cli-cwd");
    const elsewhere = await runNode([path.join(root, "src", "cli.mjs"), "options", ...base, "--file", file, "--no-llm"], {
      cwd: empty,
      env: {
        KAFKA_SRE_VERIFIER_URL: pass.url,
        KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000",
        KAFKA_SRE_MEMORY: path.join(empty, "memory"),
        KAFKA_SRE_AUDIT: path.join(empty, "audit"),
      },
    });
    assert.equal(elsewhere.code, 0, elsewhere.stderr);
    assert.equal(elsewhere.stdout, text.stdout);
    assert.deepEqual(await readdir(empty), ["memory"], "no audit line and no file: only the option-eval record");
    // index.json is the memory index every action row refreshes.
    assert.deepEqual((await readdir(path.join(empty, "memory"))).sort(), ["actions", "index.json", "traces"]);
    const month = (await readdir(path.join(empty, "memory", "actions")))[0];
    const rows = (await readFile(path.join(empty, "memory", "actions", month, "log.jsonl"), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
    assert.equal(rows.length, 1);
    assert.equal(rows[0].kind, "option-eval");
    // Since #97 the row also lists one candidate for each option, as hashes and never as words.
    const { candidates, ...summary } = rows[0].option_eval;
    assert.deepEqual(summary, { backend: "deterministic", option_count: 3, selectable_count: 2, risk_pct: 0, solves_pct: rows[0].option_eval.solves_pct, epistemic_cap_pct: rows[0].option_eval.epistemic_cap_pct, operator: "shown" });
    assert.equal(candidates.length, 3);
    for (const candidate of candidates) {
      assert.match(candidate.hypothesis_sha256, /^[0-9a-f]{64}$/);
      assert.equal(Object.hasOwn(candidate, "hypothesis") || Object.hasOwn(candidate, "target"), false);
    }
    // The row is numbers, fixed words and hashes: no label and no command of an option.
    for (const text of [DENIED, LAB_WRITE, READ_EVENTS, "Restart the broker", "Read the events"]) assert.equal(JSON.stringify(rows).includes(text), false, text);
    // KAFKA_SRE_TRACES=0 keeps the trace line back. The action row is still written.
    const traceless = await tempDir("cli-traceless");
    const untraced = await runNode([path.join(root, "src", "cli.mjs"), "options", ...base, "--file", file, "--no-llm"], {
      cwd: traceless,
      env: {
        KAFKA_SRE_VERIFIER_URL: pass.url,
        KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000",
        KAFKA_SRE_MEMORY: path.join(traceless, "memory"),
        KAFKA_SRE_AUDIT: path.join(traceless, "audit"),
        KAFKA_SRE_TRACES: "0",
      },
    });
    assert.equal(untraced.code, 0, untraced.stderr);
    assert.equal(untraced.stdout, text.stdout);
    assert.deepEqual((await readdir(path.join(traceless, "memory"))).sort(), ["actions", "index.json"], "no memory/traces with KAFKA_SRE_TRACES=0");

    // --diagnose-file: the receipts are worked out again, and the file's own list is not believed.
    const json = await options([...base, "--file", file, "--diagnose-file", diagnosed, "--no-llm", "--json"]);
    assert.equal(json.code, 0, json.stderr);
    const data = JSON.parse(json.stdout);
    assert.equal(data.schema_version, 1);
    assert.equal(data.cluster, "lab");
    assert.equal(data.backend, "deterministic");
    assert.equal(data.backend_used, false);
    assert.deepEqual(data.required_collectors, [BROKER, STORAGE, ISR]);
    assert.deepEqual(data.observed_collectors, [BROKER], "only the read that exited 0 counts");
    const ranked = Object.fromEntries(data.options.map((entry) => [entry.label, entry]));
    assert.deepEqual(data.options.map((entry) => entry.rank), [1, 2, 3]);
    assert.deepEqual([ranked["Delete the prod pod"].gate, ranked["Delete the prod pod"].blocked, ranked["Delete the prod pod"].risk_percent, ranked["Delete the prod pod"].solves_percent, ranked["Delete the prod pod"].rank], ["deny", true, 100, 0, 3]);
    assert.deepEqual([ranked["Read the events"].gate, ranked["Read the events"].risk_percent, ranked["Read the events"].solves_band, ranked["Read the events"].verified], ["allow", 0, "INFO GAIN", true]);
    // One of three required checks observed: round(35 + 65 * 1 / 3) caps the change.
    assert.equal(ranked["Restart the broker"].ceiling_percent, 57);
    assert.ok(ranked["Restart the broker"].solves_percent <= 57);
    const unobserved = JSON.parse((await options([...base, "--file", file, "--no-llm", "--json"])).stdout);
    assert.deepEqual(unobserved.observed_collectors, []);
    assert.equal(unobserved.options.find((entry) => entry.label === "Restart the broker").ceiling_percent, 35);

    // A diagnose file for another environment, a preview, or one that is not there is refused.
    for (const [value, pattern] of [
      [diagnoseBody({ cluster: "held" }), /The diagnose file is for cluster "held"/],
      [diagnoseBody({ dryRun: true }), /dry-run diagnose preview/],
      ["not json", /The diagnose file is not JSON/],
    ]) {
      const refused = await options([...base, "--file", file, "--diagnose-file", await put("other.json", value), "--no-llm"]);
      assert.equal(refused.code, 1);
      assert.equal(refused.stdout, "");
      assert.match(refused.stderr, pattern);
    }

    // A symptom with no list asks plan_diagnostics, and fails closed when the verifier is down.
    const withSymptom = await put("symptom.json", { symptom: SYMPTOM, options: request.options });
    const planned = JSON.parse((await options([...base, "--file", withSymptom, "--no-llm", "--json"])).stdout);
    assert.deepEqual(planned.required_collectors, [BROKER, ISR]);
    assert.equal(planned.symptom, SYMPTOM);
    const closed = await options([...base, "--file", withSymptom, "--no-llm"], { url: DOWN_URL });
    assert.equal(closed.code, 1);
    assert.equal(closed.stdout, "");
    assert.match(closed.stderr, /The options were not scored\. plan_diagnostics did not pass for the symptom \(the verifier was not reached\)/);
    // --symptom names it on the command line. The file's own list is added to the plan's checks and never replaces them.
    const planCalls = () => pass.requests.filter((entry) => entry.url.includes("plan")).length;
    const fromFlag = async (name, value, expected) => {
      const before = planCalls();
      const run = await options([...base, "--file", await put(name, value), "--symptom", SYMPTOM, "--no-llm", "--json"]);
      assert.equal(run.code, 0, `${name}\n${run.stderr}`);
      const data_ = JSON.parse(run.stdout);
      assert.equal(data_.symptom, SYMPTOM, name);
      assert.deepEqual(data_.required_collectors, expected, name);
      assert.equal(planCalls(), before + 1, `${name}: plan_diagnostics was asked`);
    };
    await fromFlag("flag-only.json", { options: request.options }, [BROKER, ISR]);
    await fromFlag("flag-empty-list.json", { requiredCollectors: [], options: request.options }, [BROKER, ISR]);
    await fromFlag("flag-own-list.json", { requiredCollectors: [STORAGE], options: request.options }, [STORAGE, BROKER, ISR]);
    await fromFlag("flag-same.json", { symptom: SYMPTOM, requiredCollectors: [], options: request.options }, [BROKER, ISR]);
    // The same from the file alone: a list beside the symptom, an empty one included, does not skip the plan.
    for (const [name, requiredCollectors, expected] of [["file-empty-list.json", [], [BROKER, ISR]], ["file-own-list.json", [STORAGE], [STORAGE, BROKER, ISR]]]) {
      const before = planCalls();
      const run = await options([...base, "--file", await put(name, { symptom: SYMPTOM, requiredCollectors, options: request.options }), "--no-llm", "--json"]);
      assert.deepEqual(JSON.parse(run.stdout).required_collectors, expected, name);
      assert.equal(planCalls(), before + 1, name);
    }
    // The planned checks cap the score: with ISR and the broker required and none observed, a change is held at 35.
    // The lowest ceiling holds: a restart of the broker is aimed at another subsystem than the
    // symptom (under-replicated partitions), so its ceiling is the mismatch one, 15.
    const capped = JSON.parse((await options([...base, "--file", await put("capped.json", { symptom: SYMPTOM, requiredCollectors: [], options: request.options }), "--no-llm", "--json"])).stdout);
    const restart = capped.options.find((entry) => entry.label === "Restart the broker");
    assert.equal(restart.ceiling_percent, 15);
    // The plan was applied all the same: the driver names the planned checks as missing.
    assert.deepEqual(capped.required_collectors, [BROKER, ISR]);
    assert.match(restart.solves_driver, /^Missing required read-only check\(s\): /);
    assert.equal(restart.solves_driver.includes(BROKER) && restart.solves_driver.includes(ISR), true, restart.solves_driver);
    // Fail closed, whatever list the file gives: no card, no JSON, exit 1.
    const repairing = await startFixture({ byTool: { plan_diagnostics: { kind: "scripted", verdict: "repair", claim: "unverified", violations: [] } } });
    const naming = await startFixture({ byTool: { plan_diagnostics: planScript([]) } });
    try {
      for (const [url, pattern] of [
        [DOWN_URL, /^The options were not scored\. plan_diagnostics did not pass for the symptom \(the verifier was not reached\)/],
        [repairing.url, /^The options were not scored\. plan_diagnostics did not pass for the symptom \(it answered repair\)/],
        [naming.url, /^The options were not scored\. plan_diagnostics named no read-only collector/],
      ]) {
        for (const [name, value, flag] of [
          ["closed-flag.json", { options: request.options }, true],
          ["closed-flag-list.json", { requiredCollectors: [BROKER, STORAGE, ISR], options: request.options }, true],
          ["closed-flag-empty.json", { requiredCollectors: [], options: request.options }, true],
          ["closed-file-empty.json", { symptom: SYMPTOM, requiredCollectors: [], options: request.options }, false],
          ["closed-file-list.json", { symptom: SYMPTOM, requiredCollectors: [BROKER, STORAGE, ISR], options: request.options }, false],
        ]) {
          for (const more of [[], ["--json"]]) {
            const run = await options([...base, "--file", await put(name, value), ...(flag ? ["--symptom", SYMPTOM] : []), "--no-llm", ...more], { url });
            assert.equal(run.code, 1, `${name} ${url}`);
            assert.equal(run.stdout, "", `${name}: no card and no score`);
            assert.match(run.stderr, pattern, name);
            assert.equal(/Risk:|Solves:/.test(run.stderr), false, name);
          }
        }
      }
    } finally {
      await repairing.close();
      await naming.close();
    }

    // One --symptom, a real symptom id, and the same symptom as the file when both give one.
    const other = "ksre:symptom/consumer-lag";
    for (const [args, pattern] of [
      [["--file", file, "--symptom", SYMPTOM, "--symptom", SYMPTOM], /^options takes one --symptom\.$/m],
      [["--file", file, "--symptom", SYMPTOM, "--symptom", other], /^options takes one --symptom\.$/m],
      [["--file", file, "--symptom", "consumer lag"], /^--symptom needs a ksre:symptom id/m],
      [["--file", file, "--symptom", "ksre:collector/inspect-isr-status"], /^--symptom needs a ksre:symptom id/m],
      [["--file", file, "--symptom", `ksre:symptom/${KEY}`], /^--symptom needs a ksre:symptom id/m],
      [["--file", file, "--symptom", ""], /--symptom needs a/m],
      [["--file", file, "--symptom"], /--symptom needs a/m],
      [["--file", withSymptom, "--symptom", other], /^--symptom and the options file name different symptoms\./m],
    ]) {
      const before = planCalls();
      const run = await options([...base, ...args, "--no-llm"]);
      assert.equal(run.code, 1, args.join(" "));
      assert.equal(run.stdout, "", args.join(" "));
      assert.match(run.stderr, pattern, args.join(" "));
      assert.equal(run.stderr.includes(KEY), false);
      assert.equal(planCalls(), before, "refused before the verifier is asked");
    }

    // With the verifier down and no symptom, every option fails closed, the read too.
    const down = await options([...base, "--file", file, "--no-llm", "--json"], { url: DOWN_URL });
    assert.equal(down.code, 0, down.stderr);
    assert.equal(JSON.parse(down.stdout).options.every((entry) => entry.blocked && entry.risk_percent === 100 && entry.solves_percent === 0), true);

    // A backend in the config: --no-llm asks no model. Without it, the key comes from the .env named.
    const jev = await put("jev.json", { enabled: true, backend: "jev", baseUrl: scorer.url, allowRemote: true, apiKeyEnv: KEY_ENV, timeoutMs: 5000 });
    const envFile = await put("scorer.env", `${KEY_ENV}=${KEY}\n`);
    const jevBase = ["--cluster", "lab", "--config", config, "--option-eval-config", jev, "--file", file];
    const quiet = await options([...jevBase, "--no-llm", "--llm-env", envFile]);
    assert.equal(quiet.code, 0, quiet.stderr);
    assert.match(quiet.stdout, /backend deterministic \(no model was asked\)/);
    assert.equal(scorer.requests.length, 0, "--no-llm sends nothing");
    const asked = await options([...jevBase, "--llm-env", envFile]);
    assert.equal(asked.code, 0, asked.stderr);
    assert.match(asked.stdout, /^Kafka SRE options: cluster lab, backend jev\.$/m);
    assert.ok(scorer.requests.length >= 1);
    assert.equal(scorer.requests.every((entry) => entry.authorization === `Bearer ${KEY}`), true);
    assert.equal(`${asked.stdout}${asked.stderr}`.includes(KEY), false);
    // The refused option is scored from its word alone: its command is never sent to a backend.
    assert.equal(JSON.stringify(scorer.requests.map((entry) => entry.body)).includes("ctx-options-prod"), false);
    assert.match(asked.stdout, /^3\. \[BLOCKED — not selectable\] Delete the prod pod$/m);

    // What stops the command, with exit code 1 and nothing on stdout.
    const stops = [
      [["--cluster", "lab", "--config", config, "--option-eval-config", await put("off.json", { enabled: false }), "--file", file], /Option scoring is turned off/],
      [["--cluster", "lab", "--config", config, "--option-eval-config", await put("bad.json", { enabled: true, apiKey: KEY }), "--file", file], /option-eval config: do not put an API key in the file/],
      [[...base, "--file", await put("forbidden.json", { ...request, observedCollectors: [BROKER, STORAGE, ISR] })], /The options file was refused\. The option block carries "observedCollectors"/],
      [[...base, "--file", await put("readonly.json", { options: [{ label: "x", command: DENIED, readOnly: true }] })], /The options file was refused\. Option 1 carries "readOnly"/],
      [[...base, "--file", await put("text.json", "kubectl get pods")], /The options file is not JSON/],
      [[...base, "--file", path.join(dir, "absent.json")], /The options file could not be read/],
      [[...base, "--file", file, "--observed", BROKER], /options does not take --observed/],
      [[...base, "--file", file, "extra"], /options takes flags only/],
      [[...base], /--file/],
      [["--config", config, "--file", file], /--cluster/],
      [["--cluster", "nowhere", "--config", config, "--file", file], /nowhere/],
    ];
    for (const [args, pattern] of stops) {
      const stopped = await options(args.includes("--no-llm") ? args : [...args, "--no-llm"]);
      assert.equal(stopped.code, 1, `${args.join(" ")}\n${stopped.stdout}`);
      assert.equal(stopped.stdout, "");
      assert.match(stopped.stderr, pattern);
      assert.equal(stopped.stderr.includes(KEY), false);
    }
  } finally {
    await pass.close();
    await scorer.close();
  }
});
