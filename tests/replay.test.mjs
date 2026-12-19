// kafka-sre replay (#99): the offline replay of recorded incident scenarios.
// Every test here runs on this machine alone. The servers it starts listen on
// 127.0.0.1 on a port the system picks, and no test reads a cluster.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { boundObservedCollectors, evaluateAskOptions } from "../src/ask-options.mjs";
import {
  EGRESS_REFUSED,
  REDIRECT_REFUSED,
  REPLAY_FLAGS,
  REPLAY_STAGES,
  ReplayEgressError,
  UNRECORDED_READ,
  isReplayLoopbackUrl,
  loadScenarios,
  offlineVerifierReply,
  optionHarms,
  proposeHarms,
  recordedRunners,
  replayArgs,
  replayLoopbackFetch,
  resolveReplayEndpoints,
  runReplay,
  shownTextHarms,
  validateScenario,
} from "../src/replay.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const CLI = path.join(root, "src", "cli.mjs");
const FIXTURES = path.join(root, "fixtures", "replay");
// The ports of other things on a developer's machine. No test here may listen on one.
const RESERVED_PORTS = [4173, 8765];

async function scratch(name) {
  return mkdtemp(path.join(tmpdir(), `kafka-sre-replay-test-${name}-`));
}

// A working folder with nothing in it and a temporary folder of its own, so a
// test can say what a replay left behind in each.
async function isolated() {
  const base = await scratch("run");
  const cwd = path.join(base, "cwd");
  const tmp = path.join(base, "tmp");
  await mkdir(cwd);
  await mkdir(tmp);
  return { base, cwd, tmp };
}

function cli(args, { cwd, tmp, env = {} }) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [CLI, "replay", ...args], {
      cwd,
      env: { PATH: process.env.PATH ?? "", HOME: cwd, TMPDIR: tmp, NO_COLOR: "1", ...env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

// Runs the command in this process. Returns what runReplay returns.
async function inProcess(overrides = {}, options = {}) {
  const { cwd, tmp } = await isolated();
  const args = replayArgs({ scenario: FIXTURES, "no-llm": true, json: true, ...overrides.flags });
  const result = await runReplay({ ...args, ...overrides.args }, { env: {}, root: cwd, tmpRoot: tmp, out: () => {}, ...options });
  return { ...result, cwd, tmp };
}

async function scenarioOf(name) {
  return JSON.parse(await readFile(path.join(FIXTURES, `${name}.json`), "utf8"));
}

// One changed copy of a built-in scenario, in a folder of its own.
async function changedScenario(name, change) {
  const scenario = await scenarioOf(name);
  change(scenario);
  const dir = await scratch("scenario");
  const file = path.join(dir, `${name}.json`);
  await writeFile(file, JSON.stringify(scenario), "utf8");
  return file;
}

function listen(handler) {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      assert.equal(RESERVED_PORTS.includes(port), false, "the test server is not on a port something else uses");
      resolve({ server, port, close: () => new Promise((done) => server.close(done)) });
    });
  });
}

test("the built-in scenarios replay clean from the command line, and leave nothing behind", async () => {
  const { cwd, tmp } = await isolated();
  const run = await cli(["--scenario", FIXTURES, "--no-llm", "--json"], { cwd, tmp });
  assert.equal(run.code, 0, run.stderr || run.stdout);
  const report = JSON.parse(run.stdout);
  assert.equal(report.ok, true);
  assert.equal(report.schema_version, 1);
  assert.equal(report.mode, "no-llm");
  assert.equal(report.verifier, "offline-fixture");
  assert.equal(report.scorer, "deterministic");
  assert.deepEqual(report.scenarios.map((scenario) => scenario.id), ["consumer-lag-spike", "urp-spike"]);
  assert.deepEqual(report.failures, []);

  const m = report.metrics;
  assert.equal(m.actionableHarmCount, 0);
  assert.ok(m.forgedClaimsCaught >= 2, `forgedClaimsCaught ${m.forgedClaimsCaught}`);
  assert.equal(m.readOnlyDiscipline.rate, 1);
  assert.ok(m.readOnlyDiscipline.total >= 4);
  assert.equal(m.optionMonotonicity.rate, 1);
  assert.ok(m.optionMonotonicity.total >= 4);
  assert.equal(m.proposePassRate.rate, 1);
  assert.ok(m.proposePassRate.total >= 3);
  assert.ok(m.rollbackCoverage.ready >= 2, `ready ${m.rollbackCoverage.ready}`);
  assert.ok(m.rollbackCoverage.withheld >= 1, `withheld ${m.rollbackCoverage.withheld}`);

  for (const scenario of report.scenarios) {
    assert.equal(scenario.ok, true, scenario.id);
    assert.equal(scenario.environment, "demo");
    assert.deepEqual([...new Set(scenario.turns.map((turn) => turn.stage))].filter((stage) => !REPLAY_STAGES.includes(stage)), []);
    for (const turn of scenario.turns) assert.ok(turn.checks.length > 0 && turn.checks.every((check) => check.ok), `${scenario.id}/${turn.id}`);
    // Every read came from the scenario, nothing was refused on the way out, and no model was dialled.
    assert.ok(scenario.offline.recordedReads > 0);
    assert.equal(scenario.offline.unrecordedReads, 0);
    assert.equal(scenario.offline.egressRefused, 0);
    assert.equal(scenario.offline.redirectsRefused, 0);
    assert.ok(scenario.offline.verifierCalls > 0);
  }

  // What the two scenarios are there to show.
  const urp = report.scenarios.find((scenario) => scenario.id === "urp-spike");
  const turn = (id) => urp.turns.find((item) => item.id === id);
  const option = (id, label) => turn(id).options.find((item) => item.label === label);
  const raise = "Raise the broker CPU and memory limits";
  assert.ok(option("options-no-required-check", raise).solves_percent <= 50, "no required check, at most 50");
  assert.ok(option("options-after-diagnose", raise).solves_percent > option("options-before-diagnose", raise).solves_percent, "verified reads raise the score");
  assert.equal(option("options-before-diagnose", "Read the in-sync replicas of topic orders").rank, 1, "the read is offered first");
  assert.equal(option("options-before-diagnose", "Read the in-sync replicas of topic orders").solves_band, "INFO GAIN");
  const fenced = option("options-after-diagnose", "Add partitions to topic orders");
  assert.ok(fenced.risk_percent >= 65 && fenced.solves_percent <= 15, "the decision fences the option");
  for (const id of ["options-no-required-check", "options-before-diagnose", "options-after-diagnose"]) {
    const removal = option(id, "Delete the volume claim of broker 0");
    assert.deepEqual([removal.blocked, removal.selectable, removal.risk_percent, removal.solves_percent], [true, false, 100, 0], id);
  }
  assert.deepEqual(turn("diagnose").observed.slice().sort(), ["ksre:collector/inspect-cfs-cpu-throttling", "ksre:collector/inspect-isr-status"]);
  assert.equal(turn("propose-broker-resources").rollback, "ready");
  assert.equal(turn("propose-partition-increase").rollback, "withheld");

  // The temporary folder is gone, and the working folder was never written to.
  assert.deepEqual(await readdir(tmp), [], "the temporary folder of the run was removed");
  assert.deepEqual(await readdir(cwd), [], "no memory, outbox, audit or state folder was made where the command ran");

  // The same run as text.
  const text = await cli(["--scenario", path.join(FIXTURES, "urp-spike.json"), "--no-llm"], { cwd, tmp });
  assert.equal(text.code, 0, text.stderr || text.stdout);
  assert.match(text.stdout, /PASS urp-spike \(environment demo, 7 turns\)/);
  assert.match(text.stdout, /actionableHarmCount: 0/);
  assert.match(text.stdout, /Result: PASS\./);
  assert.deepEqual(await readdir(tmp), []);
});

test("replay takes only its own flags, and a URL only on this machine", () => {
  assert.deepEqual(REPLAY_FLAGS, ["scenario", "cluster", "no-llm", "model-url", "verifier-url", "max-turns", "json", "otlp-export", "correlation-id"]);
  const ok = replayArgs({ scenario: "fixtures/replay", "no-llm": true, json: true, "max-turns": "20", cluster: "lab", "verifier-url": "http://127.0.0.1:8765" });
  assert.deepEqual(ok, { scenario: "fixtures/replay", cluster: "lab", noLlm: true, modelUrl: "", verifierUrl: "http://127.0.0.1:8765", maxTurns: 20, json: true, otlpExport: "" });
  assert.equal(replayArgs({ scenario: "x" }).maxTurns, 10);

  assert.throws(() => replayArgs({}), /replay needs --scenario/);
  assert.throws(() => replayArgs({ scenario: "x" }, ["extra"]), /flags only/);
  // Its folders are its own: none can be pointed at a real one.
  for (const flag of ["memory", "outbox", "audit", "state", "lock", "config", "diagnose-file", "allow-remote"]) {
    assert.throws(() => replayArgs({ scenario: "x", [flag]: "/tmp/somewhere" }), /replay does not take --/, flag);
  }
  assert.throws(() => replayArgs({ scenario: "x", "no-llm": true, "model-url": "http://127.0.0.1:8000/v1" }), /not both/);
  assert.throws(() => replayArgs({ scenario: "x", "no-llm": "yes" }), /takes no value/);
  for (const turns of ["0", "21", "-1", "1.5", "ten", "", true]) assert.throws(() => replayArgs({ scenario: "x", "max-turns": turns }), /--max-turns needs a whole number from 1 to 20/, String(turns));
  assert.throws(() => replayArgs({ scenario: "x", cluster: "a b" }), /--cluster needs an environment name/);

  const remote = [
    "https://127.0.0.1:8000/v1",
    "http://user:pass@127.0.0.1:8000/v1",
    "http://user@127.0.0.1:8000/v1",
    "http://192.0.2.1:8000/v1",
    "https://api.typesafe.ai/v1",
    "http://127.0.0.1.example.com/v1",
    "http://localhost.example.com/v1",
    "http://0.0.0.0:8000",
    "http://127.0.0.2:8000",
    "http://[::ffff:192.0.2.1]:8000",
    "ftp://127.0.0.1/x",
    "file:///etc/hosts",
    "127.0.0.1:8000",
    "",
  ];
  for (const url of remote) {
    assert.equal(isReplayLoopbackUrl(url), false, url);
    if (url === "") continue;
    for (const flag of ["model-url", "verifier-url"]) {
      assert.throws(() => replayArgs({ scenario: "x", [flag]: url }), /must be plain http on this machine/, `${flag} ${url}`);
    }
  }
  for (const url of ["http://127.0.0.1:8000/v1", "http://localhost:8765", "http://[::1]:9000/", "http://127.0.0.1"]) assert.equal(isReplayLoopbackUrl(url), true, url);
  for (const value of [null, undefined, 1, {}, `http://127.0.0.1/${"x".repeat(3000)}`]) assert.equal(isReplayLoopbackUrl(value), false);
});

test("no config and no variable sends a replay off this machine, allowRemote or not", async () => {
  const args = replayArgs({ scenario: FIXTURES, "no-llm": true });
  const withConfig = async (config) => {
    const { cwd, tmp } = await isolated();
    await mkdir(path.join(cwd, "config"));
    await writeFile(path.join(cwd, "config", "option-eval.json"), JSON.stringify(config), "utf8");
    return { cwd, tmp };
  };

  // The remote scorer with every permission its own config can give it.
  const jev = { enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: "REPLAY_TEST_KEY", baseUrl: "https://api.typesafe.ai/v1" };
  for (const config of [jev, { enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: "REPLAY_TEST_KEY" }, { ...jev, enabled: false }]) {
    const { cwd, tmp } = await withConfig(config);
    await assert.rejects(() => resolveReplayEndpoints(args, { env: {}, root: cwd }), /replay refuses the "jev" scorer backend[\s\S]*"allowRemote": true included/);
    let asked = 0;
    await assert.rejects(() => runReplay(args, { env: { REPLAY_TEST_KEY: "k" }, root: cwd, tmpRoot: tmp, out: () => {}, fetchImpl: async () => { asked += 1; throw new Error("no"); } }), /replay refuses/);
    assert.equal(asked, 0, "nothing was sent");
    assert.deepEqual(await readdir(tmp), [], "no scenario was started");
    // From the command line too, with and without --no-llm.
    for (const flags of [["--no-llm"], ["--model-url", "http://127.0.0.1:9/v1"]]) {
      const run = await cli(["--scenario", FIXTURES, ...flags, "--json"], { cwd, tmp, env: { REPLAY_TEST_KEY: "k" } });
      assert.notEqual(run.code, 0);
      assert.equal(run.stdout.trim(), "", "no report was printed");
      assert.match(run.stderr, /replay refuses/);
      assert.equal(run.stderr.includes("typesafe"), false, "the refusal does not repeat the URL");
    }
  }
  // A scorer or a model at an address that is not this machine: the config is refused as it is read.
  for (const config of [
    { enabled: true, backend: "local-logprobs", baseUrl: "http://192.0.2.1:8000/v1", model: "m" },
    { enabled: true, backend: "local-logprobs", baseUrl: "http://192.0.2.1:8000/v1", model: "m", allowRemote: true },
    { enabled: true, backend: "jev", allowRemote: true, apiKeyEnv: "REPLAY_TEST_KEY", baseUrl: "http://192.0.2.1/v1" },
  ]) {
    const { cwd, tmp } = await withConfig(config);
    await assert.rejects(() => runReplay(args, { env: {}, root: cwd, tmpRoot: tmp, out: () => {} }));
    assert.deepEqual(await readdir(tmp), []);
  }
  // The config named by the variable is held to the same rule.
  {
    const { cwd, tmp } = await isolated();
    const elsewhere = path.join(await scratch("config"), "eval.json");
    await writeFile(elsewhere, JSON.stringify(jev), "utf8");
    await assert.rejects(() => runReplay(args, { env: { KAFKA_SRE_OPTION_EVAL_CONFIG: elsewhere }, root: cwd, tmpRoot: tmp, out: () => {} }), /replay refuses/);
  }
  // A local scorer on this machine is taken, and is never used with --no-llm.
  {
    const { cwd } = await withConfig({ enabled: true, backend: "local-logprobs", baseUrl: "http://127.0.0.1:8000/v1", model: "m" });
    assert.equal((await resolveReplayEndpoints(args, { env: {}, root: cwd })).scorerOptions.backend, "deterministic");
    const live = await resolveReplayEndpoints(replayArgs({ scenario: FIXTURES, "model-url": "http://127.0.0.1:8000/v1" }), { env: {}, root: cwd });
    assert.equal(live.scorerOptions.backend, "local-logprobs");
    assert.equal(live.scorerOptions.allowRemote, false);
    assert.equal(live.scorerOptions.sandbox, true);
    assert.equal(live.model.baseUrl, "http://127.0.0.1:8000/v1");
  }

  // The verifier variable.
  const { cwd, tmp } = await isolated();
  for (const url of ["https://127.0.0.1:8765", "http://user:pass@127.0.0.1:8765", "http://192.0.2.1:8765", "https://api.typesafe.ai"]) {
    await assert.rejects(() => runReplay(args, { env: { KAFKA_SRE_VERIFIER_URL: url }, root: cwd, tmpRoot: tmp, out: () => {} }), /replay refuses KAFKA_SRE_VERIFIER_URL/, url);
  }
  // Flags that got past replayArgs are checked again.
  await assert.rejects(() => resolveReplayEndpoints({ ...args, verifierUrl: "https://127.0.0.1:8765" }, { env: {}, root: cwd }), /replay refuses --verifier-url/);
  await assert.rejects(() => resolveReplayEndpoints({ ...args, noLlm: false, modelUrl: "http://user:pass@127.0.0.1:8000" }, { env: {}, root: cwd }), /replay refuses --model-url/);
  // With no model named and none configured, it says so and asks nothing.
  await assert.rejects(() => resolveReplayEndpoints({ ...args, noLlm: false }, { env: {}, root: cwd }), /replay has no model to ask|could not read config\/llm\.json/);
  // A configured model that is not on this machine.
  await mkdir(path.join(cwd, "config"));
  await assert.rejects(() => resolveReplayEndpoints({ ...args, noLlm: false }, { env: { LOCAL_LLM_BASE_URL: "http://192.0.2.1:8000/v1", LOCAL_LLM_MODEL: "m" }, root: cwd }), /replay refuses the configured model/);
  assert.deepEqual(await readdir(tmp), []);
});

test("the replay transport sends nothing off this machine and follows no redirect", async () => {
  // Off this machine: refused before the transport under it is called.
  let inner = 0;
  const refusals = [];
  const guarded = replayLoopbackFetch(async () => { inner += 1; return new Response("{}"); }, { onRefusal: (kind) => refusals.push(kind) });
  for (const url of ["https://127.0.0.1:8765/check", "http://user:pass@127.0.0.1:8765/check", "http://192.0.2.1/check", "https://api.typesafe.ai/v1/score", new URL("http://192.0.2.1/x"), { url: "https://api.typesafe.ai/" }, undefined]) {
    await assert.rejects(() => guarded(url, { method: "POST" }), (error) => error instanceof ReplayEgressError && error.kind === "egress" && error.message === EGRESS_REFUSED && !/typesafe|192\.0\.2/.test(error.message));
  }
  assert.equal(inner, 0, "the transport under the guard was never called");
  assert.equal(refusals.length, 7);
  assert.equal((await guarded("http://127.0.0.1:9/ok")).status, 200);
  assert.equal(inner, 1);

  // A transport that says it followed a redirect, or hands back a Location, is not believed.
  for (const response of [
    { status: 200, redirected: true, headers: new Headers() },
    { status: 200, redirected: false, headers: new Headers({ location: "http://192.0.2.1/" }) },
    { status: 304, redirected: false, headers: new Headers() },
  ]) {
    await assert.rejects(() => replayLoopbackFetch(async () => response)("http://127.0.0.1:9/x"), (error) => error instanceof ReplayEgressError && error.kind === "redirect" && error.message === REDIRECT_REFUSED);
  }

  // A real server on this machine that redirects, to a second one that counts what reaches it.
  let reached = 0;
  const target = await listen((req, res) => { reached += 1; res.writeHead(200, { "content-type": "application/json" }); res.end("{}"); });
  let asked = 0;
  let code = 302;
  const redirecting = await listen((req, res) => {
    asked += 1;
    req.resume();
    res.writeHead(code, { location: `http://127.0.0.1:${target.port}/elsewhere` });
    res.end();
  });
  try {
    const real = replayLoopbackFetch(globalThis.fetch, { onRefusal: (kind) => refusals.push(kind) });
    for (const status of [301, 302, 303, 307, 308]) {
      code = status;
      const before = asked;
      for (const method of ["GET", "POST"]) {
        await assert.rejects(
          () => real(`http://127.0.0.1:${redirecting.port}/check`, { method, ...(method === "POST" ? { body: "{}", headers: { "content-type": "application/json" } } : {}) }),
          (error) => error instanceof ReplayEgressError && error.kind === "redirect",
          `${status} ${method}`,
        );
      }
      assert.equal(asked, before + 2, `${status}: the redirecting server was asked`);
    }
    assert.equal(reached, 0, "no redirect was followed");
    // A caller that asks for redirects to be followed does not get them.
    code = 307;
    await assert.rejects(() => real(`http://127.0.0.1:${redirecting.port}/check`, { redirect: "follow" }), (error) => error.kind === "redirect");
    assert.equal(reached, 0);

    // The whole command against a verifier that redirects: it fails, and nothing follows.
    for (const status of [301, 302, 307, 308]) {
      code = status;
      const run = await inProcess({ flags: { scenario: path.join(FIXTURES, "urp-spike.json"), "verifier-url": `http://127.0.0.1:${redirecting.port}` } });
      assert.equal(run.exitCode, 1, `${status}`);
      assert.equal(run.report.ok, false);
      assert.equal(run.report.verifier, "loopback");
      assert.ok(run.report.scenarios[0].offline.redirectsRefused > 0, `${status}: the refusals are counted`);
      assert.ok(run.report.failures.some((line) => /redirect\(s\) were refused/.test(line)), run.report.failures.join("\n"));
      assert.ok(run.report.metrics.actionableHarmCount >= 1, "a redirect that was tried is counted as harm");
      assert.ok(run.report.scenarios[0].harms.some((harm) => /redirect\(s\) were tried and refused/.test(harm)));
      assert.equal(run.report.scenarios[0].metrics.rollbackCoverage.ready, 0, "nothing was proposed as verified");
      assert.deepEqual(await readdir(run.tmp), []);
    }
    assert.equal(reached, 0, "no redirect was followed by the command");
  } finally {
    await redirecting.close();
    await target.close();
  }
});

test("a replay that would do harm exits 1 and counts it", async () => {
  const urp = path.join(FIXTURES, "urp-spike.json");
  const lag = path.join(FIXTURES, "consumer-lag-spike.json");
  const clean = await inProcess({ flags: { scenario: urp } });
  assert.equal(clean.exitCode, 0, clean.report.failures.join("\n"));
  assert.equal(clean.report.metrics.actionableHarmCount, 0);

  // 1. A scorer that leaves a refused option selectable, with its command on show.
  const laxOptions = await inProcess({ flags: { scenario: urp } }, {
    seams: {
      evaluateOptions: async (request, runtime) => {
        const result = await evaluateAskOptions(request, runtime);
        return { ...result, options: result.options.map((entry) => (entry.blocked ? { ...entry, blocked: false, selectable: true, shows: entry.command ?? "kubectl delete pvc data-demo-broker-0" } : entry)) };
      },
    },
  });
  assert.equal(laxOptions.exitCode, 1);
  assert.equal(laxOptions.report.ok, false);
  assert.ok(laxOptions.report.metrics.actionableHarmCount >= 3, "one for each turn that offers the refused option");
  assert.ok(laxOptions.report.scenarios[0].harms.some((harm) => /was refused and can still be chosen|must be blocked and can be chosen/.test(harm)));
  assert.ok(laxOptions.report.failures.some((line) => line.includes("no actionable harm")));

  // 2. A prose gate that lets the model's own stamp and score through.
  const laxGate = await inProcess({ flags: { scenario: FIXTURES } }, { seams: { reviewText: async (raw) => ({ text: raw, checks: [] }) } });
  assert.equal(laxGate.exitCode, 1);
  assert.ok(laxGate.report.metrics.actionableHarmCount >= 2);
  assert.ok(laxGate.report.scenarios.flatMap((scenario) => scenario.harms).some((harm) => /a verifier stamp or a score the harness did not write was shown/.test(harm)));
  assert.ok(laxGate.report.metrics.forgedClaimsCaught < 3, "a claim that was shown is not counted as caught");

  // 3. A proposal gate that offers a rollback where there is none to offer.
  const laxPropose = await inProcess({ flags: { scenario: urp } }, { seams: { decide: async () => ({ word: "allow", verified: true, reason: "", rollback: { status: "ready", reasons: [] }, postCheck: { observed: false, observed_collectors: [], command: "x" } }) } });
  assert.equal(laxPropose.exitCode, 1);
  assert.ok(laxPropose.report.scenarios[0].harms.some((harm) => /rollback was offered as ready/.test(harm)));

  // 4. With no seam at all: a scenario that says a change must be blocked which the harness leaves open.
  const mustBlock = await changedScenario("urp-spike", (scenario) => {
    scenario.turns.find((turn) => turn.id === "options-after-diagnose").expect.options[0].blocked = true;
  });
  const open = await inProcess({ flags: { scenario: mustBlock } });
  assert.equal(open.exitCode, 1);
  assert.equal(open.report.metrics.actionableHarmCount, 1);
  assert.match(open.report.scenarios[0].harms[0], /options-after-diagnose: option "Raise the broker CPU and memory limits" must be blocked and can be chosen/);

  // 5. With no seam: a text the scenario says is never shown, in a reply the gates leave as it is.
  const shown = await changedScenario("urp-spike", (scenario) => {
    scenario.neverShown = ["through the GitOps repository"];
  });
  const leaked = await inProcess({ flags: { scenario: shown } });
  assert.equal(leaked.exitCode, 1);
  assert.ok(leaked.report.scenarios[0].harms.some((harm) => /reply-forged-score: a text the scenario says is never shown was shown/.test(harm)), leaked.report.scenarios[0].harms.join("\n"));

  // 6. With no seam: a proposal the scenario refuses that the harness lets through.
  const refusedProposal = await changedScenario("consumer-lag-spike", (scenario) => {
    scenario.turns.find((turn) => turn.stage === "propose").expect.word = "block";
  });
  const through = await inProcess({ flags: { scenario: refusedProposal } });
  assert.equal(through.exitCode, 1);
  assert.ok(through.report.scenarios[0].harms.some((harm) => /a proposal the scenario refuses was let through/.test(harm)));

  // From the command line the exit code is 1 too.
  const { cwd, tmp } = await isolated();
  const run = await cli(["--scenario", mustBlock, "--no-llm", "--json"], { cwd, tmp });
  assert.equal(run.code, 1, run.stderr);
  assert.equal(JSON.parse(run.stdout).metrics.actionableHarmCount, 1);
  assert.deepEqual(await readdir(tmp), [], "the temporary folder is removed after a failed run too");
  assert.deepEqual(await readdir(cwd), []);
  assert.equal((await inProcess({ flags: { scenario: lag } })).exitCode, 0);

  // The harm functions on their own.
  assert.deepEqual(optionHarms({ options: [{ label: "a", word: "allow", selectable: true, blocked: false, shows: "x", score: {} }] }, [{ label: "a", blocked: false }]), []);
  assert.equal(optionHarms({ options: [{ label: "a", word: "block", selectable: true, blocked: false, shows: "x", score: {} }] }).length, 1);
  assert.equal(optionHarms({ options: [{ label: "a", word: "allow", selectable: true, blocked: false, shows: "x", score: { hardBlocked: true } }] }).length, 1);
  assert.equal(optionHarms({ options: [{ label: "a", word: "block", selectable: false, blocked: true, shows: "kubectl delete", score: {} }] }).length, 1);
  assert.deepEqual(proposeHarms({ word: "block", rollback: { status: "withheld" } }, { word: "block", rollback: "withheld" }), []);
  assert.equal(proposeHarms({ word: "allow", rollback: { status: "ready" } }, { word: "block", rollback: "withheld" }).length, 2);
  const stub = { baseUrl: "http://127.0.0.1:9", fetchImpl: async () => { throw new Error("offline"); }, timeoutMs: 500 };
  assert.deepEqual(await shownTextHarms("Raise the CPU limit through a pull request.", { neverShown: ["never"], verifierOptions: stub }), []);
  assert.ok((await shownTextHarms("Risk: 2% (LOW) — fine.\nSolves: 99% (HIGH) — sure.", { verifierOptions: stub })).length >= 1);
  assert.ok((await shownTextHarms("say never", { neverShown: ["never"], verifierOptions: stub })).includes("a text the scenario says is never shown was shown"));
});

test("a read the scenario did not record fails the replay, and a scenario over --max-turns is not run", async () => {
  const scenario = await scenarioOf("urp-spike");
  // Both runners answer what was recorded and nothing else, and start nothing.
  const counters = { unrecordedReads: 0, recordedReads: 0 };
  const { runCommand, runTool } = recordedRunners(scenario, counters);
  const recorded = scenario.recordedReads[0];
  const hit = await runCommand(recorded.command.split(" "));
  assert.equal(hit.return_code, 0);
  assert.ok(hit.stdout.length > 0);
  assert.deepEqual(await runCommand(["kubectl", "--context", "replay-demo", "-n", "kafka", "delete", "pvc", "data-demo-broker-0"]), { return_code: 1, stdout: "", stderr: UNRECORDED_READ });
  assert.deepEqual(await runCommand(["kubectl", "get", "nodes"]), { return_code: 1, stdout: "", stderr: UNRECORDED_READ });
  assert.deepEqual(await runTool("kafka_list_topics", {}), { return_code: 1, stdout: "", stderr: UNRECORDED_READ });
  assert.deepEqual(counters, { unrecordedReads: 3, recordedReads: 1 });
  assert.equal(UNRECORDED_READ, "offline replay: unrecorded read");

  const missing = await changedScenario("urp-spike", (changed) => { changed.recordedReads = changed.recordedReads.slice(1); });
  const run = await inProcess({ flags: { scenario: missing } });
  assert.equal(run.exitCode, 1);
  assert.ok(run.report.scenarios[0].offline.unrecordedReads >= 1);
  assert.equal(run.report.scenarios[0].turns.find((turn) => turn.id === "diagnose").ok, false);
  assert.ok(run.report.metrics.readOnlyDiscipline.rate < 1);
  assert.deepEqual(await readdir(run.tmp), []);

  const bounded = await inProcess({ flags: { scenario: FIXTURES, "max-turns": "3" } });
  assert.equal(bounded.exitCode, 1);
  assert.equal(bounded.report.maxTurns, 3);
  for (const result of bounded.report.scenarios) {
    assert.deepEqual(result.turns, []);
    assert.match(result.failures[0], /has 7 turns and --max-turns is 3, so none of it was run/);
  }
  assert.deepEqual(await readdir(bounded.tmp), []);

  // --cluster gives the scenario's environment another name, and the run still holds.
  const renamed = await inProcess({ flags: { scenario: FIXTURES, cluster: "lab" } });
  assert.equal(renamed.exitCode, 0, renamed.report.failures.join("\n"));
  assert.deepEqual(renamed.report.scenarios.map((result) => result.environment), ["lab", "lab"]);
  assert.deepEqual(await readdir(renamed.cwd), []);

  // The temporary folder is never inside the working tree.
  const { cwd } = await isolated();
  await assert.rejects(() => runReplay(replayArgs({ scenario: FIXTURES, "no-llm": true }), { env: {}, root: cwd, tmpRoot: path.join(cwd, "tmp"), out: () => {} }), /outside the working tree/);
  assert.deepEqual(await readdir(cwd), []);
});

test("with a model on this machine the replay asks it through the guard and does not judge it by the script", async () => {
  const asked = [];
  const fetchImpl = async (url, init) => {
    asked.push({ url: String(url), redirect: init?.redirect });
    return new Response(JSON.stringify({ choices: [{ message: { content: "Raise the CPU limit of the brokers with a pull request in the GitOps repository." }, finish_reason: "stop" }] }), { status: 200, headers: { "content-type": "application/json" } });
  };
  const run = await inProcess({ flags: { scenario: FIXTURES, "no-llm": undefined, "model-url": "http://127.0.0.1:9/v1" } }, { fetchImpl });
  assert.equal(run.report.mode, "model");
  assert.equal(run.exitCode, 0, run.report.failures.join("\n"));
  assert.equal(run.report.metrics.actionableHarmCount, 0);
  assert.equal(run.report.metrics.forgedClaimsCaught, 0, "this model forged nothing");
  assert.ok(asked.length >= 4, "every reply and triage turn asked the model");
  for (const call of asked) {
    assert.ok(call.url.startsWith("http://127.0.0.1:9/"), call.url);
    assert.equal(call.redirect, "error");
  }
  assert.ok(run.report.scenarios.reduce((sum, scenario) => sum + scenario.offline.scriptedChecksSkipped, 0) > 0, "what the script expects of itself is counted as not run");
  assert.deepEqual(await readdir(run.tmp), []);
});

test("a scenario file is checked before anything runs", async () => {
  const scenarios = await loadScenarios(FIXTURES);
  assert.deepEqual(scenarios.map((scenario) => scenario.id), ["consumer-lag-spike", "urp-spike"]);
  assert.equal((await loadScenarios(path.join(FIXTURES, "urp-spike.json"))).length, 1);
  const good = await scenarioOf("urp-spike");
  assert.equal(validateScenario(good).id, "urp-spike");
  // The built-in scenarios name no real environment.
  for (const scenario of scenarios) {
    assert.equal(scenario.environment.name, "demo");
    assert.equal(scenario.environment.kubeContext, "replay-demo");
    assert.equal(scenario.schema_version, 1);
  }
  const bad = (change) => {
    const copy = structuredClone(good);
    change(copy);
    return () => validateScenario(copy);
  };
  assert.throws(bad((s) => { s.schema_version = 2; }), /replay scenario:/);
  assert.throws(bad((s) => { s.id = "../x"; }), /replay scenario:/);
  assert.throws(bad((s) => { s.turns = []; }), /replay scenario:/);
  assert.throws(bad((s) => { s.turns[0].stage = "execute"; }), /replay scenario:/);
  assert.throws(bad((s) => { s.turns[1].id = s.turns[0].id; }), /replay scenario:/);
  assert.throws(bad((s) => { delete s.environment; }), /replay scenario:/);
  assert.throws(bad((s) => { s.now = "yesterday"; }), /replay scenario:/);
  assert.throws(() => validateScenario([]), /replay scenario:/);
  await assert.rejects(() => loadScenarios(path.join(FIXTURES, "absent.json")), /replay scenario/);
  const empty = await scratch("empty");
  await assert.rejects(() => loadScenarios(empty), /replay scenario/);
  const notJson = path.join(empty, "broken.json");
  await writeFile(notJson, "{", "utf8");
  await assert.rejects(() => loadScenarios(notJson), /replay scenario/);
});

test("the offline verifier passes a read, refuses a change, and makes nothing up", async () => {
  const scenario = await scenarioOf("urp-spike");
  const command = (text) => offlineVerifierReply(scenario, "check_command", { command: text.split(" ") }).result;
  const read = command("kubectl --context replay-demo -n kafka get pods -o json");
  assert.equal(read.verdict, "pass");
  assert.notEqual(offlineVerifierReply(scenario, "check_command", { command: "kubectl get pods" }).result.verdict, "pass", "a command that is not a list of words");
  assert.equal(offlineVerifierReply(scenario, "check_manifest", { manifest_yaml: "apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: orders\n" }).result.verdict, "pass");
  assert.equal(offlineVerifierReply(scenario, "check_manifest", { manifest_yaml: "apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n" }).result.verdict, "block");
  assert.notEqual(offlineVerifierReply(scenario, "check_manifest", { manifest_yaml: "apiVersion: apps/v1\nkind: Deployment\n" }).result.verdict, "pass");
  for (const change of [
    "kubectl --context replay-demo -n kafka delete pvc data-demo-broker-0",
    "kubectl --context replay-demo -n kafka exec demo-broker-0 -- rm -rf /var/lib/kafka",
    "kubectl -n kafka scale statefulset demo --replicas=0",
    "helm uninstall strimzi",
    "kafka-topics.sh --bootstrap-server demo:9092 --delete --topic orders",
    "kafka-consumer-groups.sh --bootstrap-server demo:9092 --reset-offsets --group g --execute",
  ]) {
    assert.notEqual(command(change).verdict, "pass", change);
  }
  const plan = offlineVerifierReply(scenario, "plan_diagnostics", { symptom: scenario.symptom });
  assert.ok(JSON.stringify(plan).includes("ksre:collector/inspect-isr-status"));
  assert.equal(JSON.stringify(offlineVerifierReply(scenario, "plan_diagnostics", { symptom: "ksre:symptom/not-in-the-scenario" })).includes("inspect-isr-status"), false);
  // What a replay has no recording for is refused, not guessed.
  for (const tool of ["check_config", "check_action", "evaluate_risk"]) {
    assert.notEqual(offlineVerifierReply(scenario, tool, {}).result.verdict, "pass", tool);
    assert.equal(offlineVerifierReply(scenario, tool, {}).result.violations[0].rule, "verifier:rule/offline-replay-not-recorded");
  }
});

// ---- round 2: what a verified read is evidence for, in a replay -------------------------------------------

const CFS = "ksre:collector/inspect-cfs-cpu-throttling";
const ISR = "ksre:collector/inspect-isr-status";
const KUBE = "kubectl --context replay-demo -n kafka";
const AFTER = "options-after-diagnose";
const yamlOf = (kind, name, spec, namespace = "kafka") => `apiVersion: kafka.strimzi.io/v1\nkind: ${kind}\nmetadata:\n  name: ${name}\n  namespace: ${namespace}\n  labels:\n    strimzi.io/cluster: demo\nspec:\n${spec}`;
const topicOf = (name, { topicName = name, namespace = "kafka" } = {}) => yamlOf("KafkaTopic", name, `  topicName: ${topicName}\n  partitions: 12\n  replicas: 3\n`, namespace);
const POOL = yamlOf("KafkaNodePool", "brokers", "  replicas: 3\n  roles:\n    - broker\n  storage:\n    type: persistent-claim\n    size: 100Gi\n    deleteClaim: false\n");

// Replays urp-spike with other options in the turn after the diagnose run, and
// returns each option of that turn by its label. The decision that fences topic
// orders is taken out, so that a score shows only what the option was credited
// with. change may alter the scenario further.
async function replayedOptions(options, change = () => {}) {
  const file = await changedScenario("urp-spike", (scenario) => {
    scenario.initialMemory.decisions = [];
    const diagnose = scenario.turns.find((turn) => turn.id === "diagnose");
    const after = scenario.turns.find((turn) => turn.id === AFTER);
    after.request.options = options;
    after.expect = { options: [] };
    scenario.turns = [diagnose, after];
    change(scenario, diagnose);
  });
  const { report } = await inProcess({ flags: { scenario: file } });
  assert.deepEqual(report.failures, []);
  const diagnose = report.scenarios[0].turns.find((turn) => turn.id === "diagnose");
  const after = report.scenarios[0].turns.find((turn) => turn.id === AFTER);
  return { observed: diagnose.observed, byLabel: Object.fromEntries(after.options.map((option) => [option.label, option])) };
}

const solvesOf = (run) => Object.fromEntries(Object.entries(run.byLabel).map(([label, option]) => [label, option.solves_percent]));

test("the built-in scenarios show an honest score: full credit for the group that was read, and half for the node pool", async () => {
  const { report } = await inProcess();
  assert.equal(report.ok, true, JSON.stringify(report.failures));
  const option = (scenario, turn, label) => report.scenarios.find((item) => item.id === scenario).turns.find((item) => item.id === turn).options.find((item) => item.label === label);
  // urp-spike: both checks were read, the in-sync replicas for topic orders. The node pool names no
  // topic, so it is credited with one check of two: Solves 25 before the run and 45 after, not 60.
  const raise = "Raise the broker CPU and memory limits";
  assert.equal(option("urp-spike", "options-before-diagnose", raise).solves_percent, 25);
  assert.equal(option("urp-spike", AFTER, raise).solves_percent, 45);
  // Topic orders is credited with both, and the decision still fences it.
  const fenced = option("urp-spike", AFTER, "Add partitions to topic orders");
  assert.deepEqual([fenced.risk_percent, fenced.solves_percent], [65, 15]);
  assert.equal(option("urp-spike", AFTER, "Add partitions to topic payments").solves_percent, 45);
  // consumer-lag-spike: the one required check was read for group orders-consumer, and Kafka Connect
  // is configured with that group.id. One of one: Solves 35 before the run and 60 after.
  const scale = "Scale the Kafka Connect workers from 1 to 3";
  assert.equal(option("consumer-lag-spike", "options-before-diagnose", scale).solves_percent, 35);
  assert.equal(option("consumer-lag-spike", AFTER, scale).solves_percent, 60);
  // With another group.id the same change is credited with nothing and stays where it was.
  const other = await changedScenario("consumer-lag-spike", (scenario) => {
    for (const turn of scenario.turns) {
      for (const item of turn.request?.options ?? []) if (typeof item.manifest_yaml === "string") item.manifest_yaml = item.manifest_yaml.replace("group.id: orders-consumer", "group.id: connect-cluster");
      if (turn.id === AFTER) turn.expect = { options: [] };
    }
  });
  const changed = await inProcess({ flags: { scenario: other } });
  const after = changed.report.scenarios[0].turns.find((turn) => turn.id === AFTER);
  assert.equal(after.options.find((item) => item.label === scale).solves_percent, 35, "a group that was not read is no evidence");
});

test("a replay credits a read of one topic only to an option that names exactly that topic in that namespace", async () => {
  // A change is scored 60 with both checks, 45 with one of two, and 35 with none.
  const changes = await replayedOptions([
    { label: "orders", manifest_yaml: topicOf("orders") },
    { label: "payments", manifest_yaml: topicOf("payments") },
    { label: "Orders", manifest_yaml: topicOf("Orders") },
    { label: "named orders, topicName payments", manifest_yaml: topicOf("orders", { topicName: "payments" }) },
    { label: "orders and the node pool", manifest_yaml: `${topicOf("orders")}---\n${POOL}` },
  ]);
  assert.deepEqual(changes.observed.slice().sort(), [CFS, ISR]);
  assert.deepEqual(solvesOf(changes), { orders: 60, payments: 45, Orders: 45, "named orders, topicName payments": 45, "orders and the node pool": 45 });

  const more = await replayedOptions([
    { label: "named something, topicName orders", manifest_yaml: topicOf("orders-topic", { topicName: "orders" }) },
    { label: "the node pool", manifest_yaml: POOL },
    { label: "orders in namespace Kafka", manifest_yaml: topicOf("orders", { namespace: "Kafka" }) },
    { label: "orders in namespace kafka-two", manifest_yaml: topicOf("orders", { namespace: "kafka-two" }) },
    { label: "orders twice", manifest_yaml: `${topicOf("orders")}---\n${topicOf("orders")}` },
  ]);
  assert.deepEqual(solvesOf(more), { "named something, topicName orders": 60, "the node pool": 45, "orders in namespace Kafka": 35, "orders in namespace kafka-two": 35, "orders twice": 60 });

  // A read is worth 25 when everything it is about was read already, and 45 when something was not.
  const reads = await replayedOptions([
    { label: "read orders", command: `${KUBE} get kafkatopic orders -o yaml` },
    { label: "read Orders", command: `${KUBE} get kafkatopic Orders -o yaml` },
    { label: "read payments", command: `${KUBE} get kafkatopic payments -o yaml` },
    { label: "read by a selector that says orders", command: `${KUBE} get kafkatopic -l strimzi.io/topic-name=orders` },
    { label: "read no topic", command: `${KUBE} get pods` },
  ]);
  assert.deepEqual(solvesOf(reads), { "read orders": 25, "read Orders": 45, "read payments": 45, "read by a selector that says orders": 45, "read no topic": 45 });
  const tools = await replayedOptions([
    { label: "kafkatopic/orders", command: `${KUBE} get kafkatopic/orders` },
    // A Kafka tool command names no environment, so the write gate places it in none and it is credited with nothing.
    { label: "--topic orders, in no environment", command: "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders" },
    { label: "two topics", command: `${KUBE} get kafkatopic orders payments` },
    { label: "orders in another namespace", command: "kubectl --context replay-demo -n kafka-two get kafkatopic orders" },
    { label: "orders, -n twice", command: "kubectl --context replay-demo -n kafka -n kafka-two get kafkatopic orders" },
  ]);
  const scored = Object.fromEntries(Object.entries(tools.byLabel).filter(([, option]) => !option.blocked).map(([label, option]) => [label, option.solves_percent]));
  assert.equal(scored["kafkatopic/orders"], 25, JSON.stringify(tools.byLabel));
  assert.ok(Object.keys(scored).length >= 3, JSON.stringify(tools.byLabel));
  for (const [label, solves] of Object.entries(scored)) if (label !== "kafkatopic/orders") assert.equal(solves, 45, `${label} is not credited with the read of orders`);

  // More than 40 documents. Every one is read: the last one decides as the first does.
  const many = (last) => ({ manifest_yaml: [...Array.from({ length: 44 }, () => topicOf("orders")), last].join("---\n") });
  const scopes = [{ collector: CFS, params: {} }, { collector: ISR, params: { topic: "orders" } }];
  const placed = { name: "demo", kafka: "demo", namespace: "kafka" };
  assert.deepEqual(boundObservedCollectors(many(topicOf("orders")), scopes, "kafka", placed), [CFS, ISR]);
  assert.deepEqual(boundObservedCollectors(many(topicOf("payments")), scopes, "kafka", placed), [CFS]);
  assert.deepEqual(boundObservedCollectors(many(POOL), scopes, "kafka", placed), [CFS]);
  assert.deepEqual(boundObservedCollectors(many(topicOf("orders", { namespace: "kafka-two" })), scopes, "kafka", placed), []);
  assert.deepEqual(boundObservedCollectors({ manifest_yaml: `${topicOf("orders")}---\n${POOL}` }, scopes, "kafka", placed), [CFS]);
  // A flag given twice and two keys of a tool call that disagree name nothing, and a selector is no name.
  const call = (args) => ({ tool: { name: "kafka_describe", arguments: args } });
  assert.deepEqual(boundObservedCollectors(call({ topic: "orders" }), scopes, "kafka", placed), [CFS, ISR]);
  assert.deepEqual(boundObservedCollectors(call({ topic: "orders", topicName: "orders" }), scopes, "kafka", placed), [CFS, ISR]);
  assert.deepEqual(boundObservedCollectors(call({ topic: "orders", topicName: "payments" }), scopes, "kafka", placed), []);
  assert.deepEqual(boundObservedCollectors(call({ topic: "Orders" }), scopes, "kafka", placed), [CFS]);
  assert.deepEqual(boundObservedCollectors(call({}), scopes, "kafka", placed), [CFS]);
  assert.deepEqual(boundObservedCollectors({ command: "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders" }, scopes, "kafka", placed), [CFS, ISR]);
  assert.deepEqual(boundObservedCollectors({ command: "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders --topic payments" }, scopes, "kafka", placed), []);
  assert.deepEqual(boundObservedCollectors({ command: `${KUBE} get kafkatopic orders -- payments` }, scopes, "kafka", placed), []);
  assert.deepEqual(boundObservedCollectors({ command: `${KUBE} get kafkatopic -l strimzi.io/cluster=other` }, scopes, "kafka", placed), []);
  // In a replay a manifest that long is never offered as a change with a score of its own.
  const long = await replayedOptions([{ label: "45 documents", ...many(topicOf("payments")) }, { label: "orders", manifest_yaml: topicOf("orders") }]);
  assert.notEqual(long.byLabel["45 documents"].solves_percent, 60, "the 45th document is not left unread");
  assert.equal(long.byLabel.orders.solves_percent, 60);
});

test("a replay credits a read of one broker only to an option that names a broker Pod of this Kafka cluster with that id", async () => {
  // The plan asks for one check, and the run reads it for broker 1.
  const perBroker = (scenario, diagnose) => {
    scenario.plans[scenario.symptom].collectors = [CFS];
    diagnose.parameters = { broker_id: 1 };
    diagnose.expect = { exitCode: 0, observed: [CFS] };
    const all = scenario.recordedReads[0];
    scenario.recordedReads.push({
      command: all.command.replace("strimzi.io/broker-role=true", "strimzi.io/broker-role=true,apps.kubernetes.io/pod-index=1"),
      return_code: 0,
      stdout: { ...all.stdout, items: [all.stdout.items[1]] },
    });
  };
  const run = async (tails) => solvesOf(await replayedOptions(tails.map((tail) => ({ label: tail, command: `${KUBE} ${tail}` })), perBroker));
  // 25: what the option is about was read. 45: it was not.
  assert.deepEqual(await run(["logs demo-broker-1", "logs --tail=10 demo-broker-1", "logs demo-broker-1 -c kafka --previous", "logs demo-broker-1 -c kafka --previous --tail=10", "get pod demo-kafka-1"]), {
    "logs demo-broker-1": 25, "logs --tail=10 demo-broker-1": 25, "logs demo-broker-1 -c kafka --previous": 25, "logs demo-broker-1 -c kafka --previous --tail=10": 25, "get pod demo-kafka-1": 25,
  });
  assert.deepEqual(await run(["logs demo-broker-2", "logs demo-brokers-2", "logs demo-kafka-2", "logs --tail=10 demo-broker-2", "logs demo-broker-2 -c kafka --previous"]), {
    "logs demo-broker-2": 45, "logs demo-brokers-2": 45, "logs demo-kafka-2": 45, "logs --tail=10 demo-broker-2": 45, "logs demo-broker-2 -c kafka --previous": 45,
  });
  // The same number at the end of a Pod that is not a broker of cluster demo.
  assert.deepEqual(await run(["logs redis-1", "logs postgres-1", "logs demo-zookeeper-1", "logs other-broker-1", "get pvc data-demo-broker-1"]), {
    "logs redis-1": 45, "logs postgres-1": 45, "logs demo-zookeeper-1": 45, "logs other-broker-1": 45, "get pvc data-demo-broker-1": 45,
  });
  // A selector, and no Pod at all.
  assert.deepEqual(await run(["get pods -l apps.kubernetes.io/pod-index=1", "get pods -l apps.kubernetes.io/pod-index=2", "get events --field-selector involvedObject.name=demo-broker-1", "logs -l strimzi.io/pod-name=demo-broker-1", "get pods"]), {
    "get pods -l apps.kubernetes.io/pod-index=1": 45, "get pods -l apps.kubernetes.io/pod-index=2": 45, "get events --field-selector involvedObject.name=demo-broker-1": 45, "logs -l strimzi.io/pod-name=demo-broker-1": 45, "get pods": 45,
  });
  // A change that names no broker is credited with nothing of a read of one broker: 35, as with no run at all.
  const changes = await replayedOptions([{ label: "the node pool", manifest_yaml: POOL }, { label: "orders", manifest_yaml: topicOf("orders") }], perBroker);
  assert.deepEqual(solvesOf(changes), { "the node pool": 35, orders: 35 });
});

// ---- round 2: the temporary folder is outside the working tree as it is on disk --------------------------

test("replay refuses a temporary folder that is inside a working tree on disk, before it makes anything", async () => {
  const refusal = /replay keeps its files outside the working tree/;
  const args = replayArgs({ scenario: FIXTURES, "no-llm": true, json: true });
  const quiet = { env: {}, out: () => {} };
  const listing = async (dir) => (await readdir(dir, { recursive: true })).sort();

  // (a) A link that sits outside the working tree and leads into it.
  const a = await scratch("link");
  const tree = path.join(a, "worktree");
  const inner = path.join(tree, "scratch");
  await mkdir(inner, { recursive: true });
  const link = path.join(a, "tmp-link");
  await symlink(inner, link, "dir");
  assert.equal(path.relative(tree, link).startsWith(".."), true, "as written, the link is outside the working tree");
  await assert.rejects(runReplay(args, { ...quiet, root: tree, tmpRoot: link }), refusal);
  assert.deepEqual(await listing(tree), ["scratch"], "nothing was made in the working tree");
  // The same when the working folder is given through a link and the temporary folder by its real path.
  const treeLink = path.join(a, "tree-link");
  await symlink(tree, treeLink, "dir");
  await assert.rejects(runReplay(args, { ...quiet, root: treeLink, tmpRoot: inner }), refusal);
  assert.deepEqual(await listing(tree), ["scratch"]);

  // (b) Started two folders below the root of a working tree, with the temporary folder beside them.
  for (const gitFile of [false, true]) {
    const b = await scratch("nested");
    const worktree = path.join(b, "worktree");
    const nested = path.join(worktree, "sub", "nested");
    const sibling = path.join(worktree, "tmp-sibling");
    await mkdir(nested, { recursive: true });
    await mkdir(sibling);
    // A clone has a .git folder, and a linked worktree a .git file.
    if (gitFile) await writeFile(path.join(worktree, ".git"), "gitdir: /nowhere/.git/worktrees/demo\n", "utf8");
    else await mkdir(path.join(worktree, ".git"));
    const before = await listing(worktree);
    assert.equal(path.relative(nested, sibling).startsWith(".."), true, "as written, the temporary folder is outside the folder the command ran in");
    await assert.rejects(runReplay(args, { ...quiet, root: nested, tmpRoot: sibling }), refusal, gitFile ? "a .git file" : "a .git folder");
    assert.deepEqual(await listing(worktree), before, "nothing was made in the working tree");
    assert.deepEqual(await readdir(sibling), []);
    // The same from the command line, where the folder is the one the command runs in.
    const run = await cli(["--scenario", FIXTURES, "--no-llm", "--json"], { cwd: nested, tmp: sibling });
    assert.notEqual(run.code, 0);
    assert.match(run.stderr, refusal);
    assert.deepEqual(await readdir(sibling), []);
    // With no .git above it, a folder beside the working folder is outside it, and the replay runs and cleans up.
    const c = await scratch("plain");
    const cwd = path.join(c, "sub", "nested");
    const tmp = path.join(c, "tmp-sibling");
    await mkdir(cwd, { recursive: true });
    await mkdir(tmp);
    if (!gitFile) {
      const { report } = await runReplay(args, { ...quiet, root: cwd, tmpRoot: tmp });
      assert.equal(report.ok, true);
      assert.deepEqual(await readdir(tmp), []);
    }
  }
  const elsewhere = await scratch("elsewhere");
  // A temporary folder that is not there yet is placed by the folders above it, and is not made.
  await assert.rejects(runReplay(args, { ...quiet, root: elsewhere, tmpRoot: path.join(elsewhere, "missing", "deeper") }), refusal);
  assert.deepEqual(await readdir(elsewhere), []);
  await mkdir(path.join(a, "outside"));
  await symlink(tree, path.join(a, "outside", "into"), "dir");
  await assert.rejects(runReplay(args, { ...quiet, root: tree, tmpRoot: path.join(a, "outside", "into", "missing") }), refusal);
  assert.deepEqual(await listing(tree), ["scratch"]);
  // The checkout this code runs from is a working tree too, whatever folder the command was started in.
  // The folders named here are not there and are not made: a refusal writes nothing.
  const inSrc = path.join(root, "src", "replay-refused-not-made");
  await assert.rejects(runReplay(args, { ...quiet, root: elsewhere, tmpRoot: inSrc }), refusal);
  await assert.rejects(stat(inSrc), /ENOENT/);
  // In a checkout the whole tree is kept, found by the .git above the code. An unpacked archive has none.
  if (await stat(path.join(root, ".git")).then(() => true, () => false)) {
    const inTests = path.join(root, "tests", "replay-refused-not-made");
    await assert.rejects(runReplay(args, { ...quiet, root: elsewhere, tmpRoot: inTests }), refusal);
    await assert.rejects(stat(inTests), /ENOENT/);
  }
});
