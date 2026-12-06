import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import test from "node:test";

const read = (file) => readFile(new URL(`../${file}`, import.meta.url), "utf8");

// Every file under a directory, as paths relative to the repository root.
async function filesUnder(dir) {
  const found = [];
  for (const entry of await readdir(new URL(`../${dir}/`, import.meta.url), { withFileTypes: true })) {
    const relative = `${dir}/${entry.name}`;
    if (entry.isDirectory()) found.push(...await filesUnder(relative));
    else found.push(relative);
  }
  return found;
}

test("the CI workflow pins the ontology to a full commit SHA and its bundle digest", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  const ref = /^\s*KSRE_ONTOLOGY_REF: (\S+)\s*$/m.exec(workflow)?.[1];
  assert.match(ref ?? "", /^[0-9a-f]{40}$/, "a commit SHA, never a branch or a tag");
  assert.match(workflow, /^\s*KSRE_BUNDLE_DIGEST: sha256:[0-9a-f]{64}\s*$/m);
  assert.match(workflow, /ref: \$\{\{ env\.KSRE_ONTOLOGY_REF \}\}/);
});

test("the CI workflow runs the drift check and the mapping check, and nothing may fail quietly", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  // ksre runs from the ontology's own lock file, so its dependencies are the ones that were reviewed.
  assert.match(workflow, /uv run --project \.ontology --locked ksre drift --config drift\/drift\.config\.yaml/);
  assert.match(workflow, /uv run --project \.ontology --locked ksre validate --definitions \.ontology\/definitions --mappings drift\/mappings/);
  assert.match(workflow, /uv run --project \.ontology --locked ksre bundle --root \.ontology/);
  assert.doesNotMatch(workflow, /uvx/);
  assert.match(workflow, /node --test tests\//);
  assert.doesNotMatch(workflow, /continue-on-error/);
  assert.match(workflow, /pull_request:/);
  assert.match(workflow, /branches: \[main\]/);
  for (const line of workflow.split("\n").filter((text) => /uses: /.test(text))) {
    assert.match(line, /@[0-9a-f]{40}\b/, `an action pinned by commit SHA: ${line.trim()}`);
  }
});

test("the drift config names block as the only hard deny and redirect as the only redirect word", async () => {
  const config = await read("drift/drift.config.yaml");
  assert.match(config, /^\s*hard_deny: \[block\]\s*$/m);
  assert.match(config, /^\s*redirect_deny: \[redirect\]\s*$/m);
  assert.match(config, /^\s*redirect: deny\s*$/m);
  assert.match(config, /^\s*block: deny\s*$/m);
});

test("the mapping names the repository, the definitions version and the words the drift config relies on", async () => {
  const mapping = await read("drift/mappings/kafka-sre-harness-local.yaml");
  assert.match(mapping, /^repo: kafka-sre-harness-local$/m);
  assert.match(mapping, /^definitions: 0\.1\.0$/m);
  assert.match(mapping, /hard_deny: \[block\]/);
  assert.match(mapping, /redirect_deny: \[redirect\]/);
});

// ---- guards: the safety eval is a required gate, and nothing can switch it off quietly

// Not imported by tests/index.js today. This list is the only place a test file may be left out,
// and a file listed here must really be missing from the index.
const NOT_IMPORTED = [
  "start.test.mjs", // drives scripts/start.sh with stubs and is run by hand
];

test("tests/index.js imports the safety eval and the OpenCode boundary, and every other test file but the listed ones", async () => {
  const index = await read("tests/index.js");
  const imported = [...index.matchAll(/^import "\.\/([^"]+)";$/gm)].map((found) => found[1]);
  assert.ok(imported.includes("safety-eval.test.mjs"), "tests/index.js imports ./safety-eval.test.mjs");
  assert.ok(imported.includes("opencode-boundary.test.mjs"), "tests/index.js imports ./opencode-boundary.test.mjs");
  assert.deepEqual(NOT_IMPORTED, ["start.test.mjs"], "only start.test.mjs may be left out");
  const present = (await readdir(new URL("./", import.meta.url))).filter((name) => name.endsWith(".test.mjs"));
  const missing = present.filter((name) => !imported.includes(name) && !NOT_IMPORTED.includes(name));
  assert.deepEqual(missing, [], "a test file that tests/index.js does not import never runs in CI");
  assert.deepEqual(NOT_IMPORTED.filter((name) => imported.includes(name)), [], "an allow-list entry that is imported is stale");
  for (const name of imported) assert.ok(present.includes(name), `${name} exists`);
  assert.equal(new Set(imported).size, imported.length, "no file is imported twice");
});

// What the guard looks for, built from pieces so this file does not match its own patterns.
const MODES = ["ski" + "p", "to" + "do", "on" + "ly"].join("|");
const GUARD_PATTERNS = [
  // test.mode, it.mode, describe.mode, suite.mode, without or with a call.
  new RegExp(`\\b(?:test|it|describe|suite)\\.(?:${MODES})\\b`),
  // A call of the mode on any identifier, such as t.mode() inside a test.
  new RegExp(`\\.\\s*(?:${MODES})\\s*\\(`),
  // The key set to true anywhere in an options object.
  new RegExp(`\\b(?:${MODES})\\s*:\\s*true\\b`),
];
// A string or template value is a reason, so it counts in the options of a test call. A fixture
// elsewhere may use a key of the same name with a string value, so only a test call's options are read.
const TEST_OPTIONS = /\b(?:test|it|describe|suite)\s*\(\s*(?:"[^"\n]*"|'[^'\n]*'|`[^`]*`)\s*,\s*\{([^}]*)\}/g;
const REASON_KEY = new RegExp(`\\b(?:${MODES})\\s*:\\s*["'\`]`);

function guardHits(body) {
  const hits = GUARD_PATTERNS.filter((pattern) => pattern.test(body)).map(String);
  for (const found of body.matchAll(TEST_OPTIONS)) {
    if (REASON_KEY.test(found[1])) hits.push(`a reason in ${found[0].slice(0, 40)}`);
  }
  return hits;
}

test("no test is skipped, left as a todo, or run alone", async () => {
  const files = await filesUnder("tests");
  assert.ok(files.length > 50);
  for (const file of files) assert.deepEqual(guardHits(await read(file)), [], file);
});

test("the skip guard sees every way a test is switched off, and leaves a fixture key alone", () => {
  const [skip, todo, only] = MODES.split("|");
  for (const text of [
    `test("x", { timeout: 1, ${skip}: true }, () => {});`,
    `test("x", { ${todo}: "later" }, () => {});`,
    `it('x', { ${only}: \`yes\`, timeout: 1 }, () => {});`,
    `test("x", (t) => { t.${skip}(); });`,
    `test("x", (t) => { t.${todo}("later"); });`,
    `test.${only}("x", () => {});`,
    `const run = { ${only}: true };`,
  ]) {
    assert.notDeepEqual(guardHits(text), [], text);
  }
  for (const text of [
    `const script = { kind: "verdict", ${only}: "check_config", verdict: "repair" };`,
    `test("x", async () => { const s = { ${only}: "check_manifest" }; });`,
  ]) {
    assert.deepEqual(guardHits(text), [], text);
  }
});

test("the CI test step is exactly node --test tests/, with nothing that filters, skips or hides it", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  const lines = workflow.split("\n");
  const at = lines.findIndex((line) => /^\s*- name: Run the tests\s*$/.test(line));
  assert.ok(at >= 0, "the test step is named Run the tests");
  assert.equal(lines[at + 1], "        run: node --test tests/");
  assert.equal(lines.filter((line) => /\bnode --test\b/.test(line)).length, 1, "one place runs the tests");
  for (const forbidden of ["--test-name-pattern", "--test-skip-pattern", "--test-only", "--test-shard", "continue-on-error", "paths-ignore", "NODE_OPTIONS"]) {
    assert.equal(workflow.includes(forbidden), false, forbidden);
  }
  assert.doesNotMatch(workflow, /^\s*paths:/m, "no paths filter");
  // Only the test job's block: from its key to the next job key at the same indent.
  const start = lines.findIndex((line) => /^ {2}test:\s*$/.test(line));
  assert.ok(start >= 0, "the workflow has a test job");
  let end = lines.findIndex((line, index) => index > start && /^ {0,2}\S/.test(line));
  if (end === -1) end = lines.length;
  const job = lines.slice(start, end).join("\n");
  assert.ok(job.includes("node --test tests/"), "the test step is inside the test job");
  assert.doesNotMatch(job, /^\s*if:/m, "no job-level or step-level if in the test job");
  assert.doesNotMatch(job, /^\s*timeout-minutes:/m, "no timeout in the test job that could cut the eval short");
});

test("the ontology pin is the same commit and digest in the CI workflow and in src/ontology-pin.mjs", async () => {
  const COMMIT = "a0c74966ec2e931f410a045b2c2f9f63d95a94c8";
  const DIGEST = "sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a";
  const workflow = await read(".github/workflows/ci.yml");
  const pin = await read("src/ontology-pin.mjs");
  assert.equal(/^\s*KSRE_ONTOLOGY_REF: (\S+)\s*$/m.exec(workflow)?.[1], COMMIT);
  assert.equal(/^\s*KSRE_BUNDLE_DIGEST: (\S+)\s*$/m.exec(workflow)?.[1], DIGEST);
  assert.equal(/git_commit: "([0-9a-f]{40})"/.exec(pin)?.[1], COMMIT);
  assert.equal(/bundle_digest: "(sha256:[0-9a-f]{64})"/.exec(pin)?.[1], DIGEST);
});
