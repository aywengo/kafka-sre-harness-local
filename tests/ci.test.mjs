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
];
// An optionally quoted key at the start of a line or after a brace or a comma, then a colon and
// any value but the literal false. Prose such as "read-only: x" has no key position, so it is not read.
const KEY_LINE = new RegExp(`(?:^|[{,])\\s*["']?(?:${MODES})["']?\\s*:\\s*(?!false\\b)\\S`);
// The lines that are let through, by file and exact text. An entry that no longer exists fails.
// Those of verifier.test.mjs use such a key as data. The one of chat-intake.test.mjs is the one
// real skip: it applies only where the runtime has no built-in WebSocket, as on Node 20, and never
// in CI, which runs Node 22. "the one real skip stays guarded" below keeps what protects it.
const [SKIP_KEY, , ONLY_KEY] = MODES.split("|");
const KEY_ALLOW = [
  ["chat-intake.test.mjs", `const CONNECTS = { ${SKIP_KEY}: NO_WEBSOCKET };`],
  ["verifier.test.mjs", `${ONLY_KEY}: "check_manifest",`],
  ["verifier.test.mjs", `${ONLY_KEY}: "check_config",`],
  ["verifier.test.mjs", `const script = { kind: "verdict", ${ONLY_KEY}: "check_config", verdict: "repair", violations: EXCEEDS.violations };`],
];

function guardHits(body, file = "", allowed = []) {
  const hits = GUARD_PATTERNS.filter((pattern) => pattern.test(body)).map(String);
  for (const line of body.split("\n")) {
    const trimmed = line.trim();
    if (KEY_LINE.test(line) && !allowed.some(([name, text]) => name === file && text === trimmed)) hits.push(`a key in ${trimmed.slice(0, 60)}`);
  }
  return hits;
}

test("no test is skipped, left as a todo, or run alone", async () => {
  const files = await filesUnder("tests");
  assert.ok(files.length > 50);
  const used = new Set();
  for (const file of files) {
    const body = await read(file);
    const name = file.replace(/^tests\//, "");
    assert.deepEqual(guardHits(body, name, KEY_ALLOW), [], file);
    for (const entry of KEY_ALLOW) if (entry[0] === name && body.split("\n").some((line) => line.trim() === entry[1])) used.add(entry);
  }
  assert.deepEqual(KEY_ALLOW.filter((entry) => !used.has(entry)), [], "an allow-list line no longer exists");
});

test("the skip guard sees every way a test is switched off, and leaves a fixture key alone", () => {
  const [skip, todo, only] = MODES.split("|");
  for (const text of [
    `test("x", { timeout: 1, ${skip}: true }, () => {});`,
    `test("x", { ${todo}: "later" }, () => {});`,
    `it('x', { ${only}: \`yes\`, timeout: 1 }, () => {});`,
    `test("x", { ${skip}: 1 }, () => {});`,
    `test("x", { ${skip}: process.env.CI }, () => {});`,
    `test("x", { ${skip}: !0 }, () => {});`,
    `test("x", { "${skip}": true }, () => {});`,
    `test(name, { ${skip}: "r" }, () => {});`,
    `test({ ${skip}: "r" }, () => {});`,
    `test("x", {\n  ${todo}: true,\n}, () => {});`,
    `test("x", (t) => { t.${skip}(); });`,
    `test("x", (t) => { t.${todo}("later"); });`,
    `test.${only}("x", () => {});`,
    `const run = { ${only}: true };`,
  ]) {
    assert.notDeepEqual(guardHits(text), [], text);
  }
  for (const text of [
    `test("x", { ${skip}: false }, () => {});`,
    "it is read-only: no change",
    `{ "read-${only}": "deny" }`,
    `assert.match(text, /status ${only}: the spec/);`,
  ]) {
    assert.deepEqual(guardHits(text), [], text);
  }
  // A fixture line is let through only when it is listed by file and exact text.
  const fixture = `const script = { kind: "verdict", ${only}: "check_config" };`;
  assert.notDeepEqual(guardHits(fixture, "a.test.mjs", []), []);
  assert.deepEqual(guardHits(fixture, "a.test.mjs", [["a.test.mjs", fixture]]), []);
  assert.notDeepEqual(guardHits(fixture, "b.test.mjs", [["a.test.mjs", fixture]]), []);
});

test("the one real skip stays guarded by a test that always runs, and lets no other skip through", async () => {
  const body = await read("tests/chat-intake.test.mjs");
  // Without the option, and with the comparison that fails where a WebSocket is there.
  const guard = [
    'test("no test is skipped where the runtime has a WebSocket", () => {',
    `  assert.equal(CONNECTS.${SKIP_KEY} !== false, !("WebSocket" in globalThis));`,
    "});",
  ].join("\n");
  assert.equal(body.split(`\n${guard}\n`).length, 2, "the test in tests/chat-intake.test.mjs that fails when a runtime with a WebSocket would skip");
  const [name, line] = KEY_ALLOW[0];
  assert.deepEqual(guardHits(line, name, KEY_ALLOW), []);
  assert.notDeepEqual(guardHits(line, "chat-exit.test.mjs", KEY_ALLOW), []);
  assert.notDeepEqual(guardHits(`${line}\nconst OTHER = { ${SKIP_KEY}: NO_WEBSOCKET };`, name, KEY_ALLOW), []);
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
  // The whole file, so an if on another job cannot skip a job the tests wait for. A future job
  // that needs an if has to change this guard on purpose.
  assert.doesNotMatch(workflow, /^\s*if:/m, "no job-level or step-level if");
  assert.doesNotMatch(workflow, /^\s*timeout-minutes:/m, "no timeout that could cut the eval short");
  // The test job's block runs on its own: from its key to the next job key at the same indent.
  const start = lines.findIndex((line) => /^ {2}test:\s*$/.test(line));
  assert.ok(start >= 0, "the workflow has a test job");
  let end = lines.findIndex((line, index) => index > start && /^ {0,2}\S/.test(line));
  if (end === -1) end = lines.length;
  const job = lines.slice(start, end).join("\n");
  assert.ok(job.includes("node --test tests/"), "the test step is inside the test job");
  assert.doesNotMatch(job, /^\s*needs:/m, "the test job waits for no other job");
});

test("the ontology pin is the same commit and digest in the CI workflow and in src/ontology-pin.mjs", async () => {
  const COMMIT = "97b7c5fec8ea7598efd30608c633089a6e914057";
  const DIGEST = "sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232";
  const workflow = await read(".github/workflows/ci.yml");
  const pin = await read("src/ontology-pin.mjs");
  assert.equal(/^\s*KSRE_ONTOLOGY_REF: (\S+)\s*$/m.exec(workflow)?.[1], COMMIT);
  assert.equal(/^\s*KSRE_BUNDLE_DIGEST: (\S+)\s*$/m.exec(workflow)?.[1], DIGEST);
  assert.equal(/git_commit: "([0-9a-f]{40})"/.exec(pin)?.[1], COMMIT);
  assert.equal(/bundle_digest: "(sha256:[0-9a-f]{64})"/.exec(pin)?.[1], DIGEST);
  // 0.4.0 is pinned at an unreleased commit: the tag is null, and no quoted tag is written.
  assert.match(pin, /^\s*release_tag: null,$/m);
  assert.doesNotMatch(pin, /release_tag: "/);
  assert.equal(/pin_status: "([^"]+)"/.exec(pin)?.[1], "unreleased-commit");
  assert.equal(/\bversion: "([^"]+)"/.exec(pin)?.[1], "0.4.0");
});
