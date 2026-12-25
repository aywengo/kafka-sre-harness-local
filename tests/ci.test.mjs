import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { readdir, readFile } from "node:fs/promises";
import test from "node:test";
import { fileURLToPath } from "node:url";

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
  assert.match(workflow, /node --test --test-reporter=spec --test-reporter-destination=stdout --test-reporter=\.\/scripts\/fail-on-skip\.mjs --test-reporter-destination=stderr tests\//);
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
// in CI, which runs Node 22. This list does not say how often or where a line stands: for the real
// skip, realSkipProblems below does.
const [SKIP_KEY, , ONLY_KEY] = MODES.split("|");
const KEY_ALLOW = [
  ["chat-intake.test.mjs", `const CONNECTS = Object.freeze({ ${SKIP_KEY}: NO_WEBSOCKET });`],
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

// The test of tests/chat-intake.test.mjs that always runs: it has no option, and its comparison
// fails where a runtime with a WebSocket would skip.
const NEVER_SKIPPED = [
  'test("no test is skipped where the runtime has a WebSocket", () => {',
  `  assert.equal(CONNECTS.${SKIP_KEY} !== false, !("WebSocket" in globalThis));`,
  "});",
  "",
].join("\n");
// One import statement with names, from Node or from a file of this repository. No quote, comment
// or semicolon fits into the names, so nothing but the import can be in the match.
const IMPORT = /^import ([\w$*{},\s]+?) from "((?:node:|\.\.?\/)[\w./-]+)";\n/;
// A blank line or a whole-line comment. The dot stops at every line end that JavaScript knows.
const NOTHING = /^(?:\/\/.*)?\n/;

// What is wrong with the one real skip in this text of tests/chat-intake.test.mjs. The line that is
// let through may stand there once, as the first statement after the imports, with the imported
// NO_WEBSOCKET, and the test that always runs is the next statement. Anything else that comes
// before one of the two is refused, so neither can be in a block, a comment or a string.
function realSkipProblems(body) {
  const line = KEY_ALLOW[0][1];
  const problems = [];
  const count = body.split("\n").filter((text) => text.trim() === line).length;
  if (count !== 1) problems.push(`the line stands there ${count} times`);

  let rest = body;
  const imports = [];
  const pass = (pattern) => {
    const found = pattern.exec(rest);
    if (found) rest = rest.slice(found[0].length);
    return found;
  };
  for (let found = true; found;) {
    found = pass(IMPORT);
    if (found) imports.push({ names: found[1], from: found[2] });
    else found = pass(NOTHING);
  }
  const has = (name, from) => imports.some((entry) => entry.from === from && entry.names === name);
  const named = imports.filter(({ from }) => from === "./fake-chat.mjs")
    .flatMap(({ names }) => (/^\{([^{}]*)\}$/.exec(names)?.[1] ?? "").split(",").map((name) => name.trim()));
  const all = imports.map(({ names }) => names).join(",");
  if (!named.includes("NO_WEBSOCKET") || all.match(/\bNO_WEBSOCKET\b/g).length !== 1) problems.push("NO_WEBSOCKET is not the one of fake-chat.mjs");
  if (/\bObject\b/.test(all)) problems.push("Object is imported");
  if (!has("test", "node:test") || !has("assert", "node:assert/strict")) problems.push("test or assert is not the one of Node");

  if (!rest.startsWith(`${line}\n`)) return [...problems, "the line is not the first statement after the imports"];
  rest = rest.slice(line.length + 1);
  while (pass(NOTHING));
  if (!rest.startsWith(NEVER_SKIPPED)) problems.push("the test that always runs is not the next statement");
  return problems;
}

test("the one real skip stands once, first after the imports, with the test that always runs behind it", async () => {
  const body = await read("tests/chat-intake.test.mjs");
  assert.deepEqual(realSkipProblems(body), []);
  const [name, line] = KEY_ALLOW[0];
  assert.deepEqual(guardHits(line, name, KEY_ALLOW), []);
  assert.notDeepEqual(guardHits(line, "chat-exit.test.mjs", KEY_ALLOW), []);
  assert.notDeepEqual(guardHits(`${line}\nconst OTHER = { ${SKIP_KEY}: NO_WEBSOCKET };`, name, KEY_ALLOW), []);
});

test("a second skip in tests/chat-intake.test.mjs, or one that is not the real one, is refused", async () => {
  const body = await read("tests/chat-intake.test.mjs");
  const [name, line] = KEY_ALLOW[0];
  const twice = "the line stands there 2 times";
  const gone = "the line stands there 0 times";
  const place = "the line is not the first statement after the imports";
  const binding = "NO_WEBSOCKET is not the one of fake-chat.mjs";
  const always = "the test that always runs is not the next statement";
  const change = (from, to) => {
    assert.equal(body.split(from).length, 2, `once in the file: ${from}`);
    return body.replace(from, () => to);
  };
  const block = `{\n  const NO_WEBSOCKET = true;\n  ${line}\n  test("x", CONNECTS, () => {});\n}\n`;
  const never = `const CONNECTS = Object.freeze({ ${SKIP_KEY}: false });`;
  const loose = `const CONNECTS = { ${SKIP_KEY}: NO_WEBSOCKET };`;
  const first = "import assert from";
  for (const [what, text, problems] of [
    ["a second time, in a block with its own NO_WEBSOCKET", `${body}${block}`, [twice]],
    ["once, in a block, with an object that skips nothing at the top", `${change(line, never)}${block}`, [place]],
    ["without Object.freeze", change(line, loose), [gone, place]],
    ["in a comment", change(line, `/*\n${line}\n*/\n${never}`), [place]],
    ["in a string", change(line, `const TEXT = \`\n${line}\n\`;\n${never}`), [place]],
    ["after another statement", change(line, `delete globalThis.WebSocket;\n${line}`), [place]],
    ["after a statement that a comment hides behind another line end", change(line, `// x\u2028delete globalThis.WebSocket;\n${line}`), [place]],
    ["after a module that is written in its address", change(first, `import x from "data:text/javascript,delete globalThis.WebSocket";\n${first}`), [binding, "test or assert is not the one of Node", place]],
    ["with another export as NO_WEBSOCKET", change(" NO_WEBSOCKET,", " ENV as NO_WEBSOCKET,"), [binding]],
    ["with NO_WEBSOCKET of another file", change(" NO_WEBSOCKET,", "").replace(first, () => `import { NO_WEBSOCKET } from "./other.mjs";\n${first}`), [binding]],
    ["with another Object", change(first, `import Object from "./other.mjs";\n${first}`), ["Object is imported"]],
    ["with another test", change('import test from "node:test";', 'import test from "./other.mjs";'), ["test or assert is not the one of Node"]],
    ["the test that always runs is missing", change(NEVER_SKIPPED, ""), [always]],
    ["the test that always runs has the option", change(NEVER_SKIPPED, NEVER_SKIPPED.replace(", () =>", ", CONNECTS, () =>")), [always]],
    ["the test that always runs has lost its comparison", change(NEVER_SKIPPED, NEVER_SKIPPED.replace(/  assert.*\n/, "")), [always]],
    ["the test that always runs is in a comment", change(NEVER_SKIPPED, `/*\n${NEVER_SKIPPED}*/\n`), [always]],
    ["the test that always runs is in a function that is not called", change(NEVER_SKIPPED, `function never() {\n${NEVER_SKIPPED}}\n`), [always]],
  ]) {
    assert.notEqual(text, body, what);
    assert.deepEqual(realSkipProblems(text), problems, what);
  }
  // The first two are what the list of lines alone would let through.
  assert.deepEqual(guardHits(`${body}${block}`, name, KEY_ALLOW), []);
  assert.deepEqual(guardHits(`${change(line, never)}${block}`, name, KEY_ALLOW), []);
  assert.notDeepEqual(guardHits(change(line, loose), name, KEY_ALLOW), []);
});

const TEST_RUN = "        run: node --test --test-reporter=spec --test-reporter-destination=stdout --test-reporter=./scripts/fail-on-skip.mjs --test-reporter-destination=stderr tests/";

test("the CI test step runs every test and fails when one is skipped, with nothing that filters or hides it", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  const lines = workflow.split("\n");
  const at = lines.findIndex((line) => /^\s*- name: Run the tests\s*$/.test(line));
  assert.ok(at >= 0, "the test step is named Run the tests");
  assert.equal(lines[at + 1], TEST_RUN);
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
  assert.ok(job.includes(TEST_RUN.trim()), "the test step is inside the test job");
  assert.doesNotMatch(job, /^\s*needs:/m, "the test job waits for no other job");
  assert.deepEqual([...workflow.matchAll(/node-version:\s*"([^"]+)"/g)].map((match) => match[1]), ["22", "22"]);
});

function runNode(args) {
  const env = { PATH: process.env.PATH, HOME: process.env.HOME, NO_COLOR: "1" };
  return new Promise((resolve) => {
    execFile(process.execPath, args, { env }, (error, stdout, stderr) => {
      resolve({ code: error?.code ?? 0, stdout: String(stdout), stderr: String(stderr) });
    });
  });
}

test("a test that does not run fails the same command CI uses, and its name is printed", async () => {
  const mode = ["ski", "p"].join("");
  const dir = await mkdtemp(path.join(tmpdir(), "ci-skip-"));
  try {
    const leftOut = path.join(dir, "left-out.test.mjs");
    const emptyReason = path.join(dir, "empty-reason.test.mjs");
    const kept = path.join(dir, "kept.test.mjs");
    const broken = path.join(dir, "broken.test.mjs");
    await writeFile(leftOut, `import test from "node:test";\nimport assert from "node:assert/strict";\ntest("stays", () => assert.equal(1, 1));\ntest("the one left out", { ${mode}: "not now" }, () => assert.equal(1, 2));\n`);
    await writeFile(emptyReason, `import test from "node:test";\nimport assert from "node:assert/strict";\ntest("stays", () => assert.equal(1, 1));\ntest("the empty reason", { ${mode}: "" }, () => assert.equal(1, 1));\n`);
    await writeFile(kept, `import test from "node:test";\nimport assert from "node:assert/strict";\ntest("stays", () => assert.equal(1, 1));\n`);
    await writeFile(broken, `import test from "node:test";\nimport assert from "node:assert/strict";\ntest("breaks", () => assert.equal(1, 2));\n`);
    const reporter = fileURLToPath(new URL("../scripts/fail-on-skip.mjs", import.meta.url));
    const args = (file) => ["--test", "--test-reporter=spec", "--test-reporter-destination=stdout", `--test-reporter=${reporter}`, "--test-reporter-destination=stderr", file];
    const skipped = await runNode(args(leftOut));
    assert.equal(skipped.code, 1);
    assert.match(skipped.stderr, /A test was skipped:/);
    assert.match(skipped.stderr, /the one left out/);
    assert.doesNotMatch(skipped.stderr, /stays/);
    const empty = await runNode(args(emptyReason));
    assert.equal(empty.code, 1);
    assert.match(empty.stderr, /A test was skipped:/);
    assert.match(empty.stderr, /the empty reason/);
    assert.doesNotMatch(empty.stderr, /stays/);
    const clean = await runNode(args(kept));
    assert.equal(clean.code, 0);
    assert.equal(clean.stderr, "");
    const failed = await runNode(args(broken));
    assert.equal(failed.code, 1);
    assert.match(failed.stdout, /breaks/);
    assert.equal(failed.stderr, "");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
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
