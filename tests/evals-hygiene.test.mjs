import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");
const read = (file) => readFile(path.join(root, file), "utf8");

test("the files this change must not touch are byte for byte what they were", async () => {
  const pinned = {
    "src/audit.mjs": "2aa0605a783d7e78533c345aa07c6a2559cac7e29be5773ab1fec4cbcfd1fcc5",
    ".env.example": "ea73183ab7622e783dae958518ec0e9f6ecab8070ba1a2984159751d452240f2",
    "config/llm.example.json": "f7864719d0fe42b42cef8db7b53e45efcae5c1172e36bf8bcd7e108a2b5f8b72",
    "config/verifier.example.json": "e824d96a30d9d05900bde461ade2faf45b8165b9750f9da42ff9636551518645",
  };
  for (const [file, hash] of Object.entries(pinned)) assert.equal(sha256(await readFile(path.join(root, file))), hash, file);
});

test("the report still writes the seven headings, in order, and no new one", async () => {
  const HEADINGS = ["## What was reported", "## Observed", "## Findings", "## Cited", "## Hypothesis", "## Not checked", "## Model"];
  const source = await read("src/report.mjs");
  const written = [...source.matchAll(/"(## [^"]+)"/g)].map((match) => match[1]);
  // "## Proposed actions" is written only when the run has proposals, as before.
  assert.deepEqual(written, [...HEADINGS.slice(0, 3), "## Proposed actions", ...HEADINGS.slice(3)]);
});

test("still no npm dependency and no lockfile", async () => {
  const pkg = JSON.parse(await read("package.json"));
  for (const field of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) assert.equal(pkg[field], undefined, field);
  for (const lock of ["package-lock.json", "npm-shrinkwrap.json", "yarn.lock", "pnpm-lock.yaml"]) {
    await assert.rejects(access(path.join(root, lock)), undefined, lock);
  }
});

test("every module this change adds imports only local files and Node built-ins", async () => {
  for (const file of ["src/kafka-catalogue.mjs", "src/eval-telemetry.mjs", "src/evals-page.mjs", "scripts/sync-kafka-catalogue.mjs"]) {
    const source = await read(file);
    for (const match of source.matchAll(/^import [^;]* from "([^"]+)";$/gm)) {
      assert.ok(match[1].startsWith("./") || match[1].startsWith("../") || match[1].startsWith("node:"), `${file} imports ${match[1]}`);
    }
    assert.equal(/\bfetch\s*\(/.test(source), false, `${file} calls fetch`);
    assert.equal(/child_process/.test(source), false, `${file} uses child_process`);
  }
  // The page module only reads.
  const page = await read("src/evals-page.mjs");
  for (const word of ["writeFile", "appendFile", "mkdir", "unlink", "rename(", "rm(", "truncate(", "O_WRONLY", "O_CREAT"]) {
    assert.equal(page.includes(word), false, `evals-page.mjs holds ${word}`);
  }
});

test("no test of this change waits for time to pass, and none is switched off", async () => {
  // Built from pieces, so this file does not hold the words it looks for.
  const waits = [["set", "Timeout"].join(""), ["set", "Interval"].join(""), ["timers", "promises"].join("/"), ["Atomics", "wait"].join("."), ["sle", "ep("].join("")];
  const off = [".", "only("].join("");
  const files = ["tests/model-guard-check-e.test.mjs", "tests/kafka-catalogue.test.mjs", "tests/eval-telemetry.test.mjs", "tests/evals-page.test.mjs", "tests/evals-hygiene.test.mjs"];
  const index = await read("tests/index.js");
  for (const file of files) {
    const source = await read(file);
    for (const word of waits) assert.equal(source.includes(word), false, `${file} holds ${word}`);
    for (const word of [off, [".", "skip("].join(""), [".", "todo("].join("")]) assert.equal(source.includes(word), false, `${file} holds ${word}`);
    assert.ok(index.includes(`import "./${path.basename(file)}";`), `tests/index.js imports ${file}`);
  }
});
