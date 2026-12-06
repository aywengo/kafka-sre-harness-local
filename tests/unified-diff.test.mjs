import assert from "node:assert/strict";
import { rmSync } from "node:fs";
import { readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { MAX_EDITS, MAX_MIDDLE_LINES, diffStats, unifiedDiff } from "../src/unified-diff.mjs";
import { git, gitEnv, makeGitHome, makeRepo } from "./git-fixture.mjs";

const made = [];
process.on("exit", () => {
  for (const dir of made) rmSync(dir, { recursive: true, force: true });
});

let envPromise;
function env() {
  envPromise ??= makeGitHome("diff").then((home) => {
    made.push(home);
    return gitEnv(home);
  });
  return envPromise;
}

// Proves a diff with Git: it must apply with --check, and applying it to the base gives exactly the new bytes.
async function roundTrip(base, next, { path: name = "deploy/topic.yaml", context } = {}) {
  const environment = await env();
  const diff = unifiedDiff(base, next, { path: name, ...(context === undefined ? {} : { context }) });
  const files = base === null ? {} : { [name]: base };
  const dir = await makeRepo(environment, { "README.md": "demo\n", ...files });
  made.push(dir);
  if (base === next) {
    assert.equal(diff, "");
    return diff;
  }
  const extra = context === 0 ? ["--unidiff-zero"] : [];
  await git(dir, ["apply", "--check", "--whitespace=nowarn", ...extra, "-"], { env: environment, input: diff });
  await git(dir, ["apply", "--whitespace=nowarn", ...extra, "-"], { env: environment, input: diff });
  const got = await readFile(path.join(dir, name));
  assert.equal(got.equals(Buffer.from(next, "utf8")), true, `applied bytes differ for ${JSON.stringify(next.slice(0, 40))}`);
  return diff;
}

const lines = (count, label = "line") => Array.from({ length: count }, (_, index) => `${label} ${index + 1}`);
const text = (items) => `${items.join("\n")}\n`;

test("identical inputs give an empty string, and a new file has /dev/null as its old name", () => {
  assert.equal(unifiedDiff("a\nb\n", "a\nb\n", { path: "x.yaml" }), "");
  assert.equal(unifiedDiff("", "", { path: "x.yaml" }), "");
  assert.equal(unifiedDiff("no newline", "no newline", { path: "x.yaml" }), "");
  assert.equal(unifiedDiff(null, "a\nb\n", { path: "x.yaml" }), "--- /dev/null\n+++ b/x.yaml\n@@ -0,0 +1,2 @@\n+a\n+b\n");
  assert.equal(unifiedDiff(undefined, "a\n", { path: "x.yaml" }), "--- /dev/null\n+++ b/x.yaml\n@@ -0,0 +1 @@\n+a\n");
});

test("the headers, the hunk header and the lines are standard", () => {
  assert.equal(
    unifiedDiff("a\nb\nc\n", "a\nB\nc\n", { path: "x.yaml" }),
    "--- a/x.yaml\n+++ b/x.yaml\n@@ -1,3 +1,3 @@\n a\n-b\n+B\n c\n",
  );
  const old = text(lines(20));
  const next = old.replace("line 10\n", "line 10\nadded\n");
  assert.equal(
    unifiedDiff(old, next, { path: "x.yaml" }),
    "--- a/x.yaml\n+++ b/x.yaml\n@@ -8,6 +8,7 @@\n line 8\n line 9\n line 10\n+added\n line 11\n line 12\n line 13\n",
  );
  // A one-line range has no count, as Git writes it.
  assert.match(unifiedDiff("a\n", "b\n", { path: "x" }), /^@@ -1 \+1 @@$/m);
});

test("the no-newline marker follows the line it belongs to, on each side", () => {
  assert.equal(
    unifiedDiff("a\nb", "a\nb\n", { path: "x" }),
    "--- a/x\n+++ b/x\n@@ -1,2 +1,2 @@\n a\n-b\n\\ No newline at end of file\n+b\n",
  );
  assert.equal(
    unifiedDiff("a\nb\n", "a\nb", { path: "x" }),
    "--- a/x\n+++ b/x\n@@ -1,2 +1,2 @@\n a\n-b\n+b\n\\ No newline at end of file\n",
  );
  // The same last line with no newline on both sides is a context line with the marker after it.
  assert.equal(
    unifiedDiff("a\nb\nc", "A\nb\nc", { path: "x" }),
    "--- a/x\n+++ b/x\n@@ -1,3 +1,3 @@\n-a\n+A\n b\n c\n\\ No newline at end of file\n",
  );
  assert.equal(
    unifiedDiff(null, "only", { path: "x" }),
    "--- /dev/null\n+++ b/x\n@@ -0,0 +1 @@\n+only\n\\ No newline at end of file\n",
  );
});

test("a path with white space gets the tab Git writes after such a name", () => {
  const diff = unifiedDiff("a\n", "b\n", { path: "my dir/topic file.yaml" });
  assert.equal(diff.split("\n").slice(0, 2).join("|"), "--- a/my dir/topic file.yaml\t|+++ b/my dir/topic file.yaml\t");
});

test("a bad call is refused", () => {
  assert.throws(() => unifiedDiff("a", "b", {}), /needs a path/);
  assert.throws(() => unifiedDiff("a", "b"), /needs a path/);
  assert.throws(() => unifiedDiff("a", null, { path: "x" }), /needs the new text/);
  assert.throws(() => unifiedDiff("a", "b", { path: "x", context: -1 }), /context/);
  assert.throws(() => unifiedDiff("a", "b", { path: "x", context: 1.5 }), /context/);
});

test("Git applies the diff and the result is exactly the proposed bytes: several shapes", async () => {
  const base = text(lines(40));
  const shapes = {
    "a change in the middle": [base, base.replace("line 20\n", "line twenty\n")],
    "the first line": [base, base.replace("line 1\n", "first\n")],
    "the last line": [base, base.replace("line 40\n", "last\n")],
    "a line added at the start": [base, `new first\n${base}`],
    "a line added at the end": [base, `${base}new last\n`],
    "a line removed from the middle": [base, base.replace("line 20\n", "")],
    "the first line removed": [base, base.replace("line 1\n", "")],
    "the last line removed": [base, base.replace("line 40\n", "")],
    "two changes close together": [base, base.replace("line 10\n", "ten\n").replace("line 14\n", "fourteen\n")],
    "two changes far apart": [base, base.replace("line 5\n", "five\n").replace("line 35\n", "thirty-five\n")],
    "several scattered changes": [base, base.replace("line 3\n", "").replace("line 12\n", "line 12\nextra a\nextra b\n").replace("line 30\n", "thirty\n")],
    "a trailing newline added": ["a\nb", "a\nb\n"],
    "a trailing newline removed": ["a\nb\n", "a\nb"],
    "no trailing newline on both sides, changed in the middle": ["a\nb\nc", "a\nB\nc"],
    "no trailing newline on both sides, last line changed": ["a\nb\nc", "a\nb\nC"],
    "a final blank line": ["a\nb\n", "a\nb\n\n"],
    "a final blank line removed": ["a\nb\n\n", "a\nb\n"],
    "an interior blank line": ["a\n\nb\n", "a\n\n\nb\n"],
    "an empty base file filled": ["", "a\nb\n"],
    "a file emptied": ["a\nb\n", ""],
    "a single line replaced": ["a\n", "b\n"],
    "one line, no newline, replaced": ["a", "b"],
    "the whole file replaced": [text(lines(30, "old")), text(lines(30, "new"))],
    "a change that repeats lines": ["x\nx\nx\nx\n", "x\nx\ny\nx\nx\n"],
    "a line that starts like a header": ["a\n--- b\n+++ c\n@@ -1 +1 @@\n", "a\n--- B\n+++ c\n@@ -1 +1 @@\n"],
    "tabs and trailing spaces": ["a\t\nb \n", "a\t\nb  \nc\t\n"],
    "non-ASCII text": ["name: café\n", "name: café ✓\n"],
  };
  for (const [label, [old, next]] of Object.entries(shapes)) {
    try {
      await roundTrip(old, next);
    } catch (error) {
      assert.fail(`${label}: ${error.message}`);
    }
  }
});

test("a new file applies to a repository that does not have it", async () => {
  await roundTrip(null, "apiVersion: v1\nkind: ConfigMap\n");
  await roundTrip(null, "no trailing newline");
  await roundTrip(null, "a\r\nb\r\n");
  await roundTrip(null, "x\n", { path: "a/b/c/d.yaml" });
});

test("CRLF content keeps its carriage returns, byte for byte", async () => {
  const crlf = (items) => items.join("\r\n") + "\r\n";
  const base = crlf(lines(25));
  const diff = await roundTrip(base, base.replace("line 12\r\n", "twelve\r\n"));
  assert.ok(diff.includes("-line 12\r\n+twelve\r\n"), "the carriage return stays in the line");
  await roundTrip(base, `${base}tail\r\n`);
  await roundTrip(base, base.replace("line 12\r\n", "twelve\n"));
  await roundTrip("a\r\nb", "a\r\nb\r\n");
  await roundTrip("a\r\nb\r\n", "a\nb\n");
});

test("a 3000-line file with several edits applies exactly, and the hunks are small", async () => {
  const base = text(lines(3000));
  const edited = lines(3000);
  edited[0] = "first line changed";
  edited[999] = "line 1000 changed";
  edited.splice(1500, 3);
  edited.splice(2000, 0, "inserted one", "inserted two");
  edited[edited.length - 1] = "last line changed";
  const next = text(edited);
  const diff = await roundTrip(base, next);
  const hunks = diff.split("\n").filter((line) => line.startsWith("@@ "));
  assert.equal(hunks.length, 5);
  assert.ok(diff.length < 2000, `the diff is ${diff.length} characters`);
  assert.deepEqual(diffStats(diff), { added: 5, removed: 6 });
  // A change at both ends of a long file has no hunk in between.
  await roundTrip(base, base.replace("line 2\n", "two\n").replace("line 2999\n", "n-1\n"));
});

test("a middle past the size cap becomes one replaced block, and it still applies", async () => {
  const many = MAX_MIDDLE_LINES + 500;
  const base = text(["keep top", ...lines(many, "old"), "keep bottom"]);
  const next = text(["keep top", ...lines(many, "new"), "keep bottom"]);
  const diff = await roundTrip(base, next);
  assert.equal(diff.split("\n").filter((line) => line.startsWith("@@ ")).length, 1);
  // A file that differs in more places than the search allows takes the same path, and applies too.
  const alternating = (flip) => text(Array.from({ length: (MAX_EDITS + 200) * 2 }, (_, index) => (index % 2 === 0 ? `fixed ${index}` : `${flip} ${index}`)));
  const wide = await roundTrip(alternating("a"), alternating("b"));
  assert.equal(wide.split("\n").filter((line) => line.startsWith("@@ ")).length, 1);
});

test("context 0 and a wide context both apply", async () => {
  const base = text(lines(30));
  const next = base.replace("line 5\n", "five\n").replace("line 25\n", "").replace("line 14\n", "line 14\nmore\n");
  const zero = await roundTrip(base, next, { context: 0 });
  assert.equal(zero.split("\n").filter((line) => line.startsWith("@@ ")).length, 3);
  const wide = await roundTrip(base, next, { context: 100 });
  assert.equal(wide.split("\n").filter((line) => line.startsWith("@@ ")).length, 1);
  await roundTrip(base, next, { context: 1 });
});

test("a path with a space applies", async () => {
  await roundTrip("a\nb\n", "a\nB\n", { path: "my dir/topic file.yaml" });
});

// A small deterministic generator, so a failure repeats.
function prng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

test("random edits of random files always round trip through Git", async () => {
  const random = prng(20260101);
  const pick = (count) => Math.floor(random() * count);
  for (let round = 0; round < 40; round += 1) {
    const count = pick(60);
    const base = Array.from({ length: count }, () => `v${pick(6)}`);
    const next = base.slice();
    for (let edit = pick(8); edit > 0; edit -= 1) {
      const at = pick(next.length + 1);
      const kind = pick(3);
      if (kind === 0) next.splice(at, 0, `n${pick(6)}`);
      else if (kind === 1 && next.length > 0) next.splice(Math.min(at, next.length - 1), 1);
      else if (next.length > 0) next[Math.min(at, next.length - 1)] = `r${pick(6)}`;
    }
    const noEolOld = pick(4) === 0;
    const noEolNew = pick(4) === 0;
    const old = base.length === 0 ? "" : base.join("\n") + (noEolOld ? "" : "\n");
    const fresh = next.length === 0 ? "" : next.join("\n") + (noEolNew ? "" : "\n");
    try {
      await roundTrip(old, fresh);
    } catch (error) {
      assert.fail(`round ${round}: ${error.message}\n${JSON.stringify(old)}\n${JSON.stringify(fresh)}`);
    }
  }
});

test("diffStats counts added and removed lines and ignores the headers and the marker", () => {
  const diff = unifiedDiff("a\nb\nc", "a\nB\nB2\nc\n", { path: "x" });
  assert.deepEqual(diffStats(diff), { added: 3, removed: 2 });
  assert.deepEqual(diffStats(""), { added: 0, removed: 0 });
  assert.deepEqual(diffStats(unifiedDiff(null, "--- x\n+++ y\n", { path: "x" })), { added: 2, removed: 0 });
});

test("the module has no dependency and does not read a file", async () => {
  const source = await readFile(new URL("../src/unified-diff.mjs", import.meta.url), "utf8");
  assert.equal(/^import /m.test(source), false);
  assert.equal(/node:/.test(source), false);
});
