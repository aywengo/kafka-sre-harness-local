import assert from "node:assert/strict";
import { lstat, readdir, readFile, realpath } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

test("the skills are one real folder, and each harness's skills folder is a link to it", async () => {
  const shared = path.join(root, "skills");
  assert.equal((await lstat(shared)).isSymbolicLink(), false, "skills/ is the real copy");
  for (const link of [path.join(root, ".claude", "skills"), path.join(root, ".pi", "skills")]) {
    assert.equal((await lstat(link)).isSymbolicLink(), true, `${path.relative(root, link)} is a link`);
    assert.equal(await realpath(link), await realpath(shared), `${path.relative(root, link)} leads to skills/`);
  }
  const names = (await readdir(shared)).sort();
  assert.deepEqual(names, ["consumer-lag", "incident-triage", "kafka-sre", "knowledge-base", "loops", "no-ai-slop", "runbooks", "schema-change", "strimzi-health", "verifier"]);
});

test("every skill has front matter naming itself and saying when to use it", async () => {
  for (const name of await readdir(path.join(root, "skills"))) {
    const text = await readFile(path.join(root, "skills", name, "SKILL.md"), "utf8");
    const front = /^---\n([\s\S]*?)\n---\n/.exec(text);
    assert.ok(front, `${name} has front matter`);
    assert.match(front[1], new RegExp(`^name: ${name}$`, "m"), `${name}'s name is its folder`);
    assert.match(front[1], /^description: .{20,}/m, `${name} says when to use it`);
    assert.equal(/\b(?:\.pi|\.claude)\/skills\b/.test(text.replace(/`\.pi\/skills`|`\.claude\/skills`/g, "")), false, `${name} does not point at a harness's own folder`);
  }
});
