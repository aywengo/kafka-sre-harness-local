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
  assert.deepEqual(names, ["consumer-lag", "gitops-remediation", "incident-triage", "kafka-sre", "knowledge-base", "loops", "no-ai-slop", "runbooks", "schema-change", "strimzi-health", "verifier"]);
});

test("the GitOps skill and page give no live apply, patch or push as an instruction", async () => {
  const forbidden = /\bkubectl\s+(?:apply|patch|replace|edit)\b|\bgit\s+push\b|\boc\s+(?:apply|patch|replace|edit)\b/;
  for (const file of ["skills/gitops-remediation/SKILL.md", "docs/gitops.md"]) {
    const text = await readFile(path.join(root, file), "utf8");
    // The command forms live in code spans and fences. A sentence that says never to run one is prose.
    const code = [...text.matchAll(/```[\s\S]*?```|`[^`\n]+`/g)].map((match) => match[0]);
    assert.ok(code.length > 0, `${file} has code`);
    for (const piece of code) assert.equal(forbidden.test(piece), false, `${file} shows ${piece}`);
  }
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
