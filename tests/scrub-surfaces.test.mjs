// Free text that memory keeps (a flag's detail, a note, a digest, a proposal
// check) and prose the note-taker gate lets through are scrubbed by shape with
// scrubText: an Authorization or Bearer value, and name=value / name: value
// for the usual secret names. redactSecrets alone left all of these in place.

import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  acceptProposal,
  addAgentNote,
  appendDecision,
  appendFlag,
  holdsProposalSecret,
  memoryPaths,
  readDigests,
  writeAgentNotes,
  writeDigest,
} from "../src/memory.mjs";
import { sanitizeNoteTakerProse } from "../src/prose-gate.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const NOW = new Date("2026-11-20T18:00:00.000Z");
// Built when the test runs, so no secret-shaped literal is in the file.
const VALUE = ["Zx9", "qLm4", "Rt7", "vBn2", "Kp5w"].join("");
const SHAPES = [
  ["an Authorization header", `Authorization: Bearer ${VALUE}`],
  ["a Bearer value", `sent with Bearer ${VALUE} in the request`],
  ["password=", `password=${VALUE}`],
  ["token:", `token: ${VALUE}`],
  ["ssl.keystore.password:", `ssl.keystore.password: ${VALUE}`],
];
// A token in lowercase letters only, with ordinary lowercase prose after it. Built when the
// test runs, like VALUE.
const LOWER_VALUE = ["qzx", "vbn", "mkp", "wrt"].join("");
const LOWER_PAIR = ["token", LOWER_VALUE].join(": ");
// Words that hold a credential word and are not a credential.
const EXEMPT = "The token-expiry is 30 days, the tokens were rotated, and secretName: demo-user is unchanged.";

const tempDir = () => mkdtemp(path.join(tmpdir(), "kafka-sre-scrub-surfaces-"));

test("a flag's detail drops each credential shape and keeps the words that are not one", async () => {
  for (const [name, shape] of SHAPES) {
    const dir = await tempDir();
    const flag = await appendFlag(dir, { kind: "gap", title: "a gap", detail: `The log line held ${shape} and nothing else.` }, NOW);
    assert.equal(flag.detail.includes(VALUE), false, name);
    assert.match(flag.detail, /\[redacted\]/, name);
    assert.equal((await readFile(memoryPaths(dir).flags, "utf8")).includes(VALUE), false, `${name}: not in flags.jsonl`);
  }
  const dir = await tempDir();
  assert.equal((await appendFlag(dir, { kind: "gap", title: "a gap", detail: EXEMPT }, NOW)).detail, EXEMPT);
});

test("a note and a rewritten note drop a named secret and refuse a clear credential, and a digest drops each shape", async () => {
  const clear = new Set(["an Authorization header", "a Bearer value"]);
  for (const [name, shape] of SHAPES) {
    const dir = await tempDir();
    const pasted = `The operator pasted ${shape} by mistake.`;
    const merged = `Merged: ${shape} was seen.`;
    if (clear.has(name)) {
      await assert.rejects(() => addAgentNote(dir, pasted, NOW), /not saved because it contains a credential/);
      await assert.rejects(() => writeAgentNotes(dir, [{ at: NOW.toISOString(), environment: "stg", text: merged }]), /not saved because it contains a credential/);
      const agent = await readFile(memoryPaths(dir).agent, "utf8").catch(() => "");
      assert.equal(agent.includes(VALUE), false, `${name}: note`);
      assert.equal(agent.includes("The operator pasted"), false, `${name}: nothing was written`);
    } else {
      await addAgentNote(dir, pasted, NOW);
      const agent = await readFile(memoryPaths(dir).agent, "utf8");
      assert.equal(agent.includes(VALUE), false, `${name}: note`);
      assert.match(agent, /\[redacted\]/, `${name}: note`);
      await writeAgentNotes(dir, [{ at: NOW.toISOString(), environment: "stg", text: merged }]);
      const rewritten = await readFile(memoryPaths(dir).agent, "utf8");
      assert.equal(rewritten.includes(VALUE), false, `${name}: rewritten note`);
      assert.match(rewritten, /\[redacted\]/, `${name}: rewritten note`);
    }
    await writeDigest(dir, "stg", { text: `stg was quiet. The brief quoted ${shape} from a log.`, sourceHash: "0".repeat(16), now: NOW });
    const digest = (await readDigests(dir)).stg.text;
    assert.equal(digest.includes(VALUE), false, `${name}: digest`);
    assert.match(digest, /\[redacted\]/, `${name}: digest`);
    assert.equal((await readFile(memoryPaths(dir).digests, "utf8")).includes(VALUE), false, `${name}: digests.json`);
  }
  const dir = await tempDir();
  await addAgentNote(dir, EXEMPT, NOW);
  assert.equal((await readFile(memoryPaths(dir).agent, "utf8")).includes(EXEMPT), true, "a note");
  await writeAgentNotes(dir, [{ at: NOW.toISOString(), environment: "", text: EXEMPT }]);
  assert.equal((await readFile(memoryPaths(dir).agent, "utf8")).includes(EXEMPT), true, "a rewritten note");
  await writeDigest(dir, "stg", { text: EXEMPT, sourceHash: "0".repeat(16), now: NOW });
  assert.equal((await readDigests(dir)).stg.text, EXEMPT, "a digest");
});

test("a decision's short strings drop each credential shape", async () => {
  for (const [name, shape] of SHAPES) {
    const dir = await tempDir();
    await appendDecision(dir, { topic: "security", title: "rotate it", decision: `Rotate what was shown as ${shape} today.`, because: `It was pasted: ${shape}`, owner: `team ${shape}` }, NOW);
    const text = await readFile(memoryPaths(dir).decisions, "utf8");
    assert.equal(text.includes(VALUE), false, name);
    assert.match(text, /\[redacted\]/, name);
  }
});

test("the proposal secret check sees each credential shape, and not the exempt words", () => {
  for (const [name, shape] of SHAPES) {
    assert.equal(holdsProposalSecret(`1. Read the pods.\n2. The note says ${shape} and then wait.`), true, name);
  }
  assert.equal(holdsProposalSecret(EXEMPT), false);
  // The text is read as it is: a lowercase value with lowercase prose after it is still a
  // credential, and so is a sentence that only looks like one. Nothing is exempt by its shape.
  for (const held of [
    `The broker reads ${LOWER_PAIR} and then it starts as usual.`,
    "token: changeme",
    "The note says token=read and then wait.",
    "sasl.jaas.secret: read and wait",
    `credentials: ${VALUE} and then wait`,
    "Do not read a Secret for credentials: read its status.",
  ]) {
    assert.equal(holdsProposalSecret(held), true, held);
  }
  assert.equal(holdsProposalSecret("Do not read a Secret to get credentials. Read its status."), false);
  assert.equal(holdsProposalSecret("1. Read the topic sizes.\n2. Name the largest."), false);
});

test("memory accept refuses a lowercase inline token with lowercase prose after it, before anything is installed", async () => {
  const pass = await startFixture({ kind: "pass" });
  try {
    for (const steps of [
      `1. Read the pods.\n2. The broker reads ${LOWER_PAIR} and then it starts as usual.`,
      `The broker reads ${LOWER_PAIR} and then it starts as usual.`,
      `"The ${LOWER_PAIR} is what the client sends first."`,
    ]) {
      const dir = await tempDir();
      const repoRoot = await tempDir();
      const auditDir = await tempDir();
      await mkdir(path.join(repoRoot, "skills"), { recursive: true });
      await mkdir(path.join(dir, "proposals"), { recursive: true });
      const markdown = ["---", "name: inline-token", 'description: "When to use this skill"', "---", "", "# inline-token", "", "Target: skills/inline-token", "", "## Steps", "", steps, ""].join("\n");
      await writeFile(path.join(dir, "proposals", "inline-token.md"), markdown, "utf8");
      for (const force of [false, true]) {
        await assert.rejects(
          () => acceptProposal(dir, "inline-token", { repoRoot, now: NOW, force, auditDir, verifyProposal: true, verifierUrl: pass.url, verifier: { timeoutMs: 2000 } }),
          (error) => {
            assert.match(error.message, /A secret or credential cannot be accepted/, steps);
            assert.equal(error.message.includes(LOWER_VALUE), false, steps);
            return true;
          },
        );
        await assert.rejects(() => access(path.join(repoRoot, "skills", "inline-token")), /ENOENT/, `${steps}: no skill was written`);
      }
      assert.deepEqual((await readdir(auditDir)).filter((name) => name.endsWith(".jsonl")), [], "no override was recorded");
    }
    assert.equal(pass.requests.length, 0, "the text was refused before the verifier was asked");
  } finally {
    await pass.close();
  }
});

test("memory accept called with no verifier settings refuses an inline credential, with and without force, and writes no skill", async () => {
  const rows = [
    ["a lowercase token with prose after it", `The broker reads ${LOWER_PAIR} and then it starts as usual.`, LOWER_VALUE],
    ...SHAPES.map(([name, shape]) => [name, `1. Read the pods.\n2. The note says ${shape} and then wait.`, VALUE]),
  ];
  for (const [name, steps, value] of rows) {
    const dir = await tempDir();
    await mkdir(path.join(dir, "proposals"), { recursive: true });
    // The repository root is the default one, the folder above the memory folder.
    const repoRoot = path.resolve(dir, "..");
    const id = `direct-${path.basename(dir).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "")}`;
    const markdown = ["---", `name: ${id}`, 'description: "When to use this skill"', "---", "", `# ${id}`, "", `Target: skills/${id}`, "", "## Steps", "", steps, ""].join("\n");
    await writeFile(path.join(dir, "proposals", `${id}.md`), markdown, "utf8");
    const refused = (error) => {
      assert.match(error.message, /A secret or credential cannot be accepted/, name);
      assert.equal(error.message.includes(value), false, name);
      return true;
    };
    // The call as it is exported: a folder and an id, and nothing else.
    await assert.rejects(() => acceptProposal(dir, id), refused);
    await assert.rejects(() => acceptProposal(dir, id, { force: false }), refused);
    await assert.rejects(() => acceptProposal(dir, id, { force: true }), refused);
    await assert.rejects(() => access(path.join(repoRoot, "skills", id, "SKILL.md")), /ENOENT/, `${name}: no SKILL.md was written`);
    await assert.rejects(() => access(path.join(repoRoot, "skills", id)), /ENOENT/, `${name}: no skill folder was made`);
    // The proposal is still there to be edited.
    assert.equal(await readFile(path.join(dir, "proposals", `${id}.md`), "utf8"), markdown, name);
  }
  // The same call with nothing to refuse still installs the skill, and asks no verifier.
  const dir = await tempDir();
  const repoRoot = await tempDir();
  await mkdir(path.join(dir, "proposals"), { recursive: true });
  const clean = ["---", "name: direct-clean", 'description: "When to use this skill"', "---", "", "# direct-clean", "", "Target: skills/direct-clean", "", "## Steps", "", `1. Read the pods.\n2. ${EXEMPT}`, ""].join("\n");
  await writeFile(path.join(dir, "proposals", "direct-clean.md"), clean, "utf8");
  assert.equal((await acceptProposal(dir, "direct-clean", { repoRoot })).target, "skills/direct-clean");
  assert.equal(await readFile(path.join(repoRoot, "skills", "direct-clean", "SKILL.md"), "utf8"), clean);
});

test("the note-taker gate drops each credential shape from prose and keeps the words that are not one", () => {
  for (const [name, shape] of SHAPES) {
    const result = sanitizeNoteTakerProse(`stg is quiet. A log line held ${shape} and nothing else changed.`);
    assert.equal(result.cleanText.includes(VALUE), false, name);
    assert.match(result.cleanText, /\[redacted\]/, name);
    assert.match(result.cleanText, /^stg is quiet\./, name);
  }
  assert.deepEqual(sanitizeNoteTakerProse(EXEMPT), { cleanText: EXEMPT, strippedCount: 0, hadProposals: false });
});
