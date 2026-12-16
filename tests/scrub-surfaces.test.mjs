// Free text that memory keeps (a flag's detail, a note, a digest, a proposal
// check) and prose the note-taker gate lets through are scrubbed by shape with
// scrubText: an Authorization or Bearer value, and name=value / name: value
// for the usual secret names. redactSecrets alone left all of these in place.

import assert from "node:assert/strict";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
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

test("a note, a rewritten note and a digest drop each credential shape", async () => {
  for (const [name, shape] of SHAPES) {
    const dir = await tempDir();
    await addAgentNote(dir, `The operator pasted ${shape} by mistake.`, NOW);
    const agent = await readFile(memoryPaths(dir).agent, "utf8");
    assert.equal(agent.includes(VALUE), false, `${name}: note`);
    assert.match(agent, /\[redacted\]/, `${name}: note`);

    await writeAgentNotes(dir, [{ at: NOW.toISOString(), environment: "stg", text: `Merged: ${shape} was seen.` }]);
    const rewritten = await readFile(memoryPaths(dir).agent, "utf8");
    assert.equal(rewritten.includes(VALUE), false, `${name}: rewritten note`);
    assert.match(rewritten, /\[redacted\]/, `${name}: rewritten note`);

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
  // A sentence with a credential word and a colon is not a credential, and a value at the
  // end of a line, a dotted name and name=value still are.
  assert.equal(holdsProposalSecret('"Do not read a Secret for credentials: read its status."'), false);
  assert.equal(holdsProposalSecret("The token: read it from the vault, never from a file."), false);
  for (const held of ["token: changeme", "The note says token=read and then wait.", "sasl.jaas.secret: read and wait", `credentials: ${VALUE} and then wait`]) {
    assert.equal(holdsProposalSecret(held), true, held);
  }
  assert.equal(holdsProposalSecret("1. Read the topic sizes.\n2. Name the largest."), false);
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
