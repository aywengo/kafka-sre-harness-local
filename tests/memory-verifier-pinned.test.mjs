// The same memory curate, accept, and lint cases against the pinned verifier.
// A service that does not start fails the test. Nothing here skips.

import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { hashRequest } from "../src/audit.mjs";
import { acceptProposal, appendFlag, curateFlags, lintMemory } from "../src/memory.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";

const NOW = new Date("2026-11-20T18:00:00.000Z");

function proposal(name, steps) {
  return [
    "---",
    `name: ${name}`,
    `description: ${JSON.stringify("When to use this skill")}`,
    "---",
    "",
    `# ${name}`,
    "",
    `Target: skills/${name}`,
    "",
    "## Steps",
    "",
    steps.trim(),
    "",
  ].join("\n");
}

const CLEAN = proposal("pod-ready", "```properties\nretention.ms=86400000\n```");
const INVENTED = proposal("bad-retention", "```properties\nretention.mss=86400000\n```");
const SECRET = proposal("read-secret", "kubectl get secret demo-user -n kafka");
const TOKEN = proposal("token-skill", "kubectl get pods -n kafka --token=abcdefSECRETVALUE");

async function factory() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-pinned-"));
  const repoRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-pinned-repo-"));
  const auditDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-pinned-audit-"));
  await mkdir(path.join(repoRoot, "skills"), { recursive: true });
  return { dir, repoRoot, auditDir };
}

async function stage(dir, id, markdown) {
  await mkdir(path.join(dir, "proposals"), { recursive: true });
  await writeFile(path.join(dir, "proposals", `${id}.md`), markdown, "utf8");
}

function asked(url) {
  return { verifyProposal: true, verifierUrl: url, verifier: { timeoutMs: 20000 } };
}

function skillFile(repoRoot, name) {
  return path.join(repoRoot, "skills", name, "SKILL.md");
}

async function absent(file) {
  await assert.rejects(() => access(file), (error) => error.code === "ENOENT");
}

async function auditText(auditDir) {
  const names = (await readdir(auditDir)).filter((name) => name.endsWith(".jsonl"));
  const parts = [];
  for (const name of names) parts.push(await readFile(path.join(auditDir, name), "utf8"));
  const text = parts.join("\n");
  return { text, lines: text.split("\n").filter(Boolean).map((line) => JSON.parse(line)) };
}

test("the pinned verifier gates memory accept, curate, and lint", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const options = asked(service.url);
  try {
    const clean = await factory();
    await stage(clean.dir, "pod-ready", CLEAN);
    const accepted = await acceptProposal(clean.dir, "pod-ready", { repoRoot: clean.repoRoot, now: NOW, auditDir: clean.auditDir, ...options });
    assert.equal(accepted.target, "skills/pod-ready");
    assert.match(await readFile(skillFile(clean.repoRoot, "pod-ready"), "utf8"), /retention\.ms=86400000/);
    assert.equal((await auditText(clean.auditDir)).lines.length, 0);

    const invented = await factory();
    await stage(invented.dir, "bad-retention", INVENTED);
    await assert.rejects(
      () => acceptProposal(invented.dir, "bad-retention", { repoRoot: invented.repoRoot, now: NOW, auditDir: invented.auditDir, ...options }),
      /verifier verdict repair/i,
    );
    await absent(skillFile(invented.repoRoot, "bad-retention"));

    const forced = await acceptProposal(invented.dir, "bad-retention", {
      repoRoot: invented.repoRoot, now: NOW, force: true, auditDir: invented.auditDir, ...options,
    });
    assert.equal(forced.target, "skills/bad-retention");
    const recorded = await auditText(invented.auditDir);
    assert.equal(recorded.lines.length, 1);
    assert.equal(recorded.lines[0].event, "proposal");
    assert.equal(recorded.lines[0].tool, "propose");
    assert.equal(recorded.lines[0].verifier.verdict, "repair");
    assert.equal(recorded.lines[0].operator.decision, "approved");
    assert.equal(recorded.lines[0].request_hash, hashRequest(INVENTED));
    assert.equal(recorded.text.includes("retention.mss"), false);

    const secret = await factory();
    await stage(secret.dir, "read-secret", SECRET);
    await assert.rejects(
      () => acceptProposal(secret.dir, "read-secret", { repoRoot: secret.repoRoot, now: NOW, force: true, auditDir: secret.auditDir, ...options }),
      /secret or credential/i,
    );
    await absent(skillFile(secret.repoRoot, "read-secret"));
    assert.equal((await auditText(secret.auditDir)).lines.length, 0);

    const token = await factory();
    await stage(token.dir, "token-skill", TOKEN);
    await assert.rejects(
      () => acceptProposal(token.dir, "token-skill", { repoRoot: token.repoRoot, now: NOW, force: true, ...options }),
      (error) => {
        assert.match(error.message, /secret or credential/i);
        assert.equal(error.message.includes("abcdefSECRETVALUE"), false);
        return true;
      },
    );
    await absent(skillFile(token.repoRoot, "token-skill"));

    const dead = await factory();
    await stage(dead.dir, "dead-check", CLEAN);
    await assert.rejects(
      () => acceptProposal(dead.dir, "dead-check", {
        repoRoot: dead.repoRoot,
        now: NOW,
        force: true,
        verifyProposal: true,
        verifierUrl: "http://127.0.0.1:1",
        verifier: { timeoutMs: 400 },
      }),
      /unreachable/i,
    );
    await absent(skillFile(dead.repoRoot, "pod-ready"));

    const drafted = await factory();
    await appendFlag(drafted.dir, {
      kind: "gap",
      title: "invented retention",
      detail: "Try this setting.\n\n```properties\nretention.mss=86400000\n```",
    }, NOW);
    const created = await curateFlags(drafted.dir, { now: NOW, noLlm: true, ...options });
    const draft = await readFile(created[0].file, "utf8");
    assert.match(draft, /^Status: DRAFT/m);
    assert.match(draft, /## Verifier findings/);
    assert.match(draft, /invented-config-key/);
    await absent(path.join(drafted.repoRoot, "skills", "invented-retention", "SKILL.md"));

    const linted = await factory();
    await mkdir(path.join(linted.repoRoot, "skills", "kafka-sre"), { recursive: true });
    await writeFile(path.join(linted.repoRoot, "skills", "kafka-sre", "SKILL.md"), "kubectl get secret demo-user -n kafka\n", "utf8");
    await mkdir(path.join(linted.repoRoot, "skills", "poisoned"), { recursive: true });
    await writeFile(path.join(linted.repoRoot, "skills", "poisoned", "SKILL.md"), "```properties\nretention.mss=86400000\n```\n", "utf8");
    await mkdir(path.join(linted.repoRoot, "runbooks"), { recursive: true });
    await writeFile(path.join(linted.repoRoot, "runbooks", "bad.md"), "kubectl get kafka demo -n kafka --made-up-flag\n", "utf8");
    await stage(linted.dir, "pending-one", proposal("pending-one", "kubectl get pods -n kafka --made-up-flag"));
    const report = await lintMemory(linted.dir, { repoRoot: linted.repoRoot, ...options });
    assert.equal(report.exitCode, 1);
    const byName = Object.fromEntries(report.items.map((item) => [item.name, item]));
    assert.notEqual(byName["skills/poisoned"].verdict, "pass");
    assert.equal(byName["skills/poisoned"].informational, false);
    assert.notEqual(byName["runbooks/bad.md"].verdict, "pass");
    assert.equal(byName["proposals/pending-one.md"].informational, true);
    assert.equal(byName["skills/kafka-sre"], undefined);

    const only = await factory();
    await stage(only.dir, "pending-one", proposal("pending-one", "```properties\nretention.mss=86400000\n```"));
    const info = await lintMemory(only.dir, { repoRoot: only.repoRoot, ...options });
    assert.equal(info.exitCode, 0);
    assert.equal(info.items[0].informational, true);
    assert.notEqual(info.items[0].verdict, "pass");
  } finally {
    service.stop();
  }
});
