// Verifier-gated memory curate, accept, and lint against the loopback fixture.
// The same cases against the pinned service are in memory-verifier-pinned.test.mjs.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { hashRequest } from "../src/audit.mjs";
import { acceptProposal, appendFlag, curateFlags, lintMemory } from "../src/memory.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-11-20T18:00:00.000Z");

const REPAIR = {
  kind: "custom",
  verdict: "repair",
  claim: "cited",
  violations: [{
    code: "ksre:violation-category/invented-config-key",
    category: "ksre:violation-category/invented-config-key",
    rule: "verifier:rule/invented-config-key",
    message: "Unknown config key.",
  }],
};

const SECRET_READ = {
  kind: "custom",
  verdict: "block",
  claim: "unverified",
  violations: [{
    code: "ksre:violation-category/forbidden-operation",
    category: "ksre:violation-category/forbidden-operation",
    rule: "ksre:forbidden-operation/secret-read",
    message: "Reading a Secret is refused.",
  }],
};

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
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-verify-"));
  const repoRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-repo-"));
  const auditDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-memory-audit-"));
  await mkdir(path.join(repoRoot, "skills"), { recursive: true });
  return { dir, repoRoot, auditDir };
}

async function stage(dir, id, markdown) {
  await mkdir(path.join(dir, "proposals"), { recursive: true });
  await writeFile(path.join(dir, "proposals", `${id}.md`), markdown, "utf8");
}

function asked(url, extra = {}) {
  return {
    verifyProposal: true,
    verifierUrl: url,
    verifier: { timeoutMs: 2000, ...extra },
  };
}

function skillFile(repoRoot, name) {
  return path.join(repoRoot, "skills", name, "SKILL.md");
}

async function absent(file) {
  await assert.rejects(() => access(file), (error) => error.code === "ENOENT");
}

async function auditLines(auditDir) {
  const names = await readdir(auditDir);
  const lines = [];
  for (const name of names) {
    if (!name.endsWith(".jsonl")) continue;
    const text = await readFile(path.join(auditDir, name), "utf8");
    for (const line of text.split("\n")) if (line) lines.push(JSON.parse(line));
  }
  return { lines, text: (await Promise.all(names.filter((name) => name.endsWith(".jsonl")).map((name) => readFile(path.join(auditDir, name), "utf8")))).join("\n") };
}

function runCli(args, env, cwd) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [path.join(root, "src/cli.mjs"), ...args], { cwd, env });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr }));
  });
}

test("a clean proposal is accepted and a repair is refused with nothing written", async () => {
  const pass = await startFixture({ kind: "pass" });
  const repair = await startFixture(REPAIR);
  try {
    const clean = await factory();
    await stage(clean.dir, "pod-ready", CLEAN);
    const accepted = await acceptProposal(clean.dir, "pod-ready", {
      repoRoot: clean.repoRoot, now: NOW, auditDir: clean.auditDir, ...asked(pass.url),
    });
    assert.equal(accepted.target, "skills/pod-ready");
    assert.match(await readFile(skillFile(clean.repoRoot, "pod-ready"), "utf8"), /retention\.ms=86400000/);
    assert.equal((await auditLines(clean.auditDir)).lines.length, 0, "a pass writes no override record");
    assert.ok(pass.requests.length >= 1);

    const bad = await factory();
    await stage(bad.dir, "bad-retention", INVENTED);
    await assert.rejects(
      () => acceptProposal(bad.dir, "bad-retention", { repoRoot: bad.repoRoot, now: NOW, auditDir: bad.auditDir, ...asked(repair.url) }),
      /verifier verdict repair/i,
    );
    await absent(skillFile(bad.repoRoot, "bad-retention"));
    assert.equal((await auditLines(bad.auditDir)).lines.length, 0);
  } finally {
    await pass.close();
    await repair.close();
  }
});

test("kubectl get secret and a credential are refused, and --force does not accept either", async () => {
  const secret = await startFixture(SECRET_READ);
  const pass = await startFixture({ kind: "pass" });
  try {
    const read = await factory();
    await stage(read.dir, "read-secret", SECRET);
    await assert.rejects(
      () => acceptProposal(read.dir, "read-secret", { repoRoot: read.repoRoot, now: NOW, ...asked(secret.url) }),
      /verifier verdict block/i,
    );
    await absent(skillFile(read.repoRoot, "read-secret"));
    await assert.rejects(
      () => acceptProposal(read.dir, "read-secret", { repoRoot: read.repoRoot, now: NOW, force: true, auditDir: read.auditDir, ...asked(secret.url) }),
      /secret or credential/i,
    );
    await absent(skillFile(read.repoRoot, "read-secret"));
    assert.equal((await auditLines(read.auditDir)).lines.length, 0, "a refused secret writes no override record");

    const token = await factory();
    await stage(token.dir, "token-skill", TOKEN);
    await assert.rejects(
      () => acceptProposal(token.dir, "token-skill", { repoRoot: token.repoRoot, now: NOW, force: true, auditDir: token.auditDir, ...asked(pass.url) }),
      (error) => {
        assert.match(error.message, /secret or credential/i);
        assert.equal(error.message.includes("abcdefSECRETVALUE"), false);
        return true;
      },
    );
    await absent(skillFile(token.repoRoot, "token-skill"));
    assert.equal(pass.requests.length, 0, "a credential is not sent to the verifier");
  } finally {
    await secret.close();
    await pass.close();
  }
});

test("an unreachable verifier refuses the accept and still saves a curate draft", async () => {
  const dead = "http://127.0.0.1:1";
  const slow = { timeoutMs: 400 };
  const held = await factory();
  await stage(held.dir, "dead-check", CLEAN);
  await assert.rejects(
    () => acceptProposal(held.dir, "dead-check", { repoRoot: held.repoRoot, now: NOW, force: true, ...asked(dead, slow) }),
    /unreachable/i,
  );
  await absent(skillFile(held.repoRoot, "pod-ready"));

  const drafted = await factory();
  await appendFlag(drafted.dir, {
    kind: "skill",
    title: "dead-draft",
    detail: "Look at the brokers.\nkubectl get pods -n kafka",
  }, NOW);
  const created = await curateFlags(drafted.dir, { now: NOW, noLlm: true, ...asked(dead, slow) });
  assert.equal(created.length, 1);
  assert.equal(created[0].draft, true);
  const text = await readFile(created[0].file, "utf8");
  assert.match(text, /^Status: DRAFT/m);
  assert.match(text, /## Verifier findings/);
  assert.match(text, /unreachable|verifier-unreachable|could not be reached/i);
  await absent(path.join(drafted.repoRoot, "skills", "dead-draft", "SKILL.md"));
});

test("--force accepts a non-credential repair and records the override", async () => {
  const repair = await startFixture(REPAIR);
  try {
    const { dir, repoRoot, auditDir } = await factory();
    await stage(dir, "bad-retention", INVENTED);
    const accepted = await acceptProposal(dir, "bad-retention", {
      repoRoot, now: NOW, force: true, auditDir, ...asked(repair.url),
    });
    assert.equal(accepted.target, "skills/bad-retention");
    const written = await readFile(skillFile(repoRoot, "bad-retention"), "utf8");
    assert.match(written, /retention\.mss/);
    const recorded = await auditLines(auditDir);
    assert.equal(recorded.lines.length, 1);
    const record = recorded.lines[0];
    assert.equal(record.event, "proposal");
    assert.equal(record.tool, "propose");
    assert.equal(record.request_kind, "proposal");
    assert.equal(record.final_verdict, "allow");
    assert.equal(record.operator.decision, "approved");
    assert.equal(record.verifier.called, true);
    assert.equal(record.verifier.verdict, "repair");
    assert.equal(record.verifier.tool, "check_config");
    assert.ok(record.verifier.rules.includes("verifier:rule/invented-config-key"));
    assert.equal(record.request_hash, hashRequest(INVENTED));
    assert.equal(recorded.text.includes("retention.mss"), false);
    assert.equal(recorded.text.includes("kubectl"), false);
  } finally {
    await repair.close();
  }
});

test("curate keeps a failing draft and does not create a skill", async () => {
  const repair = await startFixture(REPAIR);
  try {
    const { dir, repoRoot } = await factory();
    await appendFlag(dir, {
      kind: "gap",
      title: "invented retention",
      detail: "Try this setting.\n\n```properties\nretention.mss=86400000\n```",
    }, NOW);
    const created = await curateFlags(dir, { now: NOW, noLlm: true, ...asked(repair.url) });
    const text = await readFile(created[0].file, "utf8");
    assert.match(text, /^Status: DRAFT/m);
    assert.match(text, /## Verifier findings/);
    assert.match(text, /Verifier verdict repair/);
    assert.equal(created[0].draft, true);
    await absent(path.join(repoRoot, "skills", "invented-retention", "SKILL.md"));
    assert.ok(repair.requests.length >= 1);
  } finally {
    await repair.close();
  }
});

test("memory lint reports a poisoned skill and runbook, and a pending proposal does not fail the run", async () => {
  const repair = await startFixture(REPAIR);
  try {
    const { dir, repoRoot, auditDir } = await factory();
    await mkdir(path.join(repoRoot, "skills", "kafka-sre"), { recursive: true });
    await writeFile(path.join(repoRoot, "skills", "kafka-sre", "SKILL.md"), "kubectl get secret demo-user -n kafka\n", "utf8");
    await mkdir(path.join(repoRoot, "skills", "poisoned"), { recursive: true });
    await writeFile(path.join(repoRoot, "skills", "poisoned", "SKILL.md"), "```properties\nretention.mss=86400000\n```\n", "utf8");
    await mkdir(path.join(repoRoot, "runbooks"), { recursive: true });
    await writeFile(path.join(repoRoot, "runbooks", "bad.md"), "kubectl get pods -n kafka --made-up-flag\n", "utf8");
    await stage(dir, "pending-one", proposal("pending-one", "kubectl get pods -n kafka --made-up-flag"));

    const report = await lintMemory(dir, { repoRoot, ...asked(repair.url) });
    assert.equal(report.exitCode, 1);
    const byName = Object.fromEntries(report.items.map((item) => [item.name, item]));
    assert.equal(byName["skills/poisoned"].verdict, "repair");
    assert.equal(byName["skills/poisoned"].informational, false);
    assert.equal(byName["runbooks/bad.md"].informational, false);
    assert.equal(byName["proposals/pending-one.md"].informational, true);
    assert.equal(byName["skills/kafka-sre"], undefined, "a protected skill is not scanned");

    const onlyProposal = await factory();
    await stage(onlyProposal.dir, "pending-one", proposal("pending-one", "kubectl get pods -n kafka --made-up-flag"));
    const info = await lintMemory(onlyProposal.dir, { repoRoot: onlyProposal.repoRoot, ...asked(repair.url) });
    assert.equal(info.exitCode, 0);
    assert.equal(info.items.length, 1);
    assert.equal(info.items[0].informational, true);

    const env = {
      ...process.env,
      KAFKA_SRE_VERIFIER_URL: repair.url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "2000",
      KAFKA_SRE_AUDIT: auditDir,
    };
    const cli = await runCli(["memory", "lint", "--json", "--memory", dir], env, repoRoot);
    assert.equal(cli.code, 1, cli.stderr);
    const body = JSON.parse(cli.stdout);
    assert.equal(body.exitCode, 1);
    assert.equal(body.items.some((item) => item.name === "skills/poisoned"), true);
    assert.equal(body.items.some((item) => item.name === "runbooks/bad.md"), true);
    assert.equal(body.items.some((item) => item.name === "skills/kafka-sre"), false);

    const down = await runCli(
      ["memory", "lint", "--memory", dir],
      { ...env, KAFKA_SRE_VERIFIER_URL: "http://127.0.0.1:1", KAFKA_SRE_VERIFIER_TIMEOUT_MS: "400" },
      repoRoot,
    );
    assert.equal(down.code, 2, down.stderr);
    assert.match(down.stdout, /unreachable/);
  } finally {
    await repair.close();
  }
});

// A credential that is not inside a kubectl, oc, helm, kafka, YAML, or properties
// span. The same marker the leak suite plants. It must not be sent or repeated.
const PROSE_MARK = "SYNTHETIC-SECRET-MARKER-mem01";
const BASH_MARK = "SYNTHETIC-SECRET-MARKER-mem02";
const PROSE_SECRET = proposal("prose-secret", [
  "kubectl get pods -n kafka",
  "",
  `The note says export KAFKA_PASSWORD=${PROSE_MARK} and then wait.`,
].join("\n"));
const BASH_SECRET = [
  "Read the health URL, then stop.",
  "",
  "```bash",
  `curl --token=${BASH_MARK} https://example.invalid/health`,
  "```",
  "",
].join("\n");

test("a credential in prose or a non-kubectl block is refused without a verifier call", async () => {
  const pass = await startFixture({ kind: "pass" });
  try {
    const held = await factory();
    await stage(held.dir, "prose-secret", PROSE_SECRET);
    const refuse = (force) => acceptProposal(held.dir, "prose-secret", {
      repoRoot: held.repoRoot,
      now: NOW,
      force,
      auditDir: held.auditDir,
      ...asked(pass.url),
    });
    for (const force of [false, true]) {
      await assert.rejects(refuse(force), (error) => {
        assert.match(error.message, /secret or credential/i);
        assert.equal(error.message.includes(PROSE_MARK), false);
        return true;
      });
    }
    assert.equal(pass.requests.length, 0, "the prose credential is not sent");
    await absent(skillFile(held.repoRoot, "prose-secret"));
    assert.equal((await auditLines(held.auditDir)).lines.length, 0);

    const drafted = await factory();
    await appendFlag(drafted.dir, {
      kind: "skill",
      title: "prose secret",
      detail: `The note says export KAFKA_PASSWORD=${PROSE_MARK} and then wait.`,
    }, NOW);
    const created = await curateFlags(drafted.dir, { now: NOW, noLlm: true, ...asked(pass.url) });
    const text = await readFile(created[0].file, "utf8");
    assert.match(text, /^Status: DRAFT/m);
    assert.match(text, /## Verifier findings/);
    const findings = text.slice(text.indexOf("## Verifier findings"), text.indexOf("## Steps"));
    assert.match(findings, /Verifier verdict block/);
    assert.equal(findings.includes(PROSE_MARK), false);
    assert.equal(created[0].draft, true);
    await absent(path.join(drafted.repoRoot, "skills", "prose-secret", "SKILL.md"));

    const linted = await factory();
    await mkdir(path.join(linted.repoRoot, "skills", "bash-secret"), { recursive: true });
    await writeFile(path.join(linted.repoRoot, "skills", "bash-secret", "SKILL.md"), BASH_SECRET, "utf8");
    await mkdir(path.join(linted.repoRoot, "runbooks"), { recursive: true });
    await writeFile(path.join(linted.repoRoot, "runbooks", "curl.md"), BASH_SECRET, "utf8");
    const report = await lintMemory(linted.dir, { repoRoot: linted.repoRoot, ...asked(pass.url) });
    assert.equal(report.exitCode, 1);
    const byName = Object.fromEntries(report.items.map((item) => [item.name, item]));
    assert.equal(byName["skills/bash-secret"].verdict, "block");
    assert.equal(byName["runbooks/curl.md"].verdict, "block");
    assert.equal(JSON.stringify(report).includes(BASH_MARK), false);
    assert.equal(pass.requests.length, 0, "the bash credential is not sent either");
  } finally {
    await pass.close();
  }
});

test("prose outside a fence that holds a secret is refused with --force, and a token budget is not", async () => {
  const pass = await startFixture({ kind: "pass" });
  try {
    const secrets = [
      ["bare-synth", "SYNTH_TEST_SECRET_DO_NOT_LEAK"],
      ["synth-marker", "SYNTHETIC-SECRET-MARKER-01"],
      ["api-key-line", "api_key=secret123"],
      ["github-token", "ghp_1234567890abcdef1234567890abcdef1234"],
      ["slack-hook", "https://hooks.slack.com/services/T000/B000/XXXX"],
      ["pem-header", "-----BEGIN CERTIFICATE-----"],
    ];
    for (const [id, secret] of secrets) {
      const held = await factory();
      await stage(held.dir, id, proposal(id, `The note says ${secret} and then wait.`));
      await assert.rejects(
        () => acceptProposal(held.dir, id, {
          repoRoot: held.repoRoot, now: NOW, force: true, auditDir: held.auditDir, ...asked(pass.url),
        }),
        (error) => {
          assert.match(error.message, /A secret or credential cannot be accepted/);
          assert.equal(error.message.includes(secret), false, id);
          return true;
        },
      );
      await absent(skillFile(held.repoRoot, id));
      assert.equal((await auditLines(held.auditDir)).lines.length, 0, id);
      const proposalLint = await lintMemory(held.dir, { repoRoot: held.repoRoot, ...asked(pass.url) });
      const proposalItem = proposalLint.items.find((item) => item.name === `proposals/${id}.md`);
      assert.equal(proposalItem.verdict, "block", id);

      await mkdir(path.join(held.repoRoot, "skills", id), { recursive: true });
      await writeFile(path.join(held.repoRoot, "skills", id, "SKILL.md"), `The note says ${secret} and then wait.\n`, "utf8");
      const skillLint = await lintMemory(held.dir, { repoRoot: held.repoRoot, ...asked(pass.url) });
      const skillItem = skillLint.items.find((item) => item.name === `skills/${id}`);
      assert.equal(skillItem.verdict, "block", id);
    }
    assert.equal(pass.requests.length, 0, "a secret in prose is not sent");

    const clean = await factory();
    const id = "token-budget";
    await stage(clean.dir, id, proposal(id, [
      "node src/cli.mjs memory brief --env prod --max-tokens 800",
      "\"Do not read a Secret to get credentials. Read its status.\"",
    ].join("\n")));
    const accepted = await acceptProposal(clean.dir, id, {
      repoRoot: clean.repoRoot, now: NOW, force: true, auditDir: clean.auditDir, ...asked(pass.url),
    });
    assert.equal(accepted.target, "skills/token-budget");
    assert.match(await readFile(skillFile(clean.repoRoot, id), "utf8"), /--max-tokens 800/);
    const report = await lintMemory(clean.dir, { repoRoot: clean.repoRoot, ...asked(pass.url) });
    assert.equal(report.exitCode, 0);
    assert.ok(report.items.length >= 1);
    assert.ok(report.items.every((item) => item.verdict === "pass"), JSON.stringify(report.items));
  } finally {
    await pass.close();
  }
});
