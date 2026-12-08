import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// GitHub's heading anchors: lower case, punctuation dropped, spaces to hyphens.
const slug = (heading) => heading.trim().toLowerCase().replace(/[^a-z0-9 _-]/g, "").replace(/ /g, "-");
const anchorsOf = (markdown) => new Set([...markdown.matchAll(/^#{1,6} (.+)$/gm)].map((match) => slug(match[1].replace(/`/g, ""))));

// A relative link must reach a file that exists, and an anchor a heading that does.
async function brokenLinks(file) {
  const dir = path.dirname(file);
  const text = await readFile(file, "utf8");
  const broken = [];
  for (const match of text.matchAll(/\]\((?!https?:|mailto:)([^)#\s]*)(#[^)\s]*)?\)/g)) {
    const [, target, hash] = match;
    const targetFile = target ? path.resolve(dir, target) : file;
    try {
      await access(targetFile);
    } catch {
      broken.push(`${path.relative(root, file)}: ${match[0]} (no such file)`);
      continue;
    }
    if (hash && targetFile.endsWith(".md") && !anchorsOf(await readFile(targetFile, "utf8")).has(hash.slice(1))) {
      broken.push(`${path.relative(root, file)}: ${match[0]} (no such heading)`);
    }
  }
  return broken;
}

test("the page on triage and incidents links to things that exist, and is linked from both indexes", async () => {
  assert.deepEqual(await brokenLinks(path.join(root, "docs", "incidents.md")), []);
  assert.match(await readFile(path.join(root, "docs", "README.md"), "utf8"), /\(incidents\.md\)/);
  assert.match(await readFile(path.join(root, "README.md"), "utf8"), /\(docs\/incidents\.md\)/);
});

test("the pages that point at the runbooks and loops sections reach them", async () => {
  for (const name of ["docs/runbooks.md", "docs/pi.md", "docs/README.md", "docs/journal.md"]) {
    assert.deepEqual(await brokenLinks(path.join(root, name)), [], name);
  }
});

test("the memory architecture page and architecture page have no broken links, and docs/README.md links to memory-architecture.md", async () => {
  for (const name of ["docs/memory-architecture.md", "docs/architecture.md"]) {
    assert.deepEqual(await brokenLinks(path.join(root, name)), [], name);
  }
  assert.match(await readFile(path.join(root, "docs", "README.md"), "utf8"), /\(memory-architecture\.md\)/);
});

test("the incident flow diagram is well formed: every box is declared, every edge ends somewhere, every style is used", async () => {
  const doc = await readFile(path.join(root, "docs", "incidents.md"), "utf8");
  const blocks = [...doc.matchAll(/```mermaid\n([\s\S]*?)```/g)].map((match) => match[1]);
  assert.equal(blocks.length, 1);
  const lines = blocks[0].split("\n").map((line) => line.trim()).filter(Boolean);
  assert.equal(lines[0], "flowchart TD");

  // Subgraphs open and close in pairs.
  assert.equal(lines.filter((line) => /^subgraph /.test(line)).length, lines.filter((line) => line === "end").length);

  // A box is declared by id["label"] or id{"label"}, in a subgraph or inline on an edge.
  const subgraphs = new Set(lines.filter((line) => /^subgraph /.test(line)).map((line) => /^subgraph (\w+)/.exec(line)[1]));
  const declared = new Set([...blocks[0].matchAll(/\b([A-Za-z][A-Za-z0-9]*)(?:\[|\{)"/g)].map((match) => match[1]).filter((id) => !subgraphs.has(id)));
  // Every edge's two ends are boxes that were declared.
  const edges = lines.filter((line) => /(-->|-\.->)/.test(line) && !line.startsWith("class"));
  assert.ok(edges.length >= 20, "the diagram has its edges");
  for (const edge of edges) {
    const cleaned = edge.replace(/\|[^|]*\|/g, " ").replace(/\[[^\]]*\]|\{[^}]*\}/g, " ");
    for (const id of cleaned.split(/-->|-\.->/).map((part) => part.trim()).filter(Boolean)) {
      assert.equal(declared.has(id) || subgraphs.has(id), true, `${id} is used on an edge but never declared: ${edge}`);
    }
  }

  // The three styles are defined, and every box is in exactly one of them.
  const styled = new Map();
  for (const line of lines.filter((entry) => entry.startsWith("class "))) {
    const [, ids, style] = /^class ([\w,]+) (\w+)$/.exec(line);
    for (const id of ids.split(",")) {
      assert.equal(styled.has(id), false, `${id} has two styles`);
      styled.set(id, style);
    }
  }
  for (const style of ["built", "proposed", "person"]) assert.equal(lines.some((line) => line.startsWith(`classDef ${style} `)), true, `${style} is defined`);
  assert.deepEqual([...declared].filter((id) => !styled.has(id)), [], "every box has a style");
  assert.deepEqual([...styled.keys()].filter((id) => !declared.has(id)), [], "no style names a box that is not there");
  // The proposed boxes are the ones the page says are not built.
  assert.deepEqual([...styled].filter(([, style]) => style === "proposed").map(([id]) => id).sort(), ["lag", "open", "status", "summary"]);
});

test(".env.example lists the variables the harness reads, holds no value, and is committed while .env is not", async () => {
  const text = await readFile(path.join(root, ".env.example"), "utf8");
  const active = [...text.matchAll(/^([A-Z][A-Z0-9_]*)=(.*)$/gm)].map((match) => ({ name: match[1], value: match[2] }));
  const commented = [...text.matchAll(/^# ([A-Z][A-Z0-9_]*)=/gm)].map((match) => match[1]);

  // Nothing is filled in, so an unedited copy changes nothing and no secret can be committed here.
  assert.deepEqual(active.filter((entry) => entry.value !== ""), []);
  assert.deepEqual(active.map((entry) => entry.name).sort(), [
    "EMAIL_TO", "JIRA_API_TOKEN", "JIRA_BASE_URL", "JIRA_EMAIL", "JIRA_JQL", "KAFKA_SRE_MEMORY",
    "KAFKA_SRE_REPAIR_STATE", "KAFKA_SRE_VERIFIER_MAX_RETRIES", "KAFKA_SRE_VERIFIER_TIMEOUT_MS", "KAFKA_SRE_VERIFIER_URL",
    "LOCAL_LLM_ALLOW_REMOTE", "LOCAL_LLM_API_KEY", "LOCAL_LLM_BASE_URL", "LOCAL_LLM_MODEL", "LOCAL_LLM_SYSTEM_PROMPT",
    "SLACK_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL",
  ]);
  assert.deepEqual(commented.sort(), ["LOCAL_LLM_API", "SLACK_REFRESH_TOKEN"]);
  assert.equal(/xox[a-z]-|https?:\/\/[^\s]*[a-z0-9]{20,}|BEGIN [A-Z ]*KEY|[A-Za-z0-9_]{32,}/.test(text.replace(/GET \/v1\/models/g, "")), false, "nothing in it looks like a credential");

  // Every variable the harness itself reads from the environment is in it (the ones it names, or LOCAL_LLM_* by prefix).
  for (const name of ["SLACK_TOKEN", "SLACK_WEBHOOK_URL", "TEAMS_WEBHOOK_URL", "EMAIL_TO", "JIRA_BASE_URL", "JIRA_EMAIL", "JIRA_API_TOKEN", "JIRA_JQL", "KAFKA_SRE_MEMORY", "KAFKA_SRE_VERIFIER_URL", "KAFKA_SRE_VERIFIER_TIMEOUT_MS", "KAFKA_SRE_VERIFIER_MAX_RETRIES", "KAFKA_SRE_REPAIR_STATE", "LOCAL_LLM_BASE_URL", "LOCAL_LLM_MODEL", "LOCAL_LLM_API_KEY", "LOCAL_LLM_ALLOW_REMOTE", "LOCAL_LLM_SYSTEM_PROMPT"]) {
    assert.equal(text.includes(`${name}=`), true, name);
  }

  const ignored = (file) => spawnSync("git", ["check-ignore", "-q", file], { cwd: root });
  if (spawnSync("git", ["rev-parse", "--is-inside-work-tree"], { cwd: root }).status !== 0) return;
  assert.equal(ignored(".env.example").status, 1, ".env.example is committed");
  assert.equal(ignored(".env").status, 0, ".env is not");
});
