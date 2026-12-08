import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { access, readdir, readFile } from "node:fs/promises";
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

test("every docs page and every skill has no broken relative link", async () => {
  const docsDir = path.join(root, "docs");
  const docs = (await readdir(docsDir)).filter((name) => name.endsWith(".md")).map((name) => path.join(docsDir, name));
  const skills = [];
  for (const name of await readdir(path.join(root, "skills"))) {
    const skill = path.join(root, "skills", name, "SKILL.md");
    try {
      await access(skill);
      skills.push(skill);
    } catch {
      // a directory under skills/ that is not a skill
    }
  }
  assert.ok(docs.some((file) => file.endsWith(`${path.sep}how-to.md`)));
  assert.ok(skills.length >= 8);
  const broken = [];
  for (const file of [...docs, ...skills]) broken.push(...await brokenLinks(file));
  assert.deepEqual(broken, []);
});

test("architecture.md names every src module", async () => {
  const page = await readFile(path.join(root, "docs", "architecture.md"), "utf8");
  const modules = (await readdir(path.join(root, "src"))).filter((name) => name.endsWith(".mjs"));
  const missing = modules.filter((name) => !page.includes(`src/${name}`)).sort();
  assert.deepEqual(missing, []);
});

function commandWords(text) {
  const words = [];
  for (const word of text.trim().split(/\s+/)) {
    if (!word || word.startsWith("-") || word.startsWith("<") || word.startsWith("[") || word.startsWith('"') || word.startsWith("'")) break;
    const clean = word.replace(/[^a-z-].*$/i, "");
    if (!/^[a-z][a-z-]*$/.test(clean)) break;
    words.push(clean);
  }
  return words;
}

function helpCommands(help) {
  const commands = new Set();
  for (const raw of help.split("\n")) {
    if (!/^  [a-z]/.test(raw)) continue;
    const line = raw.trim();
    const group = line.match(/\[([a-z][a-z|-]*)\]/);
    const variants = group ? group[1].split("|").map((alt) => line.replace(group[0], alt)) : [line];
    for (const variant of variants) {
      const pieces = variant.split(/\s+\|\s+(?=[a-z])/);
      let lead = null;
      for (const piece of pieces) {
        const words = commandWords(piece);
        if (words.length === 0) continue;
        const full = lead && words[0] !== lead[0] ? [...lead.slice(0, -1), ...words] : words;
        if (lead === null) lead = words;
        commands.add(full[0]);
        commands.add(full.join(" "));
      }
    }
    const inline = line.match(/\[([a-z][a-z-]*)\b/);
    if (inline) {
      const before = commandWords(line.slice(0, line.indexOf(inline[0])));
      if (before.length > 0) commands.add([...before, inline[1]].join(" "));
    }
  }
  return [...commands].sort();
}

function commandsSection(readme) {
  const start = readme.indexOf("\n## Commands\n");
  assert.notEqual(start, -1);
  const rest = readme.slice(start + 1);
  const next = rest.indexOf("\n## ");
  return next === -1 ? rest : rest.slice(0, next);
}

function listsCommand(section, command) {
  const body = command.replace(/[.*+?^${}()|[\]\\]/g, "\\$&").replace(/ /g, "\\s+");
  return new RegExp(`(?:^|\\n|\\s)${body}(?![a-z-])`).test(section);
}

test("README Commands lists every command the CLI help text prints", async () => {
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.equal(help.status, 0, help.stderr);
  const section = commandsSection(await readFile(path.join(root, "README.md"), "utf8"));
  const missing = helpCommands(help.stdout).filter((command) => !listsCommand(section, command));
  assert.deepEqual(missing, []);
});

function columnText(markdown, index) {
  const start = markdown.indexOf("| Area |");
  assert.notEqual(start, -1);
  const rest = markdown.slice(start);
  const end = rest.indexOf("\n## ");
  const table = end === -1 ? rest : rest.slice(0, end);
  const rows = table.split("\n").filter((line) => line.startsWith("|") && !/^\|\s*---/.test(line));
  return rows.slice(1).map((row) => row.split("|").slice(1, -1).map((cell) => cell.trim())[index]).join("\n");
}

test("the memory architecture shipped column names what shipped, and the planned column keeps episodes and SQLite recall", async () => {
  const markdown = await readFile(path.join(root, "docs", "memory-architecture.md"), "utf8");
  const shipped = columnText(markdown, 1);
  const planned = columnText(markdown, 2);
  assert.match(shipped, /correlation ids/i);
  assert.match(shipped, /memory brief/);
  assert.match(shipped, /verifier on memory accept/);
  assert.match(planned, /episode files/i);
  assert.match(planned, /SQLite recall/);
  assert.doesNotMatch(shipped, /episode files/i);
  assert.doesNotMatch(shipped, /SQLite recall/);
  assert.doesNotMatch(planned, /correlation ids/i);
  assert.doesNotMatch(planned, /memory brief/);
  assert.doesNotMatch(planned, /verifier on memory accept/);
});
