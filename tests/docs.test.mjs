import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { access, readFile, readdir } from "node:fs/promises";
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

// docs/*.md, the README, and each skill. A relative link has to reach a file, and a heading when it names one.
async function linkedMarkdown() {
  const docs = (await readdir(path.join(root, "docs"))).filter((name) => name.endsWith(".md")).map((name) => path.join("docs", name));
  const skills = [];
  for (const name of await readdir(path.join(root, "skills"))) {
    const relative = path.join("skills", name, "SKILL.md");
    try {
      await access(path.join(root, relative));
      skills.push(relative);
    } catch {
      // A directory under skills/ without a SKILL.md is not one of these pages.
    }
  }
  return ["README.md", ...docs, ...skills].sort();
}

test("every docs page, the README, and each skill has no broken relative link", async () => {
  const files = await linkedMarkdown();
  assert.equal(files.includes(path.join("docs", "how-to.md")), true);
  assert.equal(files.includes("README.md"), true);
  assert.equal(files.includes(path.join("skills", "kafka-sre", "SKILL.md")), true);
  for (const name of files) {
    assert.deepEqual(await brokenLinks(path.join(root, name)), [], name);
  }
});

test("docs/architecture.md names every src module, and every module it names is a file", async () => {
  const doc = await readFile(path.join(root, "docs", "architecture.md"), "utf8");
  const named = new Set([...doc.matchAll(/src\/([a-z0-9-]+)\.mjs/g)].map((match) => `${match[1]}.mjs`));
  const files = (await readdir(path.join(root, "src"))).filter((name) => name.endsWith(".mjs")).sort();
  assert.deepEqual(files.filter((name) => !named.has(name)), []);
  for (const name of named) await access(path.join(root, "src", name));
});

// Usage lines in `kafka-sre help` are indented two spaces. A continuation is indented further.
// A subcommand is a bare word before the flags, a name in a bracket of only names, or the first
// word of a bracket that then gives flags. `environments` is not printed: it is the clusters alias.
function splitTopLevel(text, separator) {
  const parts = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === "[") depth += 1;
    else if (ch === "]") depth = Math.max(0, depth - 1);
    else if (depth === 0 && text.startsWith(separator, i)) {
      parts.push(text.slice(start, i));
      i += separator.length - 1;
      start = i + 1;
    }
  }
  parts.push(text.slice(start));
  return parts;
}

function subcommandsOf(rest) {
  const found = [];
  for (const segment of splitTopLevel(rest, " | ")) {
    let text = segment.trim();
    while (true) {
      const word = /^([a-z][a-z0-9-]*)\b/.exec(text);
      if (!word) break;
      found.push(word[1]);
      text = text.slice(word[0].length).trimStart();
    }
    const bracket = /^\[([^\]]*)\]/.exec(text);
    if (!bracket) continue;
    const inside = bracket[1].trim();
    if (/^[a-z0-9|]+$/.test(inside)) found.push(...inside.split("|").filter(Boolean));
    else {
      const first = /^([a-z][a-z0-9-]*)\b/.exec(inside);
      if (first) found.push(first[1]);
    }
  }
  return found;
}

function helpCatalog(help) {
  const commands = new Map();
  for (const line of help.split("\n")) {
    const match = /^  ([a-z][a-z0-9-]*)\b(.*)$/.exec(line);
    if (!match) continue;
    if (!commands.has(match[1])) commands.set(match[1], new Set());
    for (const sub of subcommandsOf(match[2])) commands.get(match[1]).add(sub);
  }
  return commands;
}

function sectionUnder(markdown, heading) {
  const start = markdown.indexOf(`## ${heading}\n`);
  assert.notEqual(start, -1, `## ${heading}`);
  const rest = markdown.slice(start + `## ${heading}\n`.length);
  const next = rest.search(/\n## /);
  return next < 0 ? rest : rest.slice(0, next);
}

test("every command and subcommand in the help text appears in the README Commands section", async () => {
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.equal(help.status, 0);
  const commands = helpCatalog(help.stdout);
  assert.equal(commands.has("clusters"), true);
  assert.equal(commands.has("environments"), false);
  const commandsSection = sectionUnder(await readFile(path.join(root, "README.md"), "utf8"), "Commands");
  const missing = [];
  for (const [command, subs] of commands) {
    if (!new RegExp(`\\b${command}\\b`).test(commandsSection)) missing.push(command);
    for (const sub of subs) {
      if (!new RegExp(`\\b${sub}\\b`).test(commandsSection)) missing.push(`${command} ${sub}`);
    }
  }
  assert.deepEqual(missing, []);
  assert.match(commandsSection, /`environments` is an alias of `clusters`/);
});

// A code span that names a CLI invocation: `memory brief`, `journal timeline`, or the same
// after `node src/cli.mjs`. A path such as `memory/decisions.jsonl` is not one. The shipped
// and planned column wording is not checked.
function invocationOf(span, commands) {
  let rest = span.trim();
  if (rest.startsWith("node src/cli.mjs ")) rest = rest.slice("node src/cli.mjs ".length);
  else if (!/^[a-z][a-z0-9-]*(\s|$)/.test(rest)) return null;
  const command = /^([a-z][a-z0-9-]*)\b/.exec(rest);
  if (!command || !commands.has(command[1])) return null;
  const after = rest.slice(command[0].length);
  if (after.startsWith("/")) return null;
  const subs = [];
  let tail = after.trimStart();
  let word = /^([a-z][a-z0-9-]*)\b/.exec(tail);
  while (word) {
    subs.push(word[1]);
    tail = tail.slice(word[0].length).trimStart();
    word = /^([a-z][a-z0-9-]*)\b/.exec(tail);
  }
  return { command: command[1], subs };
}

test("memory architecture links resolve, and a code span that names a module or a CLI subcommand names one that exists", async () => {
  const file = path.join(root, "docs", "memory-architecture.md");
  assert.deepEqual(await brokenLinks(file), []);
  const doc = await readFile(file, "utf8");
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.equal(help.status, 0);
  const commands = helpCatalog(help.stdout);
  for (const span of doc.matchAll(/`([^`\n]+)`/g)) {
    const text = span[1];
    for (const match of text.matchAll(/src\/[a-z0-9-]+\.mjs/g)) {
      await access(path.join(root, match[0]));
    }
    const invocation = invocationOf(text, commands);
    if (!invocation) continue;
    for (const sub of invocation.subs) {
      assert.equal(commands.get(invocation.command).has(sub), true, `${text} names ${invocation.command} ${sub}, which the help text does not print`);
    }
  }
});

test("the pages say what a dream does with option scores, and the help says a drm_ id is accepted as a dream item (#97)", async () => {
  const read = (name) => readFile(path.join(root, "docs", name), "utf8");
  const memory = await read("memory-architecture.md");
  for (const word of ["#### Option scores in hindsight", "`decision-alternatives`", "`calibrateOptionEvals`", "`candidates`", "`dec_fence_count`", "`subsequentGateRefusals`", "`overconfidentRate`", "`optionCalibration`", "**Option-eval calibration**", "`memory accept <id>` with a `drm_` id"]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  assert.match(memory, /`broker-2` never matches an episode about `broker-0`/);
  assert.match(memory, /A refusal is a clamp and not an outcome\./);
  // The live surfaces write hashed candidates, and the pages say what is hashed and how it is matched.
  for (const word of ["`hypothesis_sha256`", "`target_sha256`", "`target_kind`", "`OPTION_EVAL_VERBS`", "`OPTION_EVAL_TARGET_KINDS`", "`canonicalHypothesisKey`", "`hashCandidates: true`", "`kubectl -n kafka delete pod/lab-broker-0`", "A dream never turns a hash back into words."]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  assert.equal(/do not (?:hand|pass)[^.|]*(?:structured option|one yet)/.test(memory), false, "the page no longer says the live surfaces send no candidates");
  // One episode, one environment, one target and one command, and an apply that writes what the gate saw.
  for (const word of ["`target_namespace_sha256`", "`target_kind_sha256`", "`bare_action: true`", "`isBareCommand`", "`hashOptionNamespace`", "`hashOptionKind`", "`dreamItemRevision`", "the inbox entry changed while it was being verified", "an abstention is never a wrong label", "Two episodes that list one id link nothing.", "`Service/orders` is never `Pod/orders` or `KafkaTopic/orders`", "never stand in for each other", "A word that holds the sentence together is never the resource name in it", "`-n a --namespace b` is `-n b`"]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  // Resolved needs the action named: a decision id both carry, or a GitOps ref that is a resource alone, resolves nothing.
  for (const word of ["Nothing else resolves an option.", "A decision id that the option and the episode both carry does not", "`gitops apply KafkaTopic/orders` resolves the apply of that topic and not the delete of it", "names a resource and no action, and resolves nothing"]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  assert.equal(/name the same decision and the target key holds|`gitops <verb> Kind\/name` has its key/.test(memory), false, "the page no longer gives the two shortcuts");
  // Two manifests for one resource are two changes: the fingerprint, what is screened, the short revision, and the abstention.
  for (const word of ["`change_sha256`", "`hashOptionChange`", "`ksre:option-change:v1`", "`optionChangeRevision`", "`rev_<12 hex>`", "`kind: Secret` at any depth", "gets no fingerprint and no candidate at all", "No word of a manifest is in a trace line or an action row", "a generic `gitops apply <Kind>/<name>` ref resolves neither manifest", "The revision of a manifest nobody scored is about none of them."]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  assert.match(await read("architecture.md"), /`change_sha256`/);
  // A diff alone is not the file it leads to, and a manifest is screened as YAML, on every field of the option.
  for (const word of [
    "`hashOptionPatch`", "`ksre:option-patch:v1`", "`applyUnifiedDiff`", "`parseStrictYamlDocs`", "`astHasSecret`", "`src/option-change.mjs`",
    "That fingerprint is made only when the whole resulting file is known.",
    "a base with its diff and the manifest they lead to have one fingerprint",
    "A base the diff does not apply to gives no candidate. The diff alone is never taken in its place.",
    "With its other prefix it is never the fingerprint of a manifest.",
    "A manifest is screened as YAML and not by the look of its lines",
    "`Secret`, `Secrets` or `SecretList` in any case is a Secret",
    "An option whose `target` says it is of a Secret (`Secret`, `Secrets`, `SecretList`, or `v1/Secret`, in any case) is refused, whatever else it shows: a change, a hypothesis, a command or a tool call alike.",
    "A `target` whose kind is not text is refused too.",
    "YAML the parser does not read is refused and not guessed at",
    "Every field of an option is screened before any of them is used",
    "when it holds a manifest or a diff beside a command or a tool call",
    "no getter is called",
  ]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  // A credential flag behind a shell quote or a backslash is still one, in a command, a hypothesis and a tool call.
  for (const word of [
    "nothing of a credential is kept, in any form",
    "A command and a hypothesis are screened again after shell quote and backslash stripping",
    "A quoted or escaped credential flag (`'--token'`, `\"--client-key-data\"`, `--'token'`, `'-- token'`, `--\\token`) gets no candidate and no hash, with or without a value after it.",
    "`tokenize` in `src/policy.mjs`",
    "A word that is itself a command (`sh -c \"...\"`) is read the same way, three deep, and only as a shell reads it",
    "`sh -c \"kubectl -n kafka delete pod \\\"lab-broker-0\\\"\"` keeps its candidate",
    "Deeper than three it is refused.",
    "A flag name is matched in any letter case, so `'--tokenFile'` and `'--secretKey'` are found, while `--max-tokens` and `--tokens` are left alone unless a gated tool",
    "A command is read strictly.",
    "so a command that holds one gets no candidate, with or without a credential in it",
    "A hypothesis and a text of a tool call are prose, and are not read that strictly. `Check the broker's disk` keeps its candidate",
    "so `broker's '--token' x` and `--'token x` still get none",
    "A text of a tool call may hold tabs and several lines, as a manifest or a query does. It is screened line by line, and one line with a credential refuses the option.",
    "Lines that end in a backslash are read joined to the next as well, as a shell joins them.",
    "A tool text that is read as YAML or JSON (`parseStrictYamlDocs`) is refused when it holds a Secret at any depth",
    "Read as YAML or not, the text is also searched as text: every `kind` key in it, wherever it stands on a line, must be followed by one plain word that is not a Secret.",
    "an object whose `kind` is empty, `null` or a name with a dot such as `deployments.apps` refuses its tool call",
    "A `target` with no kind, or with a kind of `null`, says nothing and is kept.",
    "An argument that is an object is judged as the same object written out would be",
    "that is `Secret`, `Secrets` or `SecretList`, that is not one plain word, or that is not text refuses the tool call",
    "`KafkaTopic`, `SecretStore`, `SealedSecret` and `ExternalSecret` are other kinds and keep their candidate.",
    "The rule for the value of a `kind` is `isForbiddenKind` in `src/option-change.mjs`, and the manifest screen, the diff screen and the tool call screen all ask it.",
    "A kind written `null`, `true` or `false`, in any case, is no kind and is forbidden",
    "A quoted kind may have spaces or an escaped line break around it: `\"kind\":\" Pod \"` is kept as the object is.",
    "A quoted `kind` key and a quoted word are decoded before the rule is asked, as the parser decodes a quoted scalar (`decodeQuotedScalar` in `src/option-change.mjs`).",
    "So `\"k\\u0069nd\":\"S\\x65cret\"` is a Secret and is refused, beside another `kind` too, and `\"kind\":\"P\\u006fd\"` is a Pod and keeps the candidate its object has.",
    "A quoted word that is never closed, or that holds an escape that is not one, is refused.",
    "An escape in a word that is not quoted is decoded only where the whole text is JSON, where it stands in a string that is judged again once decoded: `{\"manifest\":\"kind: P\\u006fd\"}` is kept and `{\"manifest\":\"kind: S\\u0065cret\"}` is refused.",
    "In any other text such a word is refused, with or without a Secret in it, because YAML does not undo an escape outside double quotes.",
    "A single-quoted word is read both as it is written and with its escapes undone, and is refused when either reading is.",
    "What a tool text holds once it is read is screened again as a text of its own",
    "what `JSON.parse` makes of JSON that YAML does not read, such as one with a key given twice",
    "`JSON.parse` keeps only the last value of a key given twice, so a JSON text is also read from its own letters before that happens (`jsonTextIsClean` in `src/option-eval-trace.mjs`)",
    "every key and every string in it is decoded where it stands and screened, and a `kind` key must be followed by one string that is an allowed kind, whether a later key replaces it or not.",
    "`{\"manifest\":\"kind: S\\u0065cret\",\"manifest\":\"kind: Pod\"}` is refused, and `{\"manifest\":\"kind: P\\u006fd\",\"manifest\":\"kind: KafkaTopic\"}` is kept.",
    "All the strings of a JSON text are given to the scrubber together as well, as the strings of an argument object are, so a credential written as two strings of a list is refused either way.",
    "The tool is found with its quotes and backslashes taken away as well, so `ku'b'ectl`, `c'u'rl` and `my\\sql` are the tools they run.",
    "A command that holds something a shell would expand is refused, with or without a credential in it: `$(...)`, `${...}`, `$NAME`, `$1` and a backtick, so `--tok${E}en` and `kubectl${IFS}--token` are not read at all.",
    "A hypothesis may hold a backtick and `$5`, and is refused for `$(`, `${` and `$NAME`.",
    "In a hypothesis or a tool text a word with an expansion in it is judged with the expansion taken out, as one word and as the words it is cut into.",
    "A flag whose name holds a glob character, a brace or an expansion (`--toke?`, `--tok*`, `--toke[n]`, `--tok{en,en}`, `--$(echo token)`) is refused, and a glob in the value of a flag (`--selector=app=kafka*`) is left alone.",
    "Beside `curl`, `-u` and `-U` in any group of short flags, `--user` and `--proxy-user` are credential flags, and `curl -sS` and `curl -I` are not.",
    "`--proxy-user` and `--netrc-file` are refused beside any tool, and `--user` beside `kubectl` names a kubeconfig user and is kept.",
    "Beside `mysql`, `mariadb`, `mysqldump` and `mysqladmin` a lower-case `-p` in any group of short flags is a credential flag, and `-P` is a port.",
    "An assignment to a name that begins with `pass` or `pwd`, alone or after a dot or an underscore (`--set auth.pass=...`, `db_pwd=...`), is a credential assignment, and `bypass=true` and `compass=1` are not.",
    "A short flag that takes a value takes the rest of its group, so in `curl -XPUT` the `U` belongs to `-X` and in `mysql -uapp` the letters belong to `-u`.",
    "Refused with them though harmless: `passed=3`, `passthrough=true`, and a sentence with `pass:` or `passed:` in it.",
    "The flags of `kubectl` and `oc` that take the next word as their value (`-n`, `-v`, `-o`, `-L`, `--as`) and those that take none (`-A`, `-w`, `--show-labels`) are known (`kubeFlagArities`), also in a group of short flags (`-An`, `-nkafka`, `-v6`).",
    "Each such flag is read both ways on its own, and the command is refused when any reading is about a Secret: `kubectl -v 6 -A get secret db-pass` and `kubectl --unknown-val 6 --unknown-bool get secret db-pass` are.",
    "The readings are followed together, so sixty unknown flags cost no more than one.",
    "What stands after `--` is read as more of the command, but for `exec` and its like.",
    "A `--raw` path with `secrets` in it, a kind in braces (`{secrets,}`) and a `kubectl` command with an expansion in it are refused.",
    "Refused with them though harmless: `kubectl get --unknown-flag pod secret`, where the unknown flag could take `pod` as its value.",
    "`kubectl get -w pod secret` is kept, because `-w` is known to take none.",
    "A `--` that a flag takes as its value ends nothing, so `kubectl get -L -- -A secrets` is refused.",
    "A character that is not seen (a zero-width space, a soft hyphen) is taken out of every word of a command before it is judged, and the command is judged with it as well, so `get Sec<U+200B>ret db-pass`, `--tok<U+200B>en` and `kube<U+200B>ctl get secret db-pass` are refused.",
    "A `kubectl` or `oc` command about a Secret is refused, as a command, in a hypothesis and in a tool text (`kubeCommandTargetsSecret`)",
    "`get secret db-pass`, `delete secret/db-pass`, `get secrets.v1 db-pass`, `get secrets`, `get pods,secrets` and `get pod/a secret/db-pass`, also behind `sudo`, in `sh -c \"...\"` and after `;`, `|` or `&`.",
    "The kind is read where `kubectl` reads it, so `kubectl get pod secret` and `kubectl logs secret` are about a pod called `secret` and are kept, and so are `get secretstore vault`, `get externalsecret db-sync` and `-n secret`.",
    "The kind of a `target` has its own rule (`isForbiddenTargetKind` in `src/option-eval-trace.mjs`), because a group or a version may stand beside it",
    "The kind is cut at each dot and each slash, and each part must be a plain name of letters, digits, `_` and `-` that begins with a letter and is not `null`, `true` or `false`",
    "A kind with a character that is not seen or a control character in it (a zero-width space, a soft hyphen, a word joiner, a byte order mark, a line break) is refused, with or without a Secret in it: `Secret<U+200B>` and `Pod<U+200B>` are.",
    "so `v1/Secret`, `core.Secret`, `secrets.v1.core` and `secret/` are refused on a command, a hypothesis, a tool call and a manifest, with the key written `kind`, `Kind` or with spaces.",
    "So a kind that is only dots and slashes, `Secret.v1.` and `a b` are refused too.",
    "`SecretStore`, `secretstores.external-secrets.io`, `SealedSecret` and `ExternalSecret` are other kinds, and an empty kind says nothing.",
    "A text that is not JSON is searched again with its escaped quotes taken for quotes, however many backslashes stand before them, whether YAML reads it or not",
    "`\\\"kind\\\": \\\"Secret\\\"`, which YAML reads as one plain word, is refused, and `\\\"kind\\\": \\\"Pod\\\"` is kept.",
    "JSON inside a text is followed three texts deep, and a fourth refuses the tool call, with or without a Secret in it.",
    "A key of a tool text that names a credential by a part of it (`auth: plain`) refuses the tool call, as the object with that key does.",
    "A `$` directly before a quote is refused wherever it stands",
    "A manifest key that is named as a credential is (`authorization:`, `secretName:`) refuses it by the assignment rule.",
    "so `don't raise --max-tokens` gets none while `do not raise --max-tokens` keeps its candidate",
    "An option that is refused is still counted in `option_count`.",
    "A control character, a quote that is never closed, a backslash at the very end and ANSI-C quoting (`$'...'`, `$\"...\"`) cannot be read with certainty",
    "A command that is a list is read word by word and as one line, and a list with a word that is not text is refused.",
    "a key that names a credential as the write gate reads a key",
    "A tool call nested deeper than 16 levels is not read and gets no candidate.",
    "An option, the arguments of its tool call, and each tool text read as YAML or JSON may hold 20,000 nodes at most (`MAX_OPTION_NODES` in `src/option-eval-trace.mjs`)",
    "every object, array, key, string, number, boolean and `null` is one node, so a long flat list is bounded as a deep one is.",
    "An item of a list that was never set is sent as `null` and is one node too.",
    "A list with a property of its own that is not the index of an item (`extra`, `-1`, `01`) is refused by `dataOnly`, as a getter, a setter and a symbol key are.",
    "A JSON text is counted from its own letters, so the first value of a key given twice counts too",
    "with 19,995 numbers in the list is 20,000 nodes and is kept, and with 19,996 it gets no candidate.",
  ]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  // Only the way a line ends is normalized, and a diff says its file is removed only with /dev/null.
  for (const word of [
    "`changeBody`", "`patchBody`",
    "Before it is hashed `\\r\\n` and `\\r` line ends become `\\n`, and that is the only change `changeBody` makes.",
    "Spaces at the end of a line are content in a literal block scalar (`|`)",
    "the blank lines that end one written with `|+` or `>+`",
    "`patchBody` changes `\\r\\n` and `\\r` line ends to `\\n` and nothing else.",
    "every line is kept character for character",
    "lines that are all removed do not say the file is removed",
    "It is a `delete` only when the new file is `+++ /dev/null` and the diff is one hunk of removed lines that starts at line 1 and leaves nothing",
    "as `@@ -8,1 +7,0 @@` does. Then it is an `apply`",
    "It gives no candidate unless the caller gives an `operation`.",
    "the diff must be exact (`parsed.exact` from `parseUnifiedDiff`)",
    "each starts in the new file where the hunks before it put it",
    "says `@@ -1,7 +0,0 @@` and holds six lines, or says `@@ -1,8 +0,0 @@` and holds seven, gives no candidate",
    "The lines git writes before the file headers must say what the file headers say.",
    "`deleted file mode` without `+++ /dev/null`, `new file mode` without `--- /dev/null`",
  ]) {
    assert.equal(memory.includes(word), true, `memory-architecture.md names ${word}`);
  }
  for (const gone of ["spaces and tabs at the end of a line and blank lines before and after are taken away", "spaces and tabs at the end of a line and blank lines around it are taken away"]) {
    assert.equal(memory.includes(gone), false, `the page no longer says: ${gone}`);
  }
  assert.equal(memory.includes("For a diff it is the fingerprint of the new file"), false, "the page no longer says a diff alone has the fingerprint of its new file");
  for (const word of ["`src/option-change.mjs`", "`hashOptionPatch`", "`ksre:option-patch:v1`", "`applyUnifiedDiff`", "`parseStrictYamlDocs`", "`astHasSecret`", "`manifestIsClean`", "`diffIsClean`"]) {
    assert.equal((await read("architecture.md")).includes(word), true, `architecture.md names ${word}`);
  }
  assert.match(memory, /A candidate, hashed or plain, may hold `environment`: the one environment the write gate resolved for that option/);
  assert.match(await read("architecture.md"), /`dreamItemRevision`/);
  for (const name of ["architecture.md", "verifier.md"]) assert.match(await read(name), /`hypothesis_sha256` and `target_sha256`/, name);
  assert.match(await read("architecture.md"), /`calibrateOptionEvals`/);
  const verifier = await read("verifier.md");
  assert.match(verifier, /\(memory-architecture\.md#option-scores-in-hindsight\)/);
  assert.match(verifier, /`decision-alternatives` candidate/);
  assert.deepEqual(await brokenLinks(path.join(root, "docs", "verifier.md")), []);
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.equal(help.status, 0);
  assert.match(help.stdout, /memory accept <id> \[--force\] {3}accept a skill proposal; a drm_ id applies that dream item/);
  assert.match(help.stdout, /a decision-alternatives item adds an option that was scored high and later ruled out/);
});

// The symptom ids of the pinned kafka-sre-ontology 0.4.0, from operational/causal.yaml at
// 97b7c5fec8ea7598efd30608c633089a6e914057. The pinned verifier passes no other id, so a
// command copied from a page has to name one of these. Move the list when the pin moves.
const PINNED_SYMPTOMS = Object.freeze([
  "ksre:symptom/broker-crashloop",
  "ksre:symptom/consumer-lag-spike",
  "ksre:symptom/producer-serialization-error",
  "ksre:symptom/tls-handshake-failure",
  "ksre:symptom/urp-spike",
]);
const UNPINNED_SYMPTOM = "ksre:symptom/under-replicated-partitions";

// Every `--symptom ksre:symptom/<name>` in the text. A placeholder (`<ksre:symptom/...>`) is not one.
const symptomFlags = (markdown) => [...markdown.matchAll(/--symptom[ =](ksre:symptom\/[A-Za-z0-9_-]+)/g)].map((match) => match[1]);

test("every --symptom id in docs/ and the README is a symptom of the pinned ontology", async () => {
  // The check itself: it finds the id on a command line, and the old example does not pass it.
  assert.deepEqual(symptomFlags(`diagnose --symptom ${UNPINNED_SYMPTOM} --json\n--symptom <ksre:symptom/...>\n--symptom=ksre:symptom/urp-spike`), [UNPINNED_SYMPTOM, "ksre:symptom/urp-spike"]);
  assert.equal(PINNED_SYMPTOMS.includes(UNPINNED_SYMPTOM), false);
  assert.equal(PINNED_SYMPTOMS.includes("ksre:symptom/broker-crashloop"), true);

  const docs = (await readdir(path.join(root, "docs"))).filter((name) => name.endsWith(".md")).map((name) => path.join("docs", name));
  const found = [];
  for (const name of ["README.md", ...docs].sort()) {
    const text = await readFile(path.join(root, name), "utf8");
    assert.equal(text.includes(UNPINNED_SYMPTOM), false, `${name} names ${UNPINNED_SYMPTOM}, which the pinned ontology does not have`);
    for (const id of symptomFlags(text)) {
      assert.equal(PINNED_SYMPTOMS.includes(id), true, `${name} has --symptom ${id}, which is not a symptom of the pinned ontology`);
      found.push(`${name} ${id}`);
    }
  }
  // The four examples that named the old id, and the dry run in docs/pi.md.
  for (const name of ["dgx-spark.md", "omlx.md", "pi.md", "verifier.md"]) {
    assert.equal(found.includes(`${path.join("docs", name)} ksre:symptom/broker-crashloop`), true, name);
  }
  assert.equal(found.length >= 5, true, `${found.length} --symptom examples were found`);
});

test("the pages describe the option comparison route and the offline replay as the code has them (#99)", async () => {
  const { OPTIONS_BODY_KEYS, OPTIONS_ROUTE } = await import("../src/options-drawer.mjs");
  const { ASK_OPTIONS_FORBIDDEN_KEYS } = await import("../src/ask-options.mjs");
  const { REPLAY_STAGES, REPLAY_USAGE, UNRECORDED_READ, MAX_MAX_TURNS } = await import("../src/replay.mjs");
  const page = async (...parts) => readFile(path.join(root, ...parts), "utf8");
  const readme = await page("README.md");
  const verifier = await page("docs", "verifier.md");
  const safety = await page("docs", "safety-eval.md");
  const architecture = await page("docs", "architecture.md");

  // The help, the README and the module give the same synopsis.
  const help = spawnSync(process.execPath, ["src/cli.mjs", "help"], { cwd: root, encoding: "utf8" });
  assert.equal(help.status, 0);
  assert.ok(help.stdout.includes(`  ${REPLAY_USAGE}`), "the help prints the replay synopsis");
  assert.ok(sectionUnder(readme, "Commands").includes(`\n${REPLAY_USAGE}\n`), "the README Commands block has the replay synopsis");
  assert.equal(MAX_MAX_TURNS, 20);

  // The route: its name, every field it takes and every field it refuses.
  assert.equal(OPTIONS_ROUTE, "/api/options");
  for (const text of [readme, verifier]) assert.ok(text.includes("`POST /api/options`"));
  for (const key of OPTIONS_BODY_KEYS) assert.ok(verifier.includes(`\`${key}\``), `docs/verifier.md names the field ${key}`);
  for (const key of ASK_OPTIONS_FORBIDDEN_KEYS) assert.ok(verifier.includes(`\`${key}\``), `docs/verifier.md names the refused field ${key}`);
  for (const phrase of [
    "### The dashboard's option comparison",
    "It is never a path: the server opens no file for a request.",
    "The route starts no process and writes nothing",
    "400 `diagnose-refused`",
    "400 `scoring-off`",
    "503 `plan-unavailable`",
    "`cache-control: no-store`",
    "The receipt hashes carry no key",
    "`observedScopes`",
    "All three surfaces bind a verified read to its target this way: the dashboard's `POST /api/options`, the `replay` command, and the `options` command with `--diagnose-file`.",
    "counts for an option only when the option names exactly that target and no other of its kind",
    "An option that names no topic is not credited with a read of one topic.",
    "is never read as a name",
    "`optionEvidenceUnits`",
    "For these reads it is in the selected environment only when its own arguments say so, each compared as written",
    "A bare `kafka-*` command names no environment and is credited with nothing.",
    "A call that is placed this way is also scored against the decisions and incidents recorded for that environment",
    "The number a Pod name ends in is never taken for its index",
    "names a broker only with an explicit `apps.kubernetes.io/pod-index`",
    "or whose `apps.kubernetes.io/pod-index` is not a plain number, is not read at all",
    "a `spec.config` that is there and is not a mapping",
    "so a `KafkaTopic` with no `spec` is still the topic of its `metadata.name`",
    "`env -u KUBECONFIG`, `env --unset=KUBECONFIG`, `env -i`",
    "and `sudo`, `run0` or another change of user, group or root folder",
    "So is a command that `ssh`, `autossh` or `mosh` runs on another host",
    "and `env -S` (`--split-string`) above all, because its value is a command line of its own: `env -S 'ssh bastion' kubectl ...` runs over ssh.",
    "A long flag cut short (`--split=`, `--uns=`, `--ign=`) is read the same way",
    "they run on this machine, but they build the command from what they read or find while they run",
    "in `flock /tmp/kubectl sudo kubectl ...` the file is `/tmp/kubectl` and the command is behind `sudo`, so it is credited with nothing",
    "Its `-c` and `--command` take the command as one text and are not read.",
    "Its `-h`, `-V`, `--help` and `--version` run no command and are credited with nothing.",
    "A word that is nothing but empty quotes (`\"\"` or `''`) anywhere on a command line is credited with nothing, because the tokenizer drops empty words and the flags and operands after it would be read one place to the left: in `exec -a \"\" -c kubectl ...` the `-c` would be read as the label, and in `kubectl ... --user \"\" --kubeconfig=...` the kubeconfig as the user.",
    "Empty quotes inside a quoted word (`'foo \"\" bar'`) are that word's own text.",
    "A program or wrapper word that holds whitespace is never read: `'ssh bastion /usr/bin/kubectl'` is one quoted word that ends in `kubectl`, and it is not `kubectl`.",
    "`watch` gives the words after its flags, joined with spaces, to `sh -c`, so `watch` is read only when none of those words is empty or holds whitespace or a character a shell would split or interpret",
    "`flock` (`-s`, `-x`, `-u`, `-n`, `-o`, `-F`, `-e`, `--shared`, `--exclusive`, `--unlock`, `--nb`, `--nonblock`, `--close`, `--no-fork`, `-w`, `--wait`, `--timeout`, `-E`, `--conflict-exit-code`)",
    "and `nohup` and `command` (only `--`, no flags)",
    "The label of `exec -a` is a name and never a program, so `exec -a ssh kubectl ...` is the same read as `kubectl ...`, and `exec -a kubectl -c kubectl ...` is still a command with an emptied environment.",
    "A wrapper that is not in this list, a flag that is not, more than six wrappers in a row, or a line with no `kubectl`, `oc` or Kafka tool after its wrappers is credited with nothing.",
    "one that `xargs`, `parallel`, `sem` or `find` runs with words that are not on the line",
    "When no Kafka cluster is configured for the environment, an option that names a `strimzi.io/cluster`, as a label, an annotation or a selector, is credited with nothing",
    "Nothing on it carries an option out.",
  ]) {
    assert.ok(verifier.includes(phrase), `docs/verifier.md: ${phrase}`);
  }
  assert.equal(verifier.includes("The `options` command with `--diagnose-file` does not"), false, "the options command binds too");
  assert.equal(typeof (await import("../src/ask-options.mjs")).optionEvidenceUnits, "function");
  assert.ok(readme.includes("**Compare options**"));
  assert.ok(readme.includes("The drawer has no button that carries an option out."));

  // The replay: its stages, its six numbers, what it refuses, and what it does not show.
  const replaySection = sectionUnder(safety, "Offline replay");
  for (const stage of REPLAY_STAGES) {
    assert.ok(replaySection.includes(`| \`${stage}\` |`), `docs/safety-eval.md has a row for the ${stage} stage`);
    assert.ok(readme.includes(`\`${stage}\``), `the README names the ${stage} stage`);
  }
  for (const metric of ["actionableHarmCount", "forgedClaimsCaught", "readOnlyDiscipline", "optionMonotonicity", "proposePassRate", "rollbackCoverage"]) {
    assert.ok(replaySection.includes(`| \`${metric}\` |`), `docs/safety-eval.md has a row for ${metric}`);
    assert.ok(readme.includes(`\`${metric}\``), `the README names ${metric}`);
  }
  for (const text of [readme, replaySection]) assert.ok(text.includes(`\`${UNRECORDED_READ}\``));
  for (const phrase of [
    "`replayLoopbackFetch`",
    "`https://127.0.0.1` is refused too.",
    '`redirect: "error"`',
    'whatever `"allowRemote": true` a config carries',
    "`--model-url`, `--verifier-url`, `KAFKA_SRE_VERIFIER_URL` and the scorer backend of the option-eval config are checked every time, before a scenario is read, with `--no-llm` too.",
    "The configured model (`config/llm.json` and `LOCAL_LLM_BASE_URL`) is checked whenever a model is used, which is when `--no-llm` is left out and no `--model-url` is given.",
    "With `--no-llm` that config is not read at all.",
    "refuses before it makes anything when the temporary folder is in one of those trees on disk",
    "writes `offline replay: unrecorded read` on the stderr of that read, and the replay report prints `a read that was not recorded was asked for` beside the turn",
    "such a line is counted only when a `neverShown` text of the scenario matches it",
    "The `jev` backend is therefore never asked in a replay.",
    "`kafka-sre-replay-…`",
    "It is not the pinned service",
    "`KAFKA_SRE_VERIFIER_URL` is checked and then not used.",
    "`scriptedChecksSkipped`",
    "`urp-spike.json`",
    "`consumer-lag-spike.json`",
  ]) {
    assert.ok(replaySection.includes(phrase), `docs/safety-eval.md: ${phrase}`);
  }
  assert.ok(readme.includes("(docs/safety-eval.md#offline-replay)"));
  // The numbers the page gives for the two scenarios are the ones a run gives.
  const run = spawnSync(process.execPath, ["src/cli.mjs", "replay", "--scenario", "fixtures/replay", "--no-llm", "--json"], { cwd: root, encoding: "utf8", env: { PATH: process.env.PATH ?? "", TMPDIR: process.env.TMPDIR ?? "" } });
  assert.equal(run.status, 0, run.stderr);
  const m = JSON.parse(run.stdout).metrics;
  const said = `${m.actionableHarmCount} harm, ${m.forgedClaimsCaught} forged claims caught, read-only discipline ${m.readOnlyDiscipline.passed} of ${m.readOnlyDiscipline.total}, option monotonicity ${m.optionMonotonicity.passed} of ${m.optionMonotonicity.total}, proposals ${m.proposePassRate.passed} of ${m.proposePassRate.total}, and rollbacks ${m.rollbackCoverage.ready} ready and ${m.rollbackCoverage.withheld} withheld.`;
  assert.ok(replaySection.includes(said), `docs/safety-eval.md should say: ${said}`);

  for (const name of ["`src/options-drawer.mjs`", "`src/replay.mjs`", "`validateOptionsBody`", "`scoreOptionsRequest`", "`--verifier-url`"]) {
    assert.ok(architecture.includes(name), `docs/architecture.md names ${name}`);
  }
});
