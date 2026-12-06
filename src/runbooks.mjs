import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { classifyShell } from "./policy.mjs";
import { findingsFrom } from "./report.mjs";

// A runbook is a short markdown procedure for one kind of finding: how to
// confirm it with commands that only read, how to decide what it means, what the
// operator would change (which the harness never runs), and what to record.
// Real ones hold an organisation's names and links, so they live in runbooks/,
// which is not committed. The repository ships generic examples in
// examples/runbooks/. This file reads either, and holds the format to its rules.
//
//   # Title
//
//   Applies to: `<pattern>`        which finding lines it is for (case-insensitive;
//                                  the same pattern works as a loop's "match")
//   Shown as: finding | gap        a finding, or a gap under "Not checked"
//   Example: `<a line it matches>`
//
//   ## Sign / ## Check / ## Decide / ## Change (operator only) / ## Record / ## Not checked

export const SECTIONS = ["Sign", "Check", "Decide", "Change (operator only)", "Record", "Not checked"];
const CLI_SUBCOMMANDS = new Set(["environments", "health", "connect", "gate", "loops", "memory", "triage", "runbooks"]);
const MAX_PATTERN = 200;

function commandsIn(section) {
  const commands = [];
  for (const block of String(section ?? "").matchAll(/```bash\n([\s\S]*?)```/g)) {
    for (const line of block[1].split("\n")) {
      const text = line.trim();
      if (text && !text.startsWith("#")) commands.push(text);
    }
  }
  return commands;
}

// What a command in a runbook is: a read the gate lets through, a change it
// holds or refuses, a command of this CLI, or something it does not recognise.
function kindOf(command) {
  const head = command.split(/\s+/, 1)[0];
  if (head === "node") {
    const match = /^node src\/cli\.mjs (\S+)/.exec(command);
    return match && CLI_SUBCOMMANDS.has(match[1]) ? "cli" : "unknown";
  }
  if (/^(kubectl|oc|helm|kafka-[\w.-]+)$/.test(head)) return classifyShell(command).kind;
  return "unknown";
}

// A runbook, read: its parts, and every way it breaks the format. `problems` is
// empty for a runbook that is fit to publish or to follow.
export function parseRunbook(markdown) {
  const problems = [];
  // One leading front matter block (the verifier reads it) is not part of the
  // runbook. Its lines are blanked, not removed, so positions stay the file's.
  let text = String(markdown ?? "");
  const rows = text.split("\n");
  // A CRLF file leaves a "\r" at the end of each row.
  const bare = (row) => (row.endsWith("\r") ? row.slice(0, -1) : row);
  if (bare(rows[0]) === "---") {
    const close = rows.findIndex((row, index) => index > 0 && bare(row) === "---");
    if (close === -1) problems.push("The front matter opens with '---' but never closes with a line of '---'.");
    else text = [...rows.slice(0, close + 1).map(() => ""), ...rows.slice(close + 1)].join("\n");
  }
  const title = /^# (.+)$/m.exec(text)?.[1]?.trim() ?? "";
  if (!title) problems.push("It needs a title: a first line starting with '# '.");

  const head = text.split(/^## /m)[0];
  const appliesTo = /^Applies to: `(.+)`\s*$/m.exec(head)?.[1] ?? "";
  const shownAs = /^Shown as: (finding|gap)\s*$/m.exec(head)?.[1] ?? "";
  const example = /^Example: `(.+)`\s*$/m.exec(head)?.[1] ?? "";
  if (!appliesTo) problems.push("It needs a line 'Applies to: `pattern`'.");
  if (!shownAs) problems.push("It needs a line 'Shown as: finding' or 'Shown as: gap'.");
  if (!example) problems.push("It needs a line 'Example: `a line the pattern matches`'.");

  let pattern = null;
  if (appliesTo) {
    if (appliesTo.length > MAX_PATTERN) problems.push(`The pattern is at most ${MAX_PATTERN} characters.`);
    else {
      try {
        pattern = new RegExp(appliesTo, "i");
      } catch {
        problems.push("The 'Applies to' pattern is not valid.");
      }
    }
  }
  if (pattern && example) {
    if (!pattern.test(example)) problems.push("The example is not matched by its own pattern.");
    else if (shownAs) {
      const isFinding = findingsFrom([example]).length === 1;
      if (shownAs === "finding" && !isFinding) problems.push("It says it is shown as a finding, but the harness would not make the example one.");
      if (shownAs === "gap" && isFinding) problems.push("It says it is shown as a gap, but the harness would make the example a finding.");
    }
  }

  const headings = [...text.matchAll(/^## (.+)$/gm)].map((match) => match[1].trim());
  if (headings.join("|") !== SECTIONS.join("|")) {
    problems.push(`Its sections must be, in order: ${SECTIONS.map((name) => `'${name}'`).join(", ")}. It has: ${headings.map((name) => `'${name}'`).join(", ") || "none"}.`);
  }
  const sections = {};
  const parts = text.split(/^## .+$/m).slice(1);
  headings.forEach((name, index) => { sections[name] = parts[index] ?? ""; });

  const check = commandsIn(sections.Check);
  const change = commandsIn(sections["Change (operator only)"]);
  for (const command of check) {
    const kind = kindOf(command);
    if (kind === "unknown") problems.push(`Check: "${command}" is not a kubectl, oc, helm, kafka-* or node src/cli.mjs command.`);
    else if (kind !== "read" && kind !== "cli") problems.push(`Check: "${command}" is not a read (the gate says ${kind}). Move it to 'Change (operator only)'.`);
  }
  for (const command of change) {
    const kind = kindOf(command);
    if (kind === "unknown") problems.push(`Change: "${command}" is not a kubectl, oc, helm or kafka-* command.`);
    else if (kind === "read" || kind === "cli") problems.push(`Change: "${command}" does not change anything (the gate says ${kind}). Put it under Check.`);
  }
  if (/<[^>\n]*>/.test([...check, ...change].join("\n"))) problems.push("Commands use UPPERCASE words for what to fill in, never <angle brackets>, which the gate reads as shell syntax.");
  if (/https?:\/\//i.test(text)) problems.push("It holds a URL. Name the thing instead: a runbook is for the commands, not the links.");
  if (!/^\|(?:\s*:?-{3,}:?\s*\|)+\s*$/m.test(sections.Decide ?? "")) problems.push("'Decide' is a table of what you found, what it means, and what the operator changes.");

  return { title, appliesTo, shownAs, example, pattern, sections, check, change, problems };
}

// Every runbook in the folders given, the operator's own first. One of the same
// file name in a later folder is hidden by the earlier one, so a copy of an
// example, edited, replaces it.
export async function loadRunbooks(folders) {
  const found = new Map();
  for (const { dir, source } of folders) {
    let names = [];
    try {
      names = (await readdir(dir)).filter((name) => name.endsWith(".md")).sort();
    } catch (error) {
      if (error?.code !== "ENOENT") throw error;
    }
    for (const name of names) {
      if (found.has(name)) continue;
      const file = path.join(dir, name);
      found.set(name, { name: name.replace(/\.md$/, ""), file, source, ...parseRunbook(await readFile(file, "utf8")) });
    }
  }
  return [...found.values()];
}

// The runbooks whose pattern matches a finding or gap line, the operator's own first.
export function matchRunbooks(runbooks, line) {
  return runbooks.filter((runbook) => runbook.pattern && runbook.pattern.test(String(line ?? "")));
}
