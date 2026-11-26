import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { autoBriefLabel } from "./auto-brief.mjs";
import { markdownParagraphs } from "./style.mjs";
import { formatWarsaw, warsawDay } from "./time.mjs";

// Every briefing the model writes successfully is also kept as a Markdown file in
// outbox/briefs/, named by the time it was written, so there is a dated record of
// what the model said and when, however the page has moved on since. The page keeps
// only the latest briefing of each kind; these files keep them all.
//
//   2026-11-26T10-49-16-123Z-state.md       the state of the environments
//   2026-11-26T10-49-16-456Z-env-stg.md     what is recorded about one environment
//
// The time is UTC, in the form a file name can hold, and comes first so a listing
// sorts by it. A file is never overwritten: the name is the moment the briefing was
// written, so the same name is the same briefing.

export const BRIEFS_DIR = "briefs";

const SAFE = /[^A-Za-z0-9._-]/g;

// "2026-11-26T09:49:16.123Z" -> "2026-11-26T09-49-16-123Z"
export const stamp = (at) => new Date(at).toISOString().replace(/[:.]/g, "-");

export function briefFileName({ kind, scope = "", at }) {
  const label = kind === "state" ? "state" : `env-${String(scope).replace(SAFE, "-").replace(/^-+|-+$/g, "") || "unknown"}`;
  return `${stamp(at)}-${label}.md`;
}

// The same shape the page's "copy as Markdown" gives: a heading, the text, and an
// italic line saying a model wrote it. `level` is the heading depth: 1 for a file
// that stands alone, 2 for a piece to paste into something else.
export function briefMarkdown({ title, text, meta, level = 1 }) {
  return `${"#".repeat(level)} ${title}\n\n${markdownParagraphs(String(text).trim())}${meta ? `\n\n*${meta}*` : ""}\n`;
}

export function stateBriefDoc({ text, at, model = "" }) {
  return {
    title: "State briefing",
    text,
    meta: `Written by a model${model ? ` (${model})` : ""} on ${formatWarsaw(new Date(at))} from the environment checks. The checks are the facts.`,
  };
}

export function environmentBriefDoc({ environment, text, at, model = "" }) {
  return {
    title: `Brief: ${environment}`,
    text,
    meta: `Written by a model${model ? ` (${model})` : ""} on ${formatWarsaw(new Date(at))} from what is recorded for ${environment}. Check it against the records.`,
  };
}

// Write one briefing as outbox/briefs/<time>-<kind>.md. Returns the file and whether
// it was written now; a file that is already there is left as it is.
export async function exportBrief(outbox, { kind, scope = "", at, text, model = "" }) {
  if (!outbox) return { file: "", written: false, reason: "There is no outbox to keep it in." };
  if (!text || !String(text).trim()) return { file: "", written: false, reason: "There was nothing to keep." };
  const doc = kind === "state" ? stateBriefDoc({ text, at, model }) : environmentBriefDoc({ environment: scope, text, at, model });
  const dir = path.join(outbox, BRIEFS_DIR);
  await mkdir(dir, { recursive: true });
  const file = path.join(dir, briefFileName({ kind, scope, at }));
  try {
    await writeFile(file, briefMarkdown(doc), { encoding: "utf8", flag: "wx" });
    return { file, written: true };
  } catch (error) {
    if (error?.code === "EEXIST") return { file, written: false, reason: "Already exported." };
    throw error;
  }
}

// An automatic briefing is kept in the journal, in the folder of the day it was written (Europe/Warsaw):
//   outbox/journal/2026-11-26/briefs/2026-11-26T09-49-16-123Z-state.md
// Named by the moment it was written, like the others, and never overwritten.
export const JOURNAL_BRIEFS_DIR = "briefs";
export const JOURNAL_BRIEF_NAME = /^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})-(\d{2})-(\d{3})Z-state\.md$/;

export async function exportJournalBrief(outbox, { at, text, model = "", every = "" }) {
  if (!outbox) return { file: "", written: false, reason: "There is no outbox to keep it in." };
  if (!text || !String(text).trim()) return { file: "", written: false, reason: "There was nothing to keep." };
  const doc = {
    title: "State briefing",
    text,
    meta: `Written by a model${model ? ` (${model})` : ""}, automatically${every ? ` (every ${autoBriefLabel(every)})` : ""}, on ${formatWarsaw(new Date(at))} from the environment checks. The checks are the facts.`,
  };
  const dir = path.join(outbox, "journal", warsawDay(new Date(at)), JOURNAL_BRIEFS_DIR);
  await mkdir(dir, { recursive: true });
  const file = path.join(dir, briefFileName({ kind: "state", at }));
  try {
    await writeFile(file, briefMarkdown(doc), { encoding: "utf8", flag: "wx" });
    return { file, written: true };
  } catch (error) {
    if (error?.code === "EEXIST") return { file, written: false, reason: "Already exported." };
    throw error;
  }
}
