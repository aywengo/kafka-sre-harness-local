import { readFile } from "node:fs/promises";
import { BRIEF_LAYOUT, FRIENDLY_STYLE, briefStyle } from "./style.mjs";

// The words the dashboard's model is told, which an operator may change in config/prompts.json
// (gitignored; config/prompts.example.json shows the shape). Every key is optional:
//
//   stateBrief   what the model is asked when it briefs the state of the environments
//   digest       what it is asked when it condenses one environment's decisions and notes
//   note         what it is asked when it drafts a note about a finding
//   briefLayout  how the two briefs are laid out (headings, bullets, bold)
//
// A key replaces the instructions of that task, not the style that follows them: the plain,
// friendly voice and its list of banned words are always added (see style.mjs). The file is read
// again on every question, so an edit applies to the next briefing with no restart. A model still
// has no tools and runs nothing, whatever it is told. A file that is wrong means the built-in
// prompts, and says why, rather than failing the page.

export const PROMPT_KEYS = {
  stateBrief: "The instructions for the state briefing.",
  digest: "The instructions for one environment's brief.",
  note: "The instructions for a suggested note.",
  briefLayout: "How the briefs are laid out in Markdown.",
};

const MAX_PROMPT = 4000;

export function normalizePrompts(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error('prompts config must be an object, such as { "briefLayout": "..." }.');
  const out = {};
  for (const [name, text] of Object.entries(value)) {
    if (name === "$schema" || name === "$comment") continue;
    if (!(name in PROMPT_KEYS)) throw new Error(`prompts config has no prompt "${name}". Known: ${Object.keys(PROMPT_KEYS).join(", ")}.`);
    if (typeof text !== "string" || !text.trim()) throw new Error(`prompts config "${name}" must be some text.`);
    if (text.length > MAX_PROMPT) throw new Error(`prompts config "${name}" is ${text.length} characters, over the ${MAX_PROMPT} a small model can be given with every question.`);
    out[name] = text.trim();
  }
  return out;
}

// { prompts, error }: never throws. A missing file is the built-in prompts; a wrong one is too, with its reason.
export async function loadPrompts(file) {
  if (!file) return { prompts: {}, error: "" };
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return { prompts: {}, error: "" };
    return { prompts: {}, error: `${file} could not be read.` };
  }
  try {
    return { prompts: normalizePrompts(JSON.parse(raw)), error: "" };
  } catch (error) {
    return { prompts: {}, error: error instanceof SyntaxError ? `${file} is not valid JSON.` : error.message };
  }
}

// The system prompt for one task: the operator's instructions for it, or the built-in ones, then the
// style. With no prompts it is exactly the built-in prompt.
export function composePrompt(key, builtIn, { brief = false } = {}, prompts = {}) {
  const style = brief ? briefStyle(prompts.briefLayout ?? BRIEF_LAYOUT) : FRIENDLY_STYLE;
  return `${prompts[key] ?? builtIn} ${style}`;
}
