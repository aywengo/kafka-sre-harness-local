// How the model writes when it answers a person: friendly, plain, and free of the
// habits that make a text read as machine-made. The rules are a short version of
// the no-ai-slop skill (skills/no-ai-slop, MIT, Peter Yang), which the agents load
// as it is. A chat model behind a button cannot load a skill, and the whole skill
// is too long to send with every question to a small local model, so this is what
// goes into the system prompt.
//
// The word list is the skill's "Banned outright" list, less "harness": that is
// this project's own name, and an answer that has to say it should be allowed to.
// A test keeps the list in step with the skill file.

export const BANNED_WORDS = [
  "delve", "foster", "leverage", "utilize", "facilitate", "empower", "streamline", "robust", "cutting-edge",
  "paradigm shift", "game changer", "this is huge", "this changes everything", "tapestry", "realm", "beacon",
  "multifaceted", "meticulous", "intricate", "paramount", "transformative", "elevate", "embark", "supercharge",
  "ever-evolving",
];

export const FRIENDLY_STYLE = [
  "Write like a friendly, steady colleague talking to another engineer who has just sat down on call.",
  "Use plain words, short sentences and the active voice, and put the point first.",
  "A little warmth is welcome, such as saying plainly that something looks fine, but no gushing, no hype and no emojis.",
  "Be concrete: use the names, numbers and times in the facts, and nothing that could be said about any system.",
  "Do not tell the reader what to think. State the fact and let it carry the weight.",
  "Keep real uncertainty in, such as \"not checked\" or \"not sure\".",
  "Leave out throat-clearing openers (\"here's the thing\", \"it's worth noting\"), \"not X, it's Y\" contrasts, closing recaps, a final line that tries to sound deep, em dashes, bold text and headings.",
  `Never use these words or phrases: ${BANNED_WORDS.join(", ")}.`,
].join(" ");

// A briefing is read at a glance, so it is laid out in short paragraphs, not one block. The
// prompts ask for that. This is for the answer that comes back anyway: the text is tidied (line
// endings, runs of blank lines, trailing spaces) and, only when it has no line break at all and is
// three sentences or more, put one sentence to a line. A text that already has its own breaks is
// left as the model wrote it.
export function tidyBriefText(text) {
  let out = String(text ?? "")
    .replace(/\r\n?/g, "\n")
    .split("\n")
    .map((line) => line.replace(/\s+$/, ""))
    .join("\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
  if (!out.includes("\n")) {
    const sentences = out.split(/(?<=[.!?])\s+(?=[A-Z\[(])/);
    if (sentences.length >= 3) out = sentences.join("\n");
  }
  return out;
}

// In Markdown a single line break is not one: the lines run together. For a file, or text to paste into
// a ticket, each line becomes a paragraph of its own, so it reads as it does on the page.
export function markdownParagraphs(text) {
  return String(text ?? "").replace(/([^\n])\n(?!\n|$)/g, "$1\n\n");
}
