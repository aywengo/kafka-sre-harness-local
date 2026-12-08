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

function styleRules({ markdown }) {
  return [
    "Write like a friendly, steady colleague talking to another engineer who has just sat down on call.",
    "Use plain words, short sentences and the active voice, and put the point first.",
    "A little warmth is welcome, such as saying plainly that something looks fine, but no gushing, no hype and no emojis.",
    "Be concrete: use the names, numbers and times in the facts, and nothing that could be said about any system.",
    "Do not tell the reader what to think. State the fact and let it carry the weight.",
    "Keep real uncertainty in, such as \"not checked\" or \"not sure\".",
    `Leave out throat-clearing openers ("here's the thing", "it's worth noting"), "not X, it's Y" contrasts, closing recaps, a final line that tries to sound deep, em dashes${markdown ? "" : ", bold text and headings"}.`,
    `Never use these words or phrases: ${BANNED_WORDS.join(", ")}.`,
  ].join(" ");
}

export const FRIENDLY_STYLE = styleRules({ markdown: false });

// A briefing is the one text the dashboard lays out, so it may use a little Markdown: the
// style above, less its ban on bold text and headings, and how to use them. The dashboard
// shows exactly this subset (see renderBriefHtml) and nothing else.
export const BRIEF_LAYOUT = "Lay it out in Markdown: a short ## heading for each section. Under each, put a short line or two, and use - bullets for separate findings. Bold (**like this**) only the status word and the names of what is failing. Put a blank line between sections and never write one block of text.";

export const briefStyle = (layout = BRIEF_LAYOUT) => `${styleRules({ markdown: true })} ${layout}`;

export const BRIEF_STYLE = briefStyle();

const escapeHtml = (text) => String(text).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");

// The text of a briefing as HTML. Everything is escaped first, so nothing the model wrote
// (or a system it quoted) can become markup; only these are then turned into tags: ##, ###
// headings, - or * bullets, **bold**, `code`, and paragraphs with their line breaks kept.
export function renderBriefHtml(text) {
  const inline = (line) => escapeHtml(line)
    .replace(/\*\*(.+?)\*\*/g, "<strong>$1</strong>")
    .replace(/`([^`]+)`/g, "<code>$1</code>");
  const out = [];
  let list = false;
  let paragraph = [];
  const flush = () => {
    if (paragraph.length) out.push(`<p>${paragraph.join("<br>")}</p>`);
    paragraph = [];
  };
  const closeList = () => {
    if (list) out.push("</ul>");
    list = false;
  };
  for (const line of String(text ?? "").replace(/\r\n?/g, "\n").split("\n")) {
    const heading = /^#{1,4}\s+(.+)$/.exec(line);
    const bullet = /^\s*[-*]\s+(.+)$/.exec(line);
    if (heading) {
      flush();
      closeList();
      out.push(`<h4>${inline(heading[1])}</h4>`);
    } else if (bullet) {
      flush();
      if (!list) out.push("<ul>");
      list = true;
      out.push(`<li>${inline(bullet[1])}</li>`);
    } else if (!line.trim()) {
      flush();
      closeList();
    } else {
      closeList();
      paragraph.push(inline(line.trim()));
    }
  }
  flush();
  closeList();
  return out.join("");
}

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
