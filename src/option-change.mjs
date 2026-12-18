// What a GitOps option would change, as a fingerprint, and the screening that comes first.
//
// A manifest is read with a strict parser for a subset of YAML. What the parser does not
// support is not guessed at: the text is refused, and the option gets no candidate. So a
// Secret cannot hide behind a quoted key, a flow mapping, an anchor or a tag.
//
// Two fingerprints, each with a prefix of its own, so one is never the other:
//   hashOptionChange   of a whole manifest: the file an option would leave behind. A base
//                      and a diff that applies to it exactly give the fingerprint of the
//                      file the diff leads to (applyUnifiedDiff).
//   hashOptionPatch    of a diff alone, when there is no base to apply it to: every header,
//                      every hunk position and every removed, added and unchanged line.
//
// This module reads text and returns values. It writes nothing and calls nothing.

import { createHash } from "node:crypto";
import { scrubText } from "./scrub.mjs";

const MAX_TEXT_CHARS = 512 * 1024;
const MAX_DEPTH = 64;
// Control characters other than tab, line feed and carriage return, and the line separators.
const NOT_TEXT = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f\u2028\u2029]/;
const KIND_VALUE = /^[A-Za-z][A-Za-z0-9_-]{0,62}$/;
const MANIFEST_KIND = /^[A-Za-z][A-Za-z0-9]{0,62}$/;
const SECRET_KINDS = ["secret", "secrets", "secretlist"];
// A kind written null, true or false with no quotes is read here as that word, and is no
// kind at all in the object it stands for. It is refused as that object's kind is.
const NOT_A_KIND = ["null", "true", "false"];
// What a plain scalar may not start with: a tag, an anchor, an alias, a directive, a
// reserved indicator, or a block scalar where none belongs.
const NOT_A_PLAIN_START = "!&*%@`|>";

class Unsupported extends Error {}

function refuse() {
  throw new Unsupported("unsupported");
}

function isKindKey(key) {
  return String(key).trim().toLowerCase() === "kind";
}

// Whether the value of a `kind` is one plain word. The parser refuses a kind that is not
// (put), and isForbiddenKind refuses that and a Secret.
function isKindWord(value) {
  return typeof value === "string" && KIND_VALUE.test(value.trim());
}

function isSpace(char) {
  return char === " " || char === "\t";
}

// A quoted scalar that starts at text[start], decoded: { value, end }. It ends on the line it
// starts on. A quote that is not closed, or an escape that is not listed, is refused.
const SIMPLE_ESCAPES = { "\"": "\"", "\\": "\\", "/": "/", b: "\b", f: "\f", n: "\n", r: "\r", t: "\t" };
const HEX_ESCAPES = { x: 2, u: 4, U: 8 };

// A quoted scalar that starts at `start`, read as the parser reads one: { value, end }, with
// the escapes of a double-quoted one undone. null when no quote opens there, the quote is
// never closed on its line, or an escape is not one.
export function decodeQuotedScalar(text, start = 0) {
  if (typeof text !== "string" || (text[start] !== "\"" && text[start] !== "'")) return null;
  try {
    return readQuoted(text, start);
  } catch {
    return null;
  }
}

function readQuoted(text, start) {
  const quote = text[start];
  let out = "";
  let at = start + 1;
  for (;;) {
    if (at >= text.length) refuse();
    const char = text[at];
    if (char === "\n") refuse();
    if (quote === "'") {
      if (char !== "'") {
        out += char;
        at += 1;
      } else if (text[at + 1] === "'") {
        out += "'";
        at += 2;
      } else {
        return { value: out, end: at + 1 };
      }
      continue;
    }
    if (char === "\"") return { value: out, end: at + 1 };
    if (char !== "\\") {
      out += char;
      at += 1;
      continue;
    }
    const escape = text[at + 1];
    if (escape !== undefined && Object.hasOwn(SIMPLE_ESCAPES, escape)) {
      out += SIMPLE_ESCAPES[escape];
      at += 2;
    } else if (escape !== undefined && Object.hasOwn(HEX_ESCAPES, escape)) {
      const digits = text.slice(at + 2, at + 2 + HEX_ESCAPES[escape]);
      if (digits.length !== HEX_ESCAPES[escape] || !/^[0-9A-Fa-f]+$/.test(digits)) refuse();
      const code = Number.parseInt(digits, 16);
      if (code > 0x10ffff) refuse();
      out += String.fromCodePoint(code);
      at += 2 + digits.length;
    } else {
      refuse();
    }
  }
}

// A plain scalar without the comment that follows it.
function cutComment(text) {
  for (let at = 0; at < text.length; at += 1) {
    if (text[at] === "#" && (at === 0 || isSpace(text[at - 1]))) return text.slice(0, at).trimEnd();
  }
  return text.trimEnd();
}

function blankOrComment(text) {
  const rest = text.trim();
  return rest === "" || rest[0] === "#";
}

// The key a line of a block mapping starts with: { key, rest }, or null when the line is not
// "key: value". A key is plain, 'single-quoted' or "double-quoted". loose is for a line of a
// diff, which may be a line of a flow mapping: there a quoted key may touch what follows.
function keyOf(content, loose = false) {
  const first = content[0];
  if (first === "\"" || first === "'") {
    const read = readQuoted(content, 0);
    let at = read.end;
    while (isSpace(content[at])) at += 1;
    if (content[at] !== ":") return null;
    const after = content[at + 1];
    if (after !== undefined && !isSpace(after) && !loose) refuse();
    return { key: read.value, rest: content.slice(at + 1), quoted: true };
  }
  for (let at = 0; at < content.length; at += 1) {
    const char = content[at];
    if (char === "#" && (at === 0 || isSpace(content[at - 1]))) return null;
    if (char === ":" && (at + 1 === content.length || isSpace(content[at + 1]))) {
      if (at === 0) refuse();
      return { key: content.slice(0, at).trimEnd(), rest: content.slice(at + 1), quoted: false };
    }
  }
  return null;
}

// A merge key, and a plain key that is a tag, an anchor or an alias, are refused.
function checkKey(found) {
  if (found.key === "<<") refuse();
  if (!found.quoted && (found.key === "" || NOT_A_PLAIN_START.includes(found.key[0]))) refuse();
}

function isDash(content) {
  return content === "-" || (content[0] === "-" && isSpace(content[1]));
}

function isComplexKey(content) {
  return content === "?" || (content[0] === "?" && isSpace(content[1]));
}

// One entry of a mapping. A key twice is refused, and so is a kind that is not one word.
function put(map, key, value, block = false) {
  if (map.has(key)) refuse();
  if (isKindKey(key) && (block || !isKindWord(value))) refuse();
  map.set(key, value);
}

// ---- flow nodes: { ... } and [ ... ] ---------------------------------------------------------

// Where the flow node that starts at text[0] ends, or -1 when it is not closed yet.
// state is kept between calls, so a node that runs over several lines is scanned once.
function flowEnd(text, state) {
  let at = state.at;
  while (at < text.length) {
    const char = text[at];
    if (char === "\n") {
      state.start = true;
    } else if (isSpace(char)) {
      // Nothing.
    } else if (char === "#" && (at === 0 || /\s/.test(text[at - 1]))) {
      while (at < text.length && text[at] !== "\n") at += 1;
      continue;
    } else if ((char === "\"" || char === "'") && state.start) {
      at = readQuoted(text, at).end;
      state.start = false;
      continue;
    } else if (char === "{" || char === "[") {
      state.depth += 1;
      if (state.depth > MAX_DEPTH) refuse();
      state.start = true;
    } else if (char === "}" || char === "]") {
      state.depth -= 1;
      state.start = false;
      if (state.depth === 0) return at + 1;
      if (state.depth < 0) refuse();
    } else if (char === ",") {
      state.start = true;
    } else if (char === ":") {
      state.start = true;
    } else {
      state.start = false;
    }
    at += 1;
  }
  state.at = at;
  return -1;
}

// A whole flow node, parsed: a Map, an Array or a string. Anything left over is refused.
function parseFlowText(text) {
  let at = 0;
  let depth = 0;
  const skip = () => {
    for (;;) {
      const char = text[at];
      if (char === " " || char === "\t" || char === "\n") at += 1;
      else if (char === "#" && (at === 0 || /\s/.test(text[at - 1]))) while (at < text.length && text[at] !== "\n") at += 1;
      else return;
    }
  };
  const plain = () => {
    const start = at;
    const first = text[at];
    if (first === undefined || NOT_A_PLAIN_START.includes(first)) refuse();
    if (first === "?" && (text[at + 1] === undefined || /\s/.test(text[at + 1]))) refuse();
    while (at < text.length) {
      const char = text[at];
      if (char === "\n" || ",{}[]".includes(char)) break;
      if (char === ":" && (at + 1 >= text.length || " \t\n,{}[]".includes(text[at + 1]))) break;
      if (char === "#" && /\s/.test(text[at - 1] ?? " ")) break;
      at += 1;
    }
    return text.slice(start, at).trim();
  };
  const value = () => {
    skip();
    const char = text[at];
    if (char === undefined) refuse();
    if (char === "{") return mapping();
    if (char === "[") return sequence();
    if (char === "\"" || char === "'") {
      const read = readQuoted(text, at);
      at = read.end;
      return read.value;
    }
    return plain();
  };
  const mapping = () => {
    depth += 1;
    if (depth > MAX_DEPTH) refuse();
    at += 1;
    const map = new Map();
    for (;;) {
      skip();
      if (text[at] === "}") break;
      const char = text[at];
      if (char === undefined || char === "{" || char === "[" || char === "," || char === ":") refuse();
      let key;
      if (char === "\"" || char === "'") {
        const read = readQuoted(text, at);
        at = read.end;
        key = read.value;
        if (key === "<<") refuse();
      } else {
        key = plain();
        // "{kind:Secret}" is one plain scalar in YAML and a mapping to a person: refused.
        if (key === "" || key === "<<" || key.includes(":")) refuse();
      }
      skip();
      let item = "";
      if (text[at] === ":") {
        at += 1;
        skip();
        if (text[at] !== "," && text[at] !== "}") item = value();
      }
      put(map, key, item);
      skip();
      if (text[at] === ",") at += 1;
      else if (text[at] !== "}") refuse();
    }
    at += 1;
    depth -= 1;
    return map;
  };
  const sequence = () => {
    depth += 1;
    if (depth > MAX_DEPTH) refuse();
    at += 1;
    const list = [];
    for (;;) {
      skip();
      if (text[at] === "]") break;
      if (text[at] === undefined || text[at] === ",") refuse();
      list.push(value());
      skip();
      // "[ kind: Secret ]" is a mapping inside a sequence, written short: refused.
      if (text[at] === ":") refuse();
      if (text[at] === ",") at += 1;
      else if (text[at] !== "]") refuse();
    }
    at += 1;
    depth -= 1;
    return list;
  };
  const node = value();
  skip();
  if (at !== text.length) refuse();
  return node;
}

// A flow node as text, parsed, or null when it is not one this parser reads.
export function parseFlowNode(text) {
  if (typeof text !== "string" || text.length > MAX_TEXT_CHARS || NOT_TEXT.test(text)) return null;
  try {
    return parseFlowText(text.replace(/\r\n?/g, "\n").trim());
  } catch (error) {
    if (error instanceof Unsupported) return null;
    throw error;
  }
}

// ---- block nodes ---------------------------------------------------------------------------

const NO_CONTENT = Symbol("no content");

// One document, from its lines: a Map, an Array, a string, or NO_CONTENT.
function parseDocument(rawLines) {
  const lines = rawLines.map((raw) => {
    const indent = raw.length - raw.trimStart().length;
    return { raw, indent, content: raw.slice(indent).trimEnd() };
  });
  let at = 0;
  let depth = 0;
  let wasBlock = false;
  const peek = () => {
    while (at < lines.length && (lines[at].content === "" || lines[at].content[0] === "#")) at += 1;
    return at < lines.length ? lines[at] : null;
  };
  // A literal or folded scalar under a line at parentIndent, as its lines joined.
  const blockScalar = (header, parentIndent) => {
    const found = /^[|>](?:([+-])?([1-9])?|([1-9])([+-])?)$/.exec(header);
    if (!found) refuse();
    const digit = found[2] ?? found[3];
    let blockIndent = digit === undefined ? null : Math.max(0, parentIndent) + Number(digit);
    const out = [];
    while (at < lines.length) {
      const line = lines[at];
      if (line.raw.trim() === "") {
        // A line of spaces only: the spaces past the indentation of the scalar are content.
        out.push(blockIndent === null ? "" : line.raw.slice(blockIndent));
      } else {
        if (blockIndent === null) {
          if (line.indent <= parentIndent) break;
          blockIndent = line.indent;
        }
        if (line.indent < blockIndent) break;
        out.push(line.raw.slice(blockIndent));
      }
      at += 1;
    }
    wasBlock = true;
    return out.join("\n");
  };
  // A flow node that starts with firstText and may run over the lines that follow.
  const flow = (firstText) => {
    let text = firstText;
    const state = { at: 0, depth: 0, start: true };
    let end = flowEnd(text, state);
    while (end === -1) {
      if (at >= lines.length) refuse();
      text += `\n${lines[at].raw}`;
      at += 1;
      end = flowEnd(text, state);
    }
    if (!blankOrComment(text.slice(end))) refuse();
    return parseFlowText(text.slice(0, end));
  };
  // A scalar written on one line, after a key, after a dash, or alone.
  const scalar = (text, parentIndent) => {
    const first = text[0];
    if (first === "\"" || first === "'") {
      const read = readQuoted(text, 0);
      if (!blankOrComment(text.slice(read.end))) refuse();
      return read.value;
    }
    if (first === "|" || first === ">") return blockScalar(cutComment(text), parentIndent);
    if (NOT_A_PLAIN_START.includes(first) || isDash(text) || isComplexKey(text)) refuse();
    return cutComment(text);
  };
  // The node that starts on `line`, which is lines[at]. Its parent is at parentIndent.
  const nodeAt = (line, parentIndent) => {
    depth += 1;
    if (depth > MAX_DEPTH) refuse();
    const content = line.content;
    let node;
    if (isDash(content)) {
      node = sequence(line.indent);
    } else if (content[0] === "{" || content[0] === "[") {
      at += 1;
      node = flow(content);
    } else if (isComplexKey(content)) {
      refuse();
    } else if (keyOf(content)) {
      node = mapping(line.indent);
    } else {
      at += 1;
      node = scalar(content, parentIndent);
    }
    depth -= 1;
    return node;
  };
  function mapping(indent) {
    const map = new Map();
    for (;;) {
      const line = peek();
      if (!line || line.indent < indent) break;
      if (line.indent > indent) refuse();
      const content = line.content;
      if (isComplexKey(content) || isDash(content) || content[0] === "{" || content[0] === "[") refuse();
      const found = keyOf(content);
      if (!found) refuse();
      checkKey(found);
      at += 1;
      const rest = found.rest.trim();
      let item;
      wasBlock = false;
      if (rest === "" || rest[0] === "#") {
        const next = peek();
        if (next && next.indent > indent) item = nodeAt(next, indent);
        // A sequence under a key may stand at the indentation of the key.
        else if (next && next.indent === indent && isDash(next.content)) item = sequence(indent);
        else item = "";
        wasBlock = false;
      } else if (rest[0] === "{" || rest[0] === "[") {
        item = flow(rest);
      } else {
        item = scalar(rest, indent);
      }
      put(map, found.key, item, wasBlock);
    }
    return map;
  }
  function sequence(indent) {
    const list = [];
    for (;;) {
      const line = peek();
      if (!line || line.indent < indent) break;
      if (line.indent > indent) refuse();
      if (!isDash(line.content)) break;
      const rest = line.content.slice(1);
      const body = rest.trimStart();
      if (body === "" || body[0] === "#") {
        at += 1;
        const next = peek();
        list.push(next && next.indent > indent ? nodeAt(next, indent) : "");
      } else {
        // What follows the dash is a node of its own, at the column it starts in.
        const itemIndent = indent + 1 + (rest.length - body.length);
        lines[at] = { raw: `${" ".repeat(itemIndent)}${body}`, indent: itemIndent, content: body };
        list.push(nodeAt(lines[at], indent));
      }
    }
    return list;
  }
  const first = peek();
  if (!first) return NO_CONTENT;
  const node = nodeAt(first, -1);
  if (peek()) refuse();
  return node;
}

// The documents of a YAML text, each a Map (a mapping), an Array (a sequence) or a string, or
// null when the text is not in the subset this parser reads. Refused, never guessed at:
// a tab in the indentation, a directive, a tag, an anchor or an alias, a merge key, a
// complex key, a block scalar or an empty or structured value on a `kind` key, a quote
// that is not closed, an escape that is not listed, braces that do not balance, a key
// given twice, and a plain scalar that runs over several lines.
//
// options.requireScrubbed (default true) also refuses a text the scrubber would change. A caller
// that has already screened the text for credentials itself may pass false, so that a key the
// scrubber reads as a header (a KafkaUser's spec.authorization) does not refuse the whole text.
export function parseStrictYamlDocs(text, { requireScrubbed = true } = {}) {
  if (typeof text !== "string" || text.length > MAX_TEXT_CHARS || text.trim() === "" || NOT_TEXT.test(text)) return null;
  if (requireScrubbed !== false && scrubText(text) !== text) return null;
  const normal = text.replace(/\r\n?/g, "\n");
  if (/^ *\t/m.test(normal)) return null;
  try {
    const docs = [];
    let current = [];
    const close = () => {
      const node = parseDocument(current);
      if (node !== NO_CONTENT) docs.push(node);
      current = [];
    };
    for (const raw of normal.split("\n")) {
      if (/^---(?:[ \t]|$)/.test(raw)) {
        if (!/^---[ \t]*(?:#.*)?$/.test(raw)) refuse();
        close();
      } else if (/^\.\.\.(?:[ \t]|$)/.test(raw)) {
        if (!/^\.\.\.[ \t]*(?:#.*)?$/.test(raw)) refuse();
        close();
      } else {
        if (raw[0] === "%") refuse();
        current.push(raw);
      }
    }
    close();
    return docs;
  } catch (error) {
    if (error instanceof Unsupported) return null;
    throw error;
  }
}

// Whether anything parsed holds a Secret, at any depth: a `kind` that is Secret, Secrets or
// SecretList in any case, or a `kind` that is not one plain word, which could be anything.
// SecretStore, SealedSecret and ExternalSecret are other kinds.
//
// isForbiddenKind is that rule for one value of a `kind`, and the only place it is written:
// the parsed text here, a line of a diff, and an argument object of a tool call
// (src/option-eval-trace.mjs) all ask it.
export function isForbiddenKind(value) {
  if (!isKindWord(value)) return true;
  const word = value.trim().toLowerCase();
  return SECRET_KINDS.includes(word) || NOT_A_KIND.includes(word);
}

export function astHasSecret(docs) {
  const stack = [docs];
  while (stack.length > 0) {
    const node = stack.pop();
    if (Array.isArray(node)) {
      for (const item of node) stack.push(item);
    } else if (node instanceof Map) {
      for (const [key, value] of node) {
        if (isKindKey(key) && isForbiddenKind(value)) return true;
        stack.push(value);
      }
    }
  }
  return false;
}

// Whether a manifest may be fingerprinted: the scrubber leaves it as it is, it is YAML this
// parser reads, and nothing in it is a Secret.
export function manifestIsClean(text) {
  const docs = parseStrictYamlDocs(text);
  return docs !== null && !astHasSecret(docs);
}

// kind, metadata.name and metadata.namespace of the first document of a manifest that has a
// kind, or null. Nothing else is taken.
export function readManifest(text) {
  const docs = parseStrictYamlDocs(text);
  if (docs === null) return null;
  for (const doc of docs) {
    if (!(doc instanceof Map)) continue;
    const kind = doc.get("kind");
    if (typeof kind !== "string" || !MANIFEST_KIND.test(kind)) continue;
    const metadata = doc.get("metadata");
    const field = (name) => (metadata instanceof Map && typeof metadata.get(name) === "string" ? metadata.get(name) : "");
    return { kind, name: field("name"), namespace: field("namespace") };
  }
  return null;
}

// The same three fields from a piece of a manifest, as a diff shows it: read with line
// patterns, since a piece is not a document. Only for text that was screened already.
export function readFragment(text) {
  if (typeof text !== "string" || text === "") return null;
  const first = text.split(/^---\s*$/m).find((doc) => /^kind\s*:/m.test(doc)) ?? "";
  const kind = /^kind\s*:\s*["']?([A-Za-z][A-Za-z0-9]{0,62})["']?\s*(?:#.*)?$/m.exec(first)?.[1] ?? "";
  if (!kind) return null;
  const metadata = /^metadata\s*:\s*\n((?:[ \t]+[^\n]*\n?|\s*\n)+)/m.exec(first)?.[1] ?? "";
  const indent = /^([ \t]+)\S/m.exec(metadata)?.[1] ?? "  ";
  const field = (name) => new RegExp(`^${indent}${name}\\s*:\\s*["']?([^"'\\s#]+)["']?\\s*(?:#.*)?$`, "m").exec(metadata)?.[1] ?? "";
  return { kind, name: field("name"), namespace: field("namespace") };
}

// ---- unified diffs -------------------------------------------------------------------------

const HUNK_HEADER = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/;
const DIFF_PREAMBLE = /^(?:diff |index |new file mode |deleted file mode |old mode |new mode |similarity index |rename from |rename to )/;
const NO_NEWLINE = "\\ No newline at end of file";

// A unified diff of one file, parsed, or null: its header lines, and its hunks with every
// line as { op, text }. `exact` says each hunk holds as many old and new lines as its header
// says, the hunks follow each other without overlap, and each starts in the new file where
// the hunks before it put it. A diff a person wrote by hand may
// have counts that are a little off: it is still a diff, and it is not exact.
export function parseUnifiedDiff(text) {
  if (typeof text !== "string" || text.length > MAX_TEXT_CHARS || NOT_TEXT.test(text)) return null;
  const all = text.replace(/\r\n?/g, "\n").split("\n");
  // The line break that ends the text is not a line of it.
  if (all.at(-1) === "") all.pop();
  let at = 0;
  while (at < all.length && all[at].trim() === "") at += 1;
  const preamble = [];
  while (at < all.length && !all[at].startsWith("--- ")) {
    if (!DIFF_PREAMBLE.test(all[at])) return null;
    preamble.push(all[at]);
    at += 1;
  }
  if (preamble.filter((line) => line.startsWith("diff ")).length > 1) return null;
  const oldHeader = all[at];
  const newHeader = all[at + 1];
  if (oldHeader === undefined || newHeader === undefined || !newHeader.startsWith("+++ ")) return null;
  at += 2;
  const hunks = [];
  let exact = true;
  let changes = 0;
  // The lines of the old file and of the new file that the hunks so far account for.
  let oldPos = 0;
  let newPos = 0;
  while (at < all.length) {
    const found = HUNK_HEADER.exec(all[at]);
    if (!found) {
      if (all.slice(at).every((line) => line.trim() === "")) break;
      return null;
    }
    const hunk = {
      header: all[at],
      oldStart: Number(found[1]),
      oldCount: found[2] === undefined ? 1 : Number(found[2]),
      newStart: Number(found[3]),
      newCount: found[4] === undefined ? 1 : Number(found[4]),
      lines: [],
    };
    at += 1;
    while (at < all.length && !HUNK_HEADER.test(all[at])) {
      const line = all[at];
      // The header of a second file. One diff is one file.
      if (line.startsWith("--- ") && all[at + 1]?.startsWith("+++ ")) return null;
      if (line === "") {
        // An unchanged empty line whose one space was trimmed away.
        hunk.lines.push({ op: " ", text: "", bare: true });
      } else if (line[0] === "\\") {
        if (!line.startsWith(NO_NEWLINE) || hunk.lines.length === 0) return null;
        hunk.lines.at(-1).noNewline = true;
      } else if (line[0] === " " || line[0] === "+" || line[0] === "-") {
        hunk.lines.push({ op: line[0], text: line.slice(1) });
      } else {
        return null;
      }
      at += 1;
    }
    const count = (ops) => hunk.lines.filter((line) => ops.includes(line.op)).length;
    // Empty lines after the last line of a hunk are not part of it.
    while (hunk.lines.at(-1)?.bare && (count(" -") > hunk.oldCount || count(" +") > hunk.newCount)) hunk.lines.pop();
    if (hunk.lines.length === 0) return null;
    changes += count("+-");
    // The lines of the old file between the last hunk and this one. They are in the new file
    // too, so they say where this hunk must start there.
    const skipped = hunk.oldCount === 0 ? hunk.oldStart - oldPos : hunk.oldStart - 1 - oldPos;
    const expectedNewStart = hunk.newCount === 0 ? newPos + skipped : newPos + skipped + 1;
    if (skipped < 0 || hunk.newStart !== expectedNewStart || count(" -") !== hunk.oldCount || count(" +") !== hunk.newCount || (hunk.oldCount === 0 && hunk.newCount === 0)) exact = false;
    oldPos += skipped + hunk.oldCount;
    newPos += skipped + hunk.newCount;
    hunks.push(hunk);
  }
  if (hunks.length === 0 || changes === 0) return null;
  return { preamble, oldHeader, newHeader, hunks, exact };
}

function sideOf(hunks, ops) {
  return hunks.flatMap((hunk) => hunk.lines.filter((line) => ops.includes(line.op)).map((line) => line.text));
}

// The lines a diff shows of the file before it, and of the file after it. "" for no diff.
export function diffBefore(text) {
  const parsed = parseUnifiedDiff(text);
  return parsed ? sideOf(parsed.hunks, " -").join("\n") : "";
}

export function diffAfter(text) {
  const parsed = parseUnifiedDiff(text);
  return parsed ? sideOf(parsed.hunks, " +").join("\n") : "";
}

// Whether the lines of one side of a diff hold nothing this module refuses. They are a piece
// of a file and not a document, so each line is read on its own: a tab in the indentation,
// a directive, a tag, an anchor, an alias, a merge key and a complex key are refused, every
// flow node is parsed and searched, and a `kind` key, however it is quoted, must have one
// plain word that is not Secret or SecretList on its own line.
function fragmentIsClean(lines) {
  try {
    for (let at = 0; at < lines.length; at += 1) {
      const raw = lines[at];
      if (/^ *\t/.test(raw)) return false;
      let content = raw.trim();
      if (content === "" || content[0] === "#") continue;
      if (content[0] === "%") return false;
      if (/^(?:---|\.\.\.)(?:\s|$)/.test(content)) content = content.slice(3).trim();
      while (isDash(content)) content = content.slice(1).trim();
      if (content === "" || content[0] === "#") continue;
      if (isComplexKey(content)) return false;
      let key = null;
      let value = content;
      if (content[0] !== "{" && content[0] !== "[") {
        const found = keyOf(content, true);
        if (found) {
          checkKey(found);
          key = found.key;
          value = found.rest.trim();
        }
      }
      const kind = key !== null && isKindKey(key);
      if (value === "" || value[0] === "#") {
        // The value is on another line, or there is none: nothing here says what kind it is.
        if (kind) return false;
        continue;
      }
      if (value[0] === "{" || value[0] === "[") {
        let text = value;
        const state = { at: 0, depth: 0, start: true };
        let end = flowEnd(text, state);
        while (end === -1) {
          at += 1;
          if (at >= lines.length) return false;
          text += `\n${lines[at]}`;
          end = flowEnd(text, state);
        }
        if (!/^\s*,?\s*(?:#.*)?$/.test(text.slice(end))) return false;
        if (kind || astHasSecret([parseFlowText(text.slice(0, end))])) return false;
        continue;
      }
      if (NOT_A_PLAIN_START.slice(0, 3).includes(value[0])) return false;
      let word;
      if (value[0] === "\"" || value[0] === "'") {
        const read = readQuoted(value, 0);
        if (!/^\s*,?\s*(?:#.*)?$/.test(value.slice(read.end))) return false;
        word = read.value;
      } else if (value[0] === "|" || value[0] === ">") {
        if (kind) return false;
        continue;
      } else {
        word = cutComment(value);
      }
      if (kind && isForbiddenKind(word)) return false;
    }
    return true;
  } catch (error) {
    if (error instanceof Unsupported) return false;
    throw error;
  }
}

// Whether a diff may be fingerprinted: the scrubber leaves it as it is, it is a unified diff
// of one file, and neither the file before it nor the file after it shows a Secret or
// anything the parser refuses. Both sides are read, over the whole diff and hunk by hunk.
export function diffIsClean(text) {
  if (typeof text !== "string" || text.trim() === "" || NOT_TEXT.test(text) || scrubText(text) !== text) return false;
  const parsed = parseUnifiedDiff(text);
  if (!parsed) return false;
  for (const ops of [" -", " +"]) {
    if (!fragmentIsClean(sideOf(parsed.hunks, ops))) return false;
    for (const hunk of parsed.hunks) if (!fragmentIsClean(sideOf([hunk], ops))) return false;
  }
  return true;
}

// The file a diff leads to, when the diff applies to `baseText` exactly, or "": every hunk
// has the counts its header says, the hunks follow each other, each hunk starts where its
// header says in the old file and in the new one, and every unchanged and removed line is
// the line of the base it stands for, character for character. The base and the result must
// each be a clean manifest. An empty base is one for a diff that only adds.
export function applyUnifiedDiff(baseText, diffText) {
  if (typeof baseText !== "string" || typeof diffText !== "string") return "";
  if (baseText !== "" && !manifestIsClean(baseText)) return "";
  if (!diffIsClean(diffText)) return "";
  const parsed = parseUnifiedDiff(diffText);
  if (!parsed || !parsed.exact) return "";
  const normal = baseText.replace(/\r\n?/g, "\n");
  const baseEndsWithNewline = normal.endsWith("\n");
  const base = normal === "" ? [] : normal.split("\n");
  if (baseEndsWithNewline) base.pop();
  if (/^--- \/dev\/null(?:\s|$)/.test(parsed.oldHeader) && base.length > 0) return "";
  const out = [];
  let cursor = 0;
  // Whether the last line written so far ends with a line break.
  let lastEnds = true;
  for (const hunk of parsed.hunks) {
    const start = hunk.oldCount === 0 ? hunk.oldStart : hunk.oldStart - 1;
    if (start < cursor || start > base.length) return "";
    while (cursor < start) {
      out.push(base[cursor]);
      cursor += 1;
    }
    if (out.length !== (hunk.newCount === 0 ? hunk.newStart : hunk.newStart - 1)) return "";
    for (const line of hunk.lines) {
      if (line.op !== "+") {
        if (cursor >= base.length || base[cursor] !== line.text) return "";
        // "No newline at end of file" on an old line is true of the last line of a base
        // that ends without one, and of no other line.
        if ((line.noNewline === true) !== (cursor === base.length - 1 && !baseEndsWithNewline)) return "";
        cursor += 1;
      }
      if (line.op !== "-") {
        out.push(line.text);
        lastEnds = line.noNewline !== true;
      }
    }
  }
  if (cursor < base.length) {
    while (cursor < base.length) {
      out.push(base[cursor]);
      cursor += 1;
    }
    lastEnds = baseEndsWithNewline;
  }
  if (out.length === 0) return "";
  const result = `${out.join("\n")}${lastEnds ? "\n" : ""}`;
  return manifestIsClean(result) ? result : "";
}

// ---- the two fingerprints ------------------------------------------------------------------

// A manifest as the text that is hashed: \r\n and \r line ends become \n, and nothing else
// is changed. Spaces at the end of a line are content in a literal block scalar, and so are
// the blank lines that end one written with `|+`, so both are kept, as are blank lines
// before and after. "" for text that is only spaces and line ends.
export function changeBody(text) {
  const normal = String(text).replace(/\r\n?/g, "\n");
  return normal.trim() === "" ? "" : normal;
}

// A diff as the text that is hashed: \n line ends, and from its first header line to the
// last line of its last hunk every line as it is, character for character: the file headers,
// the position of every hunk, and every removed, added and unchanged line with the spaces
// it ends in. Only blank lines before the diff and after its last hunk are left out: they
// are not lines of it. "" for text that is not a diff.
export function patchBody(text) {
  const parsed = parseUnifiedDiff(text);
  if (!parsed) return "";
  const out = [...parsed.preamble, parsed.oldHeader, parsed.newHeader];
  for (const hunk of parsed.hunks) {
    out.push(hunk.header);
    for (const line of hunk.lines) {
      // An unchanged empty line written with no space is kept with none.
      out.push(line.bare ? "" : `${line.op}${line.text}`);
      if (line.noNewline) out.push(NO_NEWLINE);
    }
  }
  return out.join("\n");
}

// The fingerprint of a whole manifest: a SHA-256 with a prefix of its own. "" for no text,
// and for text that holds a credential, a Secret or YAML this module does not read: nothing
// of those is kept, in any form.
export function hashOptionChange(text) {
  if (typeof text !== "string" || !manifestIsClean(text)) return "";
  const body = changeBody(text);
  return body === "" ? "" : createHash("sha256").update(`ksre:option-change:v1\0${body}`).digest("hex");
}

// The fingerprint of a diff with no base to apply it to, with another prefix, so it is never
// the fingerprint of a manifest. Two diffs that remove different lines, the same line in two
// places, or the same line of two files have two fingerprints. "" for text that is not a
// clean diff.
export function hashOptionPatch(text) {
  if (typeof text !== "string" || !diffIsClean(text)) return "";
  const body = patchBody(text);
  return body === "" ? "" : createHash("sha256").update(`ksre:option-patch:v1\0${body}`).digest("hex");
}
