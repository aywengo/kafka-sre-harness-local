// Outside text that chat intake keeps or shows, one field at a time. A field that may
// hold a credential is withheld as a whole. The rule is in docs/chat-intake.md, "What
// is withheld".
//
// This only answers yes or no. Where a value starts and ends does not matter here, so
// a text can be read in several ways, and one of them is enough.

import { SECRET_WORDS, scrubText } from "./scrub.mjs";

export const WITHHELD = "Text withheld because it may contain a credential. Check the original alert at its source.";

// A longer field is not read, and is withheld. No alert text is near this.
export const MAX_FIELD = 200_000;
// How many strings inside strings are opened.
const MAX_LAYERS = 8;

// What scrubText leaves alone and a field must not show. A name that is followed by
// anything, also by a sign that ends a value for the scrubber.
const NAMED_VALUE = new RegExp(`(?:${SECRET_WORDS}|authorization|bearer)["']?\\s*[:=]\\s*(?!\\[redacted\\](?:[\\s"',;)}\\]]|$))\\S`, "i");
// scrubText wants to know where a token begins. Here its prefix is enough, whatever
// stands before it or after it. Words such as nginxapp-7 hold the letters of a short
// prefix, so for those no letter stands before it. The least lengths are those of the
// scrubber: the prefixes also stand in ordinary words, such as ghs_ in highs_low.
const TOKEN = new RegExp([
  "gh[pousr]_[A-Za-z0-9]{20}", "github_pat_[A-Za-z0-9_]{20}", "(?:AKIA|ASIA)[0-9A-Z]{16}", "gl(?:sa|c)_[A-Za-z0-9_+/=-]{16}",
  "xox[a-z]-[A-Za-z0-9]", "(?<![A-Za-z])(?:xapp|xwfp)-[0-9]", "-----(?:BEGIN|END) [^\\n-]+-----",
].join("|"));
// An sk- key is taken whole, and then has a digit or a capital in it.
const SK_KEY = /(?<![A-Za-z0-9])sk-[A-Za-z0-9_-]{20,}/g;
const HOOK = /(?:hooks\.slack(?:-gov)?\.com|webhook\.office\.com)(?::\d{1,5})?\/\S|outlook\.office(?:365)?\.com(?::\d{1,5})?\/webhook/i;

// A flag, however long its name is. A word with dots and dashes is read once, and what
// begins with a dash in it can be one.
const FLAG_RUN = /(?<![\w.-])([\w.-]+)(?:\s*=\s*|\s+)(?=\S)/g;
const FLAG_START = /(?:^|\.)--?(?=[\w.])/;
const FLAG_WORD = /password|passwd|credential|passphrase|api[_-]?key|private[_-]?key|bearer|authorization|kubeconfig|client-key|client-certificate/i;
// Not --tokens and --max-tokens, but --tokenFile.
const FLAG_TOKEN = /(?:[Tt][Oo][Kk][Ee][Nn]|[Ss][Ee][Cc][Rr][Ee][Tt])(?![a-z])/;
function holdsFlag(text) {
  for (const [, run] of text.includes("-") ? text.matchAll(FLAG_RUN) : []) {
    const start = FLAG_START.exec(run);
    const name = start ? run.slice(start.index) : "";
    if (FLAG_WORD.test(name) || FLAG_TOKEN.test(name)) return true;
  }
  return false;
}

// What follows Bearer is a token of any length. Only these words are not, as in
// "Bearer token expired". docs/chat-intake.md has the same list.
export const AFTER_BEARER = Object.freeze(("a after again also an and are as at auth been before but by can did does error expired failed failure for from had has header if in invalid is "
  + "it key may missing must needs next no nor not now of on only or realm scheme should so still that the then this to token tokens until user value was were when which will with").split(" "));
const ORDINARY = new Set(AFTER_BEARER);
const BEARER = /bearer\s+(?=(\S{1,24}))/gi;
function hasBearer(text) {
  for (const [, word] of text.matchAll(BEARER)) {
    // A quote opens a value. A word of signs only is punctuation.
    if (/^["'`]/.test(word)) return true;
    const plain = word.replace(/[.,;:!?)\]}"'`]+$/, "");
    if (/[A-Za-z0-9]/.test(plain) && !ORDINARY.has(plain.toLowerCase())) return true;
  }
  return false;
}

// A Basic value is Base64 for a text with a colon: a name and a password. A word with
// padding behind it, or a pair that is not encoded, is one as well. Every other word
// stays, such as Basic PodMonitor. About one English word in 2,000 decodes to such a
// text, "oil" and "azote" among them.
const BASIC = /basic\s+(?:["'`]\s*)?(?=([A-Za-z0-9+/_-]+)(=?))/gi;
const BASIC_PLAIN = /basic\s+(?:["'`]\s*)?[^\s"'`:]+:[^\s"'`/]/i;
function hasBasic(text) {
  for (const [, value, padding] of text.matchAll(BASIC)) {
    if (padding) return true;
    const bytes = Buffer.from(value, "base64");
    const colon = bytes.indexOf(0x3a);
    if (colon < 0) continue;
    if (isText(bytes)) return true;
    // A value that was cut, that has more behind it or that is not in UTF-8. The name is
    // enough then, unless this looks like a word.
    // eslint-disable-next-line no-control-regex
    if (!WORD.test(value) && !/[\u0000-\u001f\u007f-\u009f]/.test(bytes.toString("latin1", 0, colon))) return true;
  }
  return BASIC_PLAIN.test(text);
}
// Also KafkaTopic and read-only.
const WORD = /^(?:[a-z]*(?:[A-Z][a-z]{2,})*|[A-Z]+)(?:[-_/](?:[a-z]*(?:[A-Z][a-z]{2,})*|[A-Z]+))*$/;
const UTF8 = new TextDecoder("utf-8", { fatal: true });
function isText(bytes) {
  try {
    // eslint-disable-next-line no-control-regex
    return !/[\u0000-\u001f\u007f-\u009f]/.test(UTF8.decode(bytes));
  } catch {
    return false;
  }
}

// What stands before the @ of an address, read to the @ however far that is: a name or
// a token, or a name and a password. By the standard that part ends at a slash. A
// password with a slash or a space in it is no valid address, and is found as well,
// unless it reads as a port. A quote, an angle bracket or a line break ends an address.
// A Kafka listener such as CONTROLLER://:9093 has a port and no host.
const USER_NAME = /(?:\[[\da-fA-F:.]*\](?=:))?[^\s/@:"<>|]*/y;
const USER_WORD = /[^\s/@"<>]*/y;
const HOST_PORT = /:(?:\s|\d{1,5}(?:[\s/?#,;)\]}>|"']|$))/y;
const LISTENER_PORT = /:\d{1,5}(?:[\s,;)\]}|']|$)/y;
const ADDRESS_END = /[\n"<>]/g;
function hasUserInfo(text) {
  let at = -1;
  let end = -1;
  const match = (pattern, place) => {
    pattern.lastIndex = place;
    return pattern.exec(text)?.[0];
  };
  for (let scheme = text.indexOf("://"); scheme >= 0; scheme = text.indexOf("://", scheme + 3)) {
    const start = scheme + 3;
    if (at < start) at = text.indexOf("@", start);
    if (at < 0) return false;
    if (at > start && start + match(USER_WORD, start).length === at) return true;
    if (end < start) {
      ADDRESS_END.lastIndex = start;
      end = ADDRESS_END.exec(text)?.index ?? text.length;
    }
    if (end < at) continue;
    const name = match(USER_NAME, start);
    const colon = start + name.length;
    if (text[colon] !== ":" || colon + 1 >= at || (name.startsWith("[") && name.endsWith("]") && /^\[[\da-fA-F:.]*\]$/.test(name))) continue;
    if (match(name ? HOST_PORT : LISTENER_PORT, colon) === undefined) return true;
  }
  return false;
}

// Three parts with dots. The first one is Base64 for a JSON object, the header, and it
// begins at the start of a part or after a sign that is no letter. The claims can be
// short and the signature can be empty. A part with eyJ in it that cannot be read is
// taken for a header when the parts are as long as the scrubber wants them.
const MAX_HEADERS = 32;
function hasJwt(text) {
  if (!/e[wy]/.test(text)) return false;
  let tried = 0;
  for (const [word] of text.matchAll(/[\w.-]+/g)) {
    const parts = word.split(".");
    for (let i = 0; i + 2 < parts.length; i += 1) {
      for (const { index, 0: found } of parts[i].matchAll(/(?:^|[^A-Za-z])e[wy]/g)) {
        const header = parts[i].slice(index + found.length - 2);
        if (header.startsWith("eyJ") && header.length >= 11 && (parts[i + 1] === "" || parts[i + 1].length >= 8) && parts[i + 2].length >= 8) return true;
        const json = Buffer.from(header, "base64url").toString("utf8");
        if (!json.startsWith("{")) continue;
        // Each one can be as long as the text, so nobody reads more of them.
        if (/^\{\s*"/.test(json) && (tried += 1) > MAX_HEADERS) return true;
        try {
          if (Object.keys(JSON.parse(json)).length > 0) return true;
        } catch {
          // Not a header.
        }
      }
    }
  }
  return false;
}

const ESCAPE = /\\(?:u([0-9a-fA-F]{4})|(["'\\/bfnrt]))/g;
const ESCAPED = { b: "\b", f: "\f", n: "\n", r: "\r", t: "\t" };

function openString(text) {
  return text.replace(ESCAPE, (all, code, char) => (code ? String.fromCharCode(Number.parseInt(code, 16)) : ESCAPED[char] ?? char));
}

// The text without characters that do not show, which could split a name, and without
// control characters, which could move the cursor of a terminal. Normalizing sorts a
// run of combining marks, which is slow for a very long one, so that is cut first.
export function plainText(text) {
  // The colour codes of a terminal end in a letter, which would join the next word.
  // eslint-disable-next-line no-control-regex
  return text.replace(/(?:\u001b\[|\u009b)[0-9;:?]*[A-Za-z]|\u001b[()*+][A-Za-z0-9]/g, "").replace(/(\p{M}{8})\p{M}+/gu, "$1").normalize("NFKC").replace(/[\t-\r]/g, " ").replace(/[\p{Cf}\p{Default_Ignorable_Code_Point}\u0000-\u001f\u007f-\u009f]/gu, "");
}

// A colour code as a space, for the check: it can stand inside a name or between two
// words. Some loggers drop its first sign. [5m is also a part of PromQL, so that form is
// not taken out of what is shown.
// eslint-disable-next-line no-control-regex
const COLOUR = /(?:\u001b\[|\u009b)[0-9;:?]*[A-Za-z]|\u001b[()*+][A-Za-z0-9]|\[[0-9;]*m/g;

// credentials are the values that this machine is configured with. They are found
// whatever they look like and however short they are.
export function credentialGuard(credentials = []) {
  const own = new Set();
  for (const credential of credentials) {
    const value = typeof credential === "string" ? credential.trim() : "";
    if (!value) continue;
    own.add(value).add(plainText(value)).add(encodeURIComponent(value.toWellFormed()));
  }
  own.delete("");
  const known = [...own];
  const knows = (text) => known.some((value) => text.includes(value));
  const shows = (text, words) => scrubText(text) !== text
    || NAMED_VALUE.test(text) || TOKEN.test(text) || HOOK.test(text) || holdsFlag(text) || hasBearer(text) || hasBasic(text) || hasUserInfo(text) || hasJwt(text)
    || (text.includes("sk-") && [...text.matchAll(SK_KEY)].some(([key]) => /[A-Z0-9]/.test(key)))
    || knows(text)
    || Boolean(words?.test(text));

  // words is a further pattern that is enough by itself.
  function holds(value, words = null) {
    if (typeof value !== "string" || value === "") return false;
    if (value.length > MAX_FIELD) return true;
    let text = value;
    for (let layer = 0; layer <= MAX_LAYERS; layer += 1) {
      for (const view of new Set([text, plainText(text), plainText(text.replace(COLOUR, " "))])) if (shows(view, words)) return true;
      const next = openString(text);
      if (next === text) return false;
      text = next;
    }
    // Still not at the end of it, so nobody read what is in there.
    return true;
  }
  return { holds, knows };
}
