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
// stands before it or after it. Words such as nginxapp-7, task- and KeyJson hold the
// letters of a short prefix, so for those no letter stands before it.
const TOKEN = new RegExp([
  "gh[pousr]_[A-Za-z0-9]{20}", "github_pat_[A-Za-z0-9_]{20}", "(?:AKIA|ASIA)[0-9A-Z]{16}", "gl(?:sa|c)_[A-Za-z0-9_+/=-]{16}",
  "xox[a-z]-[A-Za-z0-9]", "(?<![A-Za-z])(?:xapp|xwfp)-[0-9]", "(?<![A-Za-z0-9])sk-(?=[a-z_-]{0,512}[A-Z0-9])[A-Za-z0-9_-]{20}",
  "-----(?:BEGIN|END) [A-Z0-9 ]{1,40}-----",
].join("|"));
const HOOK = /(?:hooks\.slack(?:-gov)?\.com|webhook\.office\.com)(?::\d{1,5})?\/\S|outlook\.office(?:365)?\.com(?::\d{1,5})?\/webhook/i;
// One in quotes, or any word of eight signs, as for the scrubber.
const BEARER = /bearer\s+(?:["'`]\s*\S|\S{8})/i;
// Basic is an ordinary word as well, so what follows has to look encoded: it has a
// digit, a padding sign, a colon inside, or a capital after its first sign.
const BASIC = /[Bb][Aa][Ss][Ii][Cc]\s+(?:["'`]\s*)?(?=[^\s"'`]{6})(?:[^\s"'`]{0,512}(?:[0-9=]|:[^\s"'`])|[^\s"'`]{1,512}[A-Z])/;
// What stands before the @ of an address: a name or a token, or a name and a
// password. A password can hold a slash or a space. A host and its port are no name
// and password, and a slash ends a name. A quote or an angle bracket ends an address.
// A Kafka listener such as CONTROLLER://:9093 has a port and no host, and no slash after it.
const USERINFO = /:\/\/(?:[^\s/@"<>]{1,1024}@|:(?!\d{1,5}(?:[\s,;)\]}|']|$))[^@\n"<>]{1,1024}@|(?!\[[\da-fA-F:.]*\])[^\s/@:"<>|]{1,256}:(?!\s|\d{1,5}(?:[\s/?#,;)\]}>|"']|$))[^@\n"<>]{1,1024}@)/;

// Three parts with dots, the first one with eyJ in it. The second part of an encrypted
// token can be empty.
function hasJwt(text) {
  if (!text.includes("eyJ")) return false;
  for (const [word] of text.matchAll(/[\w.-]+/g)) {
    const parts = word.split(".");
    for (let i = 0; i + 2 < parts.length; i += 1) {
      const start = /(?:^|[^A-Za-z])eyJ/.exec(parts[i]);
      const at = start ? start.index + start[0].length - 3 : -1;
      if (at >= 0 && parts[i].length - at >= 11 && (parts[i + 1] === "" || parts[i + 1].length >= 8) && parts[i + 2].length >= 8) return true;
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
  return text.replace(/(?:\u001b\[|\u009b)[0-9;:?]{0,32}[A-Za-z]|\u001b[()*+][A-Za-z0-9]/g, "").replace(/(\p{M}{8})\p{M}+/gu, "$1").normalize("NFKC").replace(/[\t-\r]/g, " ").replace(/[\p{Cf}\p{Default_Ignorable_Code_Point}\u0000-\u001f\u007f-\u009f]/gu, "");
}

// A colour code as a space, for the check: it can stand inside a name or between two
// words. Some loggers drop its first sign. [5m is also a part of PromQL, so that form is
// not taken out of what is shown.
// eslint-disable-next-line no-control-regex
const COLOUR = /(?:\u001b\[|\u009b)[0-9;:?]{0,32}[A-Za-z]|\u001b[()*+][A-Za-z0-9]|\[[0-9;]{0,16}m/g;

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
  const shows = (text, words) => scrubText(text) !== text
    || NAMED_VALUE.test(text) || TOKEN.test(text) || HOOK.test(text) || hasJwt(text) || BEARER.test(text) || BASIC.test(text) || USERINFO.test(text)
    || known.some((value) => text.includes(value))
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
  return { holds };
}
