// What must never be stored, shown or sent on. This is a leaf module: it
// imports nothing, so k8s.mjs, triage.mjs, memory.mjs and bundle.mjs can all use it.

// Every pattern here runs on untrusted text, so each one must stay linear: no
// two unbounded runs that can overlap, and a bound on any run that precedes a
// word.
// A complete PEM block. The body stops at any run of five dashes, so a text full
// of BEGIN lines is not rescanned once per line.
const PEM = /-----BEGIN [A-Z0-9 ]{1,40}-----(?:[^-]|-(?!----))*?-----END [A-Z0-9 ]{1,40}-----/g;
// A BEGIN line with no END line: the marker and the base64 lines after it, nothing else.
const PEM_OPEN = /-----BEGIN [A-Z0-9 ]{1,40}-----(?:\r?\n[A-Za-z0-9+/=]+[ \t]*(?=\r?\n|$))*/g;
const CREDENTIAL_WORDS = "token|password|passwd|secret|credential|passphrase|api[_-]?key|apikey|private[_-]?key|bearer|authorization";
// Flag names only. token and secret must not continue into a lowercase letter,
// so --max-tokens and --tokens are left alone, while --token, --token-file and
// --tokenFile still match.
const FLAG_WORDS = "token(?![a-z])|password|passwd|secret(?![a-z])|credentials?|passphrase|api[_-]?key|apikey|private[_-]?key|bearer|authorization";
// Node 22 rejects an inline (?-i:) group. Fold each letter by hand and leave
// the lowercase lookahead as written, so the flag match is case-insensitive
// without also folding [a-z].
function foldLetters(source) {
  let out = "";
  for (let i = 0; i < source.length; i += 1) {
    if (source.startsWith("(?![a-z])", i)) {
      out += "(?![a-z])";
      i += "(?![a-z])".length - 1;
      continue;
    }
    const ch = source[i];
    if (ch >= "a" && ch <= "z") out += `[${ch}${ch.toUpperCase()}]`;
    else if (ch >= "A" && ch <= "Z") out += `[${ch.toLowerCase()}${ch}]`;
    else out += ch;
  }
  return out;
}
const flagWords = foldLetters(FLAG_WORDS);
const fileFlags = foldLetters("kubeconfig|client-key|client-certificate");
// A flag, with one or two dashes, whose name holds a credential word, plus the
// three file flags. A value that opens with a quote runs to the matching quote
// on the same line.
const SECRET_FLAG = new RegExp(`((?<![\\w-])--?[A-Za-z0-9_.-]{0,64}(?:${flagWords}|${fileFlags})[A-Za-z0-9_.-]{0,64}(?:\\s*=\\s*|\\s+))(?:"[^"\\n]*"|'[^'\\n]*'|\\S+)`, "g");
// user:password@ in a URL.
const URL_USERINFO = /(:\/\/)[^\s/@:]{1,64}:[^\s/@]{1,128}@/g;
const WEBHOOK = /https?:\/\/\S{0,200}?(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)\S*/gi;
// xoxb-, xoxp- and the rest, the app-level xapp-, the workflow xwfp-, and the
// rotating xoxe- and xoxe.xoxb- forms.
const SLACK_TOKEN = /\b(?:xoxe\.)?(?:xox[a-z]|xapp|xwfp)-[A-Za-z0-9-]+\b/g;
// The Socket Mode address carries a ticket, so all of it is a secret. A quote is
// not part of an address: it closes the value the address is in.
const SLACK_SOCKET = /\bwss?:\/\/[^\s"']+/gi;
// Grafana service account and cloud tokens.
const GRAFANA_TOKEN = /\bgl(?:sa|c)_[A-Za-z0-9_+/=-]{16,}/g;
// A JSON Web Token (a Microsoft Graph bearer token is one): three parts with dots,
// of at least 11, 8 and 8 characters. The first one starts with eyJ, at the start
// of a part or after a dash. A single pattern for it would scan a long word again
// from each eyJ in it, so a word is taken whole and looked at part by part.
const DOTTED_WORD = /[A-Za-z0-9_.-]+/g;
function markJwt(text, mark) {
  if (!text.includes("eyJ")) return;
  for (const word of text.matchAll(DOTTED_WORD)) {
    if (!word[0].includes("eyJ")) continue;
    const parts = word[0].split(".");
    let at = word.index;
    for (let i = 0; i < parts.length; i += 1) {
      const start = /(?:^|-)eyJ/.exec(parts[i]);
      const from = start ? start.index + start[0].length - 3 : -1;
      if (from >= 0 && parts[i].length - from >= 11 && parts[i + 1]?.length >= 8 && parts[i + 2]?.length >= 8) {
        const length = parts[i].length + parts[i + 1].length + parts[i + 2].length + 2;
        mark(at + from, at + length);
        at += length + 1;
        i += 2;
      } else at += parts[i].length + 1;
    }
  }
}
// A token that stands by itself, with no flag or name in front of it. The fixed
// prefix is what is matched. Each pattern has one run after the prefix, so it
// stays linear.
const GITHUB_TOKEN = /\bgh[pousr]_[A-Za-z0-9]{20,}\b/g;
const GITHUB_PAT = /\bgithub_pat_[A-Za-z0-9_]{20,}\b/g;
const AWS_ACCESS_KEY_ID = /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g;
// A known provider prefix may mix hyphens and underscores after that prefix.
// A bare key is twenty letters or digits. A hyphenated name is not a key.
// A bare key that mixes in an underscore is marked by forEachMixedApiKey, which
// reads each run once so a long chain of sk- stays linear.
const API_KEY_PREFIX = /\bsk-(?:(?:ant|proj|svcacct|or-v1)-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})\b/g;

// A bare sk- key of at least twenty characters that includes an underscore.
// Each run is read once, and the next search starts after it, so many sk-
// starts in one chain stay linear. A hyphenated topic or integration id has
// no underscore and is left alone.
function forEachMixedApiKey(text, visit) {
  let at = 0;
  while (at < text.length) {
    const start = text.indexOf("sk-", at);
    if (start < 0) return;
    if (start > 0 && /[A-Za-z0-9_]/.test(text[start - 1])) {
      at = start + 3;
      continue;
    }
    let end = start + 3;
    let underscore = false;
    while (end < text.length) {
      const code = text.charCodeAt(end);
      const word = (code >= 48 && code <= 57) || (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95 || code === 45;
      if (!word) break;
      if (code === 95) underscore = true;
      end += 1;
    }
    if (underscore && end - (start + 3) >= 20 && visit(start, end) === false) return;
    at = end;
  }
}

function holdsMixedApiKey(text) {
  let found = false;
  forEachMixedApiKey(text, () => {
    found = true;
    return false;
  });
  return found;
}

// Free text from a cluster or an incident is not a credential field by name, so
// it can echo a credential back. This adds the shapes it can carry: an
// Authorization or Bearer value, and name=value / name: value for the usual
// secret names. The shape is what is caught, never a particular value.
// The name ends in a credential word, with up to 32 word characters, dots or
// dashes in front (KAFKA_PASSWORD, ssl.keystore.password), and may then add
// key or value (secretKey, AWS_SECRET_ACCESS_KEY, clientSecretValue). Nothing
// else may follow the word, so token-expiry, tokens and secretName are left alone.
const SECRET_WORDS_040 = "(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?)(?:[_.-]?(?:key|value))?";
export const SECRET_WORDS = "(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|signing[_-]?key|encryption[_-]?key|connection[_-]?string|sasl[_.-]?jaas[_.-]?config|credentials?|jwt)(?:[_.-]?(?:key|value))?";
const SECRET_PAIR = new RegExp(`(${SECRET_WORDS_040}["']?\\s*[:=]\\s*)(?!\\[redacted\\])(?:"[^"\\n]*"|'[^'\\n]*'|["']?[^\\s"',;)}\\]]+)`, "gi");
const AUTH_HEADER = /\b(authorization["']?\s*[:=]\s*["']?)(?:bearer\s+|basic\s+)?[^\s"',;]+/gi;
const BEARER = /\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi;

// How a text is scrubbed. The decision is in docs/chat-intake.md, "The scrubber".
//
// Every rule looks at the same text and marks what it would hide. No rule sees text
// that another rule changed: a link that is taken out can hold the closing quote of
// a value, and the rest of that value would stay. All marks are merged and hidden.
//
// One of the inputs is the list of 0.4.0, which did replace one pattern after the
// other. What it hid stays hidden, so a rule can be added here and no text shows
// more than it did. Do not add a pattern to this list, and do not change one that
// is in it. Each entry is a pattern, and how much of a match stays at its end; what
// stays at its start is the first group.
const SLACK_TOKEN_040 = /\bxox[baprs]-[A-Za-z0-9-]+\b/g;
const ALWAYS_040 = [
  [PEM], [PEM_OPEN], [SECRET_FLAG], [WEBHOOK], [URL_USERINFO, 1], [SLACK_TOKEN_040],
  [GITHUB_TOKEN], [GITHUB_PAT], [AWS_ACCESS_KEY_ID], [API_KEY_PREFIX],
];
const FREE_TEXT_040 = [[AUTH_HEADER], [BEARER], [SECRET_PAIR]];

// Token shapes that stand by themselves. An address ends at a quote here: it closes
// the value the address is in.
const ADDRESS_USERINFO = /(:\/\/)[^\s/@:"']{1,64}:[^\s/@"']{1,128}@/g;
const ADDRESS_WEBHOOK = /https?:\/\/[^\s"']{0,200}?(?:hooks\.slack\.com|webhook\.office\.com|outlook\.office\.com\/webhook)[^\s"']*/gi;
const ALWAYS = [
  [PEM], [PEM_OPEN], [ADDRESS_WEBHOOK], [ADDRESS_USERINFO, 1], [SLACK_TOKEN], [SLACK_SOCKET], [GRAFANA_TOKEN],
  [GITHUB_TOKEN], [GITHUB_PAT], [AWS_ACCESS_KEY_ID], [API_KEY_PREFIX],
];

// A name is looked for apart from its value, so a value that is read too far does
// not swallow the next name. A name inside JSON inside a string has backslashes
// before its closing quote. In "password=": "x" the quoted name has the = in it.
const NAME_END = `(?:\\\\{0,8}["'])?\\s*[:=]\\s*`;
const KEY_END = `=\\\\{0,8}["']\\s*:\\s*(?=\\\\{0,8}["'])`;
const FLAG_NAME = new RegExp(`(?<![\\w-])--?[A-Za-z0-9_.-]{0,64}(?:${flagWords}|${fileFlags})[A-Za-z0-9_.-]{0,64}(?:\\s*=\\s*|\\s+)`, "g");
const PAIR_NAME = new RegExp(`${SECRET_WORDS}(?:${KEY_END}|${NAME_END})`, "gi");
const JSON_NAME = new RegExp(`${SECRET_WORDS}(?:\\\\{0,8}["'])?\\s*[:=]\\s*"`, "gi");
const GLUED_WORDS = "password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|signing[_-]?key|encryption[_-]?key|connection[_-]?string|sasl[_.-]?jaas[_.-]?config|credentials?|jwt|authorization";
const GLUED_FIRST = new RegExp(`(?<![\\w-])(?:[\\w.-]{0,32}(?:${GLUED_WORDS}|pwd)|password\\d{1,3})\\s*[:=]\\s*(?:\\[redacted\\]|"[^"\\n]*"|'[^'\\n]*'|[^[\\]\\s"',;]{1,200}),(?![\\s"']|\\[redacted\\])([^\\s"',;)}\\]]{1,200})`, "gid");
const GLUED_NEXT = new RegExp(`(?<![\\w-])(?:[\\w.-]{0,32}(?:${GLUED_WORDS}|pwd)|password\\d{1,3})\\s*[:=]\\s*(?:"[^"\\n]*"|'[^'\\n]*'|[^[\\]\\s"',;]{1,200}),(?![\\s"']|\\[redacted\\])([^\\s"',;)}\\]]{1,200})`, "gid");
const LONG_NAME = new RegExp(`(?<![\\w-])[\\w.-]{0,32}(?:${GLUED_WORDS})\\s*[:=]\\s*`, "gi");
const NAMED_BETWEEN = String.raw`(?:\s*,\s*(?:\\{0,8}")(?!value(?:\\{0,8}")\s*:)[^"\\]{1,80}(?:\\{0,8}")\s*:\s*(?:(?:\\{0,8}")[^"\\]*(?:\\{0,8}")|[^,}\s]{1,80})){0,6}`;
const NAMED_PATTERNS = [
  [new RegExp(String.raw`(?:\\{0,8}")(?:name|key)(?:\\{0,8}")\s*:\s*(?:\\{0,8}")([^"\\]{1,80})(?:\\{0,8}")${NAMED_BETWEEN}\s*,\s*(?:\\{0,8}")value(?:\\{0,8}")\s*:\s*(?:\\{0,8}")`, "gi"), 1],
  [new RegExp(String.raw`(?:\\{0,8}")value(?:\\{0,8}")\s*:\s*(?:\\{0,8}")([^"\\]*)(?:\\{0,8}")\s*,\s*(?:\\{0,8}")(?:name|key)(?:\\{0,8}")\s*:\s*(?:\\{0,8}")([^"\\]{1,80})(?:\\{0,8}")`, "gi"), 2],
];
const AUTH_NAME = new RegExp(`\\bauthorization${NAME_END}`, "gi");
const AUTH_KEY = new RegExp(`(?<=["'])authorization${KEY_END}`, "gi");
const PRIVATE_KEY = /-----BEGIN [A-Z0-9 ]{0,33}PRIVATE KEY-----/g;
const REDACTED = "[redacted]";

// The next match at or after a position. Positions only grow, so a match that is
// still ahead is not looked for again, and many names on one line stay linear.
function seeker(text, source) {
  const pattern = new RegExp(source, "g");
  let from = -1;
  let found = null;
  return (at) => {
    if (from < 0 || at < from || (found && found.index < at)) {
      pattern.lastIndex = at;
      found = pattern.exec(text);
    }
    from = at;
    return found;
  };
}

// Mark the values of one kind of name.
//   unquoted  what ends a value without quotes
//   scheme    a word before such a value, as in "Bearer VALUE"
//   inside    leave the quotes, and mark what is between them
// A mark comes with the place of the whole value, quotes included, and with whether
// the value is closed: it has both quotes, and the first one can only open it. A
// closed value tells up to where another one is inside it.
// closing gets each quote that closes a string, and how that was seen.
function markValues(text, names, mark, { unquoted, scheme, inside = false, closing }) {
  const opener = /(\\{0,8})(["'])/y;
  const stop = seeker(text, unquoted);
  const lineEnd = seeker(text, "\\n");
  const closers = new Map();
  const counted = { at: 0, '"': 0, "'": 0 };
  const last = { '"': -1, "'": -1 };
  // Whether this quote closes a string that the name is the end of, as in
  // url="demo;password=" next: its line has an open quote, and nothing follows it.
  // A hidden value can take a quote with it, so the count alone would change from one
  // round to the next. The quote before this one also tells, when it stands where a
  // string begins. Before & | < > : . and /> only that counts: a value can start with them,
  // and the odd quote can be the one in "can't".
  let begins = false;
  let byCount = false;
  const closesString = (at, quote) => {
    for (; counted.at < at; counted.at += 1) {
      const char = text[counted.at];
      if (char === "\n") {
        counted['"'] = counted["'"] = 0;
        last['"'] = last["'"] = -1;
      } else if (char === '"' || char === "'") {
        counted[char] += 1;
        last[char] = counted.at;
      }
    }
    const before = last[quote];
    begins = before >= 0 && /\S/.test(text[before + 1])
      && /(?:^|[\s,;:=&()[\]{}<>])\\{0,8}$/.test(text.slice(Math.max(0, before - 9), before));
    byCount = at + 1 >= text.length || /[\s,;)}\]]/.test(text[at + 1]);
    return (byCount && counted[quote] % 2 === 1) || (begins && (byCount || /^(?:[&|<>:.]|\/>)/.test(text.slice(at + 1, at + 3))));
  };
  for (const name of text.matchAll(names)) {
    const start = name.index + name[0].length;
    if (start >= text.length || text.startsWith(REDACTED, start)) continue;
    opener.lastIndex = start;
    const open = opener.exec(text);
    if (!open) {
      let from = start;
      if (scheme) {
        scheme.lastIndex = start;
        from += scheme.exec(text)?.[0].length ?? 0;
      }
      const end = stop(from)?.index ?? text.length;
      if (end > from) mark(start, end, start, end);
      continue;
    }
    // The quote that closes a value has no more backslashes than the one that opened
    // it, or as many after some that stand for a backslash at the end of the value.
    // Any other quote with more of them is part of the value.
    const [, slashes, quote] = open;
    const key = `${slashes.length}${quote}`;
    if (!closers.has(key)) closers.set(key, seeker(text, `(?<!\\\\)(?:\\\\{0,${slashes.length}}|\\\\{${slashes.length}}(?:\\\\{${2 * (slashes.length + 1)}})+)${quote}|\\n`));
    const inner = start + open[0].length;
    const close = closers.get(key)(inner);
    const opens = !closesString(inner - 1, quote);
    // A quote that ends a string is not paired with the end of the string around it.
    const outer = !opens && begins && close?.[0].length <= slashes.length;
    if (close && close[0] !== "\n" && !outer) {
      const after = close.index + close[0].length;
      // With a string that is open before the name, as in url="demo;password=": token="x",
      // the last quote can be the first one of the next value. That is not inside. When
      // only the count of the quotes says so, the next value has to be closed as well.
      const odd = counted[quote] % 2 === 1;
      mark(inside ? inner : start, inside ? close.index : after, start, after, !opens ? -1 : begins ? close.index : after, odd ? close.index : after);
    } else if (opens) {
      const end = lineEnd(inner)?.index ?? text.length;
      if (end > inner) mark(inside ? inner : start, end, start, end);
    } else closing.push({ quote, began: last[quote], begins, byCount, from: start, to: inner });
  }
}

// What the list of 0.4.0 hides, as places in the text it was given. For each
// character of the changed text, starts and ends say where it came from.
function markAs040(text, stages, mark) {
  let now = text;
  let starts = null;
  let ends = null;
  for (const [pattern, tail = 0] of stages) {
    const cuts = [];
    for (const match of now.matchAll(pattern)) {
      const from = match.index + (match[1]?.length ?? 0);
      const to = match.index + match[0].length - tail;
      if (to > from) cuts.push([from, to]);
    }
    if (cuts.length === 0) continue;
    const size = now.length + cuts.reduce((sum, [from, to]) => sum + REDACTED.length - (to - from), 0);
    const nextStarts = new Int32Array(size);
    const nextEnds = new Int32Array(size);
    const out = [];
    let read = 0;
    let write = 0;
    const keep = (to) => {
      out.push(now.slice(read, to));
      for (; read < to; read += 1, write += 1) {
        nextStarts[write] = starts ? starts[read] : read;
        nextEnds[write] = ends ? ends[read] : read + 1;
      }
    };
    for (const [from, to] of cuts) {
      keep(from);
      const first = starts ? starts[from] : from;
      const last = ends ? ends[to - 1] : to;
      mark(first, last);
      out.push(REDACTED);
      nextStarts.fill(first, write, write + REDACTED.length);
      nextEnds.fill(last, write, write + REDACTED.length);
      write += REDACTED.length;
      read = to;
    }
    keep(now.length);
    now = out.join("");
    starts = nextStarts;
    ends = nextEnds;
  }
}

// A hidden value can take a quote with it. A later quote that closes a string would
// then look like one that opens a value, and the rest of its line would go. So the
// quotes that stay are counted, and a quote that would be misread is hidden as well.
function hideOrphans(text, marks, closing) {
  const seen = { '"': 0, "'": 0 };
  const last = { '"': -1, "'": -1 };
  const extra = [];
  let at = 0;
  let mark = 0;
  let hiddenTo = 0;
  const hidden = (place) => {
    for (; mark < marks.length && marks[mark][0] <= place; mark += 1) hiddenTo = Math.max(hiddenTo, marks[mark][1]);
    return place < hiddenTo;
  };
  closing.sort((a, b) => a.from - b.from);
  for (const { quote, began, begins, byCount, from, to } of closing) {
    for (; at < from; at += 1) {
      if (hidden(at)) continue;
      const char = text[at];
      if (char === "\n") seen['"'] = seen["'"] = 0;
      else if (char === '"' || char === "'") {
        seen[char] += 1;
        last[char] = at;
      }
    }
    if (hidden(from)) continue;
    // Next to a hidden text nothing tells any more that the quote ends a string.
    if (!hidden(to) && ((byCount && seen[quote] % 2 === 1) || (begins && last[quote] === began))) continue;
    extra.push([from, to]);
    hiddenTo = to;
  }
  for (const next of extra) marks.push(next);
  marks.sort((a, b) => a[0] - b[0]);
}

// A word of only small letters is ordinary. "the password is set" and
// "authorization failed" stay. A digit or a capital is a value.
function ordinaryWord(token) {
  return /^[a-z]+$/.test(String(token).replace(/[.,;:!?)]+$/, ""));
}

// Forms that free text still showed after 0.4.0. Each scan is bounded. A comma
// hides the next value only when it is glued on, with no space: a flag writes a
// space on purpose so "--password=a,orders" stays stable as "[redacted] ,orders".
function markListed(text, mark, first) {
  const take = (from, to) => {
    if (to > from && text.slice(from, to) !== "[redacted]") mark(from, to);
  };
  const hasColon = text.includes(":");
  const hasEquals = text.includes("=");
  const hasAssign = hasColon || hasEquals;
  if (hasAssign && text.includes('"') && text.includes("\n")) {
    for (const name of text.matchAll(JSON_NAME)) {
      let at = name.index - 1;
      // Walk backward over arbitrary-length key prefixes without a regex quantifier.
      while (at >= 0 && /[\w.-]/.test(text[at])) at -= 1;
      const floor = Math.max(0, at - 7);
      while (at >= floor && /[\s"']/.test(text[at])) at -= 1;
      if (at < 0 || (text[at] !== "{" && text[at] !== "," && text[at] !== "[")) continue;
      const open = name.index + name[0].length - 1;
      const start = open + 1;
      const limit = Math.min(text.length, start + 4096);
      let i = start;
      let newline = false;
      let closed = -1;
      while (i < limit) {
        if (text[i] === "\\") {
          i += 2;
          continue;
        }
        if (text[i] === "\n") newline = true;
        if (text[i] === '"') {
          closed = i;
          break;
        }
        i += 1;
      }
      if (!newline || closed < 0) continue;
      let j = closed + 1;
      while (j < text.length && /[ \t\r]/.test(text[j])) j += 1;
      const next = text[j] ?? "";
      if (next !== "" && next !== "\n" && next !== "," && next !== "}" && next !== "]") continue;
      take(open, closed + 1);
    }
  }
  // A placeholder value is only read on the first round. A later round wrote that
  // placeholder itself, and the comma after it belongs to the text that was beside it.
  // The pattern stops after 200 characters so a long line cannot make it
  // backtrack. Anything past that bound is read here, one character at a time.
  const takeCommaTails = (commaAt) => {
    let to = commaAt;
    while (text[to] === ",") {
      const next = text[to + 1] ?? "";
      if (!next || /[\s"']/.test(next) || text.startsWith("[redacted]", to + 1)) break;
      let end = to + 1;
      while (end < text.length && !/[\s"',;)}\]]/.test(text[end])) end += 1;
      if (end === to + 1) break;
      take(to + 1, end);
      to = end;
    }
  };
  if (hasAssign && text.includes(",")) {
    const glued = first ? GLUED_FIRST : GLUED_NEXT;
    for (const match of text.matchAll(glued)) {
      // A leading dash is a flag. Its value keeps the space the flag rule writes.
      if (text[match.index] === "-") continue;
      // The span is the captured value, then every later value glued on with a comma
      // and no space. One pass used to leave the third value in place.
      takeCommaTails(match.indices[1][0] - 1);
    }
    // A value longer than the bound hides the comma from the pattern above. The
    // name rules already hide that value. The tokens after the comma do not.
    // The search resumes at the end of each value, so one long value is read once.
    LONG_NAME.lastIndex = 0;
    let found = LONG_NAME.exec(text);
    while (found) {
      const begin = found.index;
      let resume = begin + found[0].length;
      if (text[begin] !== "-") {
        const start = resume;
        const head = text[start] ?? "";
        if (head && head !== '"' && head !== "'" && head !== "[" && !/[\s,;]/.test(head)) {
          let end = start;
          let pastBound = false;
          while (end < text.length && !/[\[\]\s"',;]/.test(text[end])) {
            if (end - start >= 200) pastBound = true;
            end += 1;
          }
          if (end > resume) resume = end;
          if (pastBound && text[end] === ",") takeCommaTails(end);
        }
      }
      if (resume <= begin) resume = begin + 1;
      if (LONG_NAME.lastIndex < resume) LONG_NAME.lastIndex = resume;
      found = LONG_NAME.exec(text);
    }
  }
  if (hasAssign) {
    const assigned = /(?<![\w-])(pwd|password\d{1,3})\s*[:=]\s*(?:"([^"\n]*)"|'([^'\n]*)'|([^[\]\s"',;]{1,200}))/gid;
    for (const match of text.matchAll(assigned)) {
      const group = match[2] != null ? 2 : match[3] != null ? 3 : match[4] != null ? 4 : 0;
      if (!group) continue;
      const value = match[group];
      if (!value || value === "[redacted]") continue;
      // The quotes stay. Measuring from the end of the match hides the first
      // character of a quoted value and takes the closing quote.
      let from = match.indices[group][0];
      let to = match.indices[group][1];
      if (group === 4) {
        while (to < text.length && !/[\[\]\s"',;]/.test(text[to])) to += 1;
      }
      take(from, to);
      if (group === 4 && to > match.indices[group][1] && text[to] === ",") takeCommaTails(to);
    }
  }
  const sentence = /\bpassword is\s+(\S+)/gi;
  for (const match of text.matchAll(sentence)) {
    if (ordinaryWord(match[1])) continue;
    take(match.index + match[0].length - match[1].length, match.index + match[0].length);
  }
  if (hasAssign) {
    const typed = /[“”„«»‘’]\s*(?:password|passwd|passphrase|secret|token|api[_-]?key|authorization)\s*[“”„«»‘’]?\s*[:=]\s*([“”„«»‘’]([^“”„«»‘’]*)[“”„«»‘’]|(\S+))/gid;
    for (const match of text.matchAll(typed)) {
      const group = match[2] != null ? 2 : 3;
      const raw = match[group] ?? "";
      const trimmed = raw.replace(/[“”„«»‘’]+$/g, "");
      if (!trimmed || trimmed === "[redacted]") continue;
      const from = match.indices[group][0];
      take(from, from + trimmed.length);
    }
  }
  // A flag that is not the first element of the list is still a flag.
  if (text.includes("[") || text.includes(",")) {
    const listed = /(?:\[|,)\s*["']--?(?:password|passwd|secret|token|passphrase|authorization|api-key|apikey|client-key|kubeconfig|bearer)["']\s*,\s*["']([^"']+)["']/gid;
    for (const match of text.matchAll(listed)) {
      if (match[1] === "[redacted]") continue;
      take(match.indices[1][0], match.indices[1][1]);
    }
  }
  // The value stops before a quote, a bracket, or punctuation that closes the JSON
  // around it. A bracket is a delimiter: the placeholder starts with one, and
  // reading into it would leave a closing bracket to grow on the next pass.
  if (hasEquals) {
    const sig = /[?&]sig=([^&#\s"'`,;)}\]\[]+)/gid;
    for (const match of text.matchAll(sig)) {
      let from = match.indices[1][0];
      let to = match.indices[1][1];
      // A sentence period is not part of the value. A JSON delimiter is already
      // outside the match, and the value itself still has to be eight characters.
      if (text[to - 1] === "." && to - from > 8) to -= 1;
      if (to - from < 8 || text.slice(from, to) === "[redacted]") continue;
      take(from, to);
    }
  }
  if (hasColon) {
    const redis = /:\/\/:(\d{1,5},[^\s@]{0,180}\/[^\s@]{0,80})@/g;
    for (const match of text.matchAll(redis)) {
      take(match.index + match[0].length - match[1].length - 1, match.index + match[0].length - 1);
    }
  }
  if (hasColon && text.includes('"')) {
    const secretName = NAMED_SECRET_KEY;
    for (const [pattern, nameGroup] of NAMED_PATTERNS) {
      for (const match of text.matchAll(pattern)) {
        const name = match[nameGroup];
        if (!secretName.test(name)) continue;
        if (nameGroup === 1) {
          const from = match.index + match[0].length;
          let to = from;
          // An escaped quote that closes the value stays put, backslash included.
          // A quote escaped inside the value is part of the value.
          while (to < text.length && text[to] !== "\n") {
            if (text[to] === "\\" && text[to + 1] === '"') {
              const after = text[to + 2] ?? "";
              if (after === "" || after === "," || after === "}" || after === "]" || after === "\n") break;
              to += 2;
              continue;
            }
            if (text[to] === '"') break;
            if (text[to] === "\\") {
              to += 2;
              continue;
            }
            to += 1;
          }
          if (to > from) take(from, to);
        } else if (match[1] && match[1] !== "[redacted]") {
          const opened = /(?:\\{0,8}")value(?:\\{0,8}")\s*:\s*(?:\\{0,8}")/i.exec(match[0]);
          if (!opened) continue;
          const from = match.index + opened.index + opened[0].length;
          take(from, from + match[1].length);
        }
      }
    }
  }
  // At the start of the text, after a newline, or mid-sentence. A following
  // colon is an assignment, which the name rules already read.
  const started = /(?:^|\n|(?<=\s))authorization(?!\s*[:=])\s+(\S+)/gi;
  for (const match of text.matchAll(started)) {
    if (ordinaryWord(match[1])) continue;
    const from = match.index + match[0].length - match[1].length;
    take(from, from + match[1].replace(/[.,;:!?)]+$/, "").length);
  }
  const mechanism = /oauthbearer["'`]?(?:\s*[:=]\s*|\s+)/gi;
  const noWord = /\d|=$|^(?=.*[+/~_])[._~+/-]{2,}$/;
  let read = 0;
  for (const found of text.matchAll(mechanism)) {
    const start = found.index + found[0].length;
    const quote = text[start];
    if (quote === '"' || quote === "'" || quote === "`") {
      let i = start + 1;
      while (i < text.length && /\s/.test(text[i])) i += 1;
      const end = text.indexOf(quote, i);
      if (end > i) take(i, end);
      else {
        const word = /\S+/.exec(text.slice(i));
        if (word) take(i, i + word[0].length);
      }
      continue;
    }
    if (start < read) continue;
    const word = /\S+/.exec(text.slice(start));
    if (!word) continue;
    if (noWord.test(word[0])) take(start, start + word[0].length);
    read = start + word[0].length;
  }
}

// A placeholder that this round writes can sit against a comma. The next scrub then
// reads that placeholder as a value and takes the token. A space is written only
// when that would happen. A token this round already hides stays against the comma.
function placeholderGlues(text, from, to) {
  if (text[to] !== ",") return false;
  const after = text[to + 1] ?? "";
  if (!after || /[\s"']/.test(after) || text.startsWith("[redacted]", to + 1)) return false;
  const head = text.slice(Math.max(0, from - 96), from);
  const tail = text.slice(to + 1, Math.min(text.length, to + 1 + 200));
  const probe = `${head}[redacted],${tail}`;
  const tailAt = head.length + "[redacted],".length;
  const glued = /(?<![\w-])(?:[\w.-]{0,32}(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|signing[_-]?key|encryption[_-]?key|connection[_-]?string|sasl[_.-]?jaas[_.-]?config|credentials?|jwt|authorization|pwd)|password\d{1,3})\s*[:=]\s*\[redacted\],(?![\s"']|\[redacted\])([^\s"',;)}\]]{1,200})/gi;
  for (const match of probe.matchAll(glued)) {
    if (match.index + match[0].length - match[1].length === tailAt) return true;
  }
  return false;
}

function hideOnce(text, free, first = false) {
  const marks = [];
  const found = [];
  const mark = (from, to, start = from, end = to, last = -1, shared = last) => found.push({ from, to, start, end, last, shared });
  markAs040(text, free ? [...ALWAYS_040, ...FREE_TEXT_040] : ALWAYS_040, (from, to) => marks.push([from, to]));
  for (const [pattern, tail = 0] of free ? [...ALWAYS, [BEARER]] : ALWAYS) {
    for (const match of text.matchAll(pattern)) mark(match.index + (match[1]?.length ?? 0), match.index + match[0].length - tail);
  }
  forEachMixedApiKey(text, mark);
  markJwt(text, mark);
  // A private key with no END line. Its body can be on the same line, with \n written
  // out. No key holds a quote, so one ends the string the key is in.
  if (text.includes("PRIVATE KEY-----")) {
    const keyEnd = seeker(text, "\\\\{0,8}[\"']|\\n");
    const blocks = [...text.matchAll(PEM)];
    let block = 0;
    for (const match of text.matchAll(PRIVATE_KEY)) {
      while (block < blocks.length && blocks[block].index + blocks[block][0].length <= match.index) block += 1;
      if (!(blocks[block]?.index <= match.index)) mark(match.index, keyEnd(match.index)?.index ?? text.length);
    }
  }
  const flagValues = new Set();
  const authValues = new Set();
  const closing = [];
  // 0.4.0 reads a flag value without quotes up to the next space, and that is marked
  // above. A flag that it did not see ends at a quote too: the string ends there.
  if (text.includes("-")) {
    markValues(text, FLAG_NAME, (from, ...rest) => {
      flagValues.add(from);
      mark(from, ...rest);
    }, { unquoted: "\\\\{0,8}[\"']|\\s", closing });
    for (const { from } of closing) flagValues.add(from);
  }
  if (free) {
    markListed(text, (from, to) => marks.push([from, to]), first);
    if (text.includes(":") || text.includes("=")) {
      markValues(text, AUTH_KEY, mark, { unquoted: "[\\s\"',;]", closing });
      markValues(text, PAIR_NAME, mark, { unquoted: "[\\s\"',;)}\\]]", closing });
      markValues(text, AUTH_NAME, (from, to, start, ...rest) => {
        authValues.add(from).add(start);
        mark(from, to, start, ...rest);
      }, { unquoted: "[\\s\"',;]", scheme: /(?:bearer|basic)\s+/iy, inside: true, closing });
    }
  }
  // What starts inside a closed value ends with it. Otherwise a flag or a link in the
  // value would take the fields after it. What 0.4.0 hides stays hidden.
  found.sort((a, b) => a.start - b.start || b.last - a.last);
  let value = { to: 0, last: 0, shared: 0 };
  const quoted = new Map();
  for (const next of found) {
    const inside = next.start < value.last && !(next.last >= 0 && next.start >= value.shared);
    const to = inside ? Math.min(next.to, value.to) : next.to;
    if (to > next.from) marks.push([next.from, to]);
    if (!inside && next.last >= 0) value = next;
    if (!inside && next.start < next.from && next.end > next.to) quoted.set(next.from, next);
  }
  if (marks.length === 0) return text;
  marks.sort((a, b) => a[0] - b[0]);
  // A value that leaves its quotes can lose the second one to another rule. The first
  // one goes as well, or the next round would take it for a quote that is not closed.
  if (quoted.size > 0) {
    const first = [];
    let [from, to] = marks[0];
    for (const next of [...marks.slice(1), [Infinity, Infinity]]) {
      if (next[0] <= to) {
        if (next[1] > to) to = next[1];
        continue;
      }
      if (to > quoted.get(from)?.to) first.push([quoted.get(from).start, from]);
      [from, to] = next;
    }
    for (const next of first) marks.push(next);
    marks.sort((a, b) => a[0] - b[0]);
  }
  if (closing.length > 0) hideOrphans(text, marks, closing);
  const out = [];
  let read = 0;
  let [from, to] = marks[0];
  for (const next of [...marks.slice(1), [Infinity, Infinity]]) {
    if (next[0] <= to) {
      if (next[1] > to) to = next[1];
      continue;
    }
    const ends = flagValues.has(from) ? /\s/ : authValues.has(from) ? /[\s"',;]/ : null;
    out.push(text.slice(read, from), REDACTED);
    // The value of a flag without quotes ends at a space, and one of an authorization
    // name at a space or a quote. The quotes are hidden now, so a space ends it here.
    // Without one, the next scrub would take what follows.
    let separated = false;
    if (ends && to < text.length && !ends.test(text[to])) {
      out.push(" ");
      separated = true;
    }
    read = to;
    if (!separated && next[0] > to + 1 && placeholderGlues(text, from, to)) {
      out.push(", ");
      read = to + 1;
    }
    [from, to] = next;
  }
  out.push(text.slice(read));
  return out.join("");
}

// A text can be scrubbed twice on its way to a file, and the second time must change
// nothing. A placeholder can bring two things together that were apart, so this goes
// on until nothing changes. Ordinary text needs one round and a second one to see
// that. A text that is still changing after the last round was built to do so, and
// nothing of it is kept.
const MAX_ROUNDS = 12;
function hide(value, free) {
  let text = String(value ?? "");
  for (let round = 0; round < MAX_ROUNDS; round += 1) {
    const next = hideOnce(text, free, round === 0);
    if (next === text) return text;
    text = next;
  }
  return REDACTED;
}

// Remove what must never be stored or shared: PEM blocks, credential flags,
// webhook URLs, Slack tokens and Socket Mode addresses, Grafana tokens, JSON Web
// Tokens, GitHub tokens, AWS access key IDs, and sk- API keys. No length limit;
// each caller picks its own.
export function redactSecrets(value) {
  return hide(value, false);
}

// A flag whose name holds a credential word and that is followed by a value,
// as --token VALUE, --token=VALUE or --password VALUE. The value is not looked
// at. A flag with no credential word in its name, like --tail 5, is not caught.
const CREDENTIAL_FLAG = new RegExp(`(?:^|\\s)--?[A-Za-z0-9_.-]{0,64}(?:${flagWords})[A-Za-z0-9_.-]{0,64}(?:=|\\s+)\\S`);

export function holdsCredentialFlag(text) {
  return CREDENTIAL_FLAG.test(String(text ?? ""));
}

// A token, a key, a webhook, a private key, a user and a password in a URL, a
// Bearer value, or a credential flag. A note that contains one is refused,
// because the note file would be the only copy. A sentence that names a secret,
// and a resource called password, token or secret, are not one of these.
const CLEAR_CREDENTIAL = [
  /-----BEGIN [A-Z0-9 ]{0,33}PRIVATE KEY-----/,
  /https?:\/\/\S{0,200}?(?:hooks\.slack(?:-gov)?\.com|webhook\.office\.com|outlook\.office(?:365)?\.com\/webhook)\S*/i,
  /\b(?:xoxe\.)?(?:xox[a-z]|xapp|xwfp)-[A-Za-z0-9-]+/,
  // A socket address is a credential when it carries a ticket or a token.
  // A bare host and path is not.
  /\bwss?:\/\/\S*[?&](?:ticket|token|access_token|sig|signature|key)=[^&\s]{4,}/i,
  /\bgl(?:sa|c)_[A-Za-z0-9_+/=-]{16}/,
  /\bgh[pousr]_[A-Za-z0-9]{20}/,
  /\bgithub_pat_[A-Za-z0-9_]{20}/,
  /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/,
  /\bsk-(?:(?:ant|proj|svcacct|or-v1)-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})/,
  /:\/\/[^\s/@:]{1,64}:[^\s/@]{1,128}@/,
  /eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/,
];

// Words that follow an auth scheme in ordinary failure prose. They are not a token.
const AUTH_PROSE_WORD = /^(?:authentication|authorization|authenticated|unauthorized|header|headers|rejected|failed|failure|required|missing|invalid|expired|error|denied|refused|unsupported|mechanism|scheme|challenge|negotiation|handshake|credential|credentials)$/i;

// Bearer or Basic, then a token of at least eight characters. An English word
// that only names the failure is not a token, including expired credentials
// written as one hyphenated word. A quoted token counts, and so does one that
// mixes separators.
function realAuthToken(raw) {
  const token = String(raw ?? "").replace(/[.,;:!?)]+$/, "");
  if (token.length < 8 || !/[A-Za-z0-9]/.test(token)) return false;
  const words = token.split(/[\s-]+/).filter(Boolean);
  if (words.length > 0 && words.every((word) => AUTH_PROSE_WORD.test(word))) return false;
  return true;
}

function holdsAuthScheme(text) {
  // The token stops at a quote, so a challenge such as realm="kafka" is not a token.
  // A colon stays, so a user and a password in the value still count.
  const scheme = /\b(?:bearer|basic)\s+(?:"([^"\n]*)"|'([^'\n]*)'|([A-Za-z0-9._~+/=:-]{8,}))/gi;
  for (const match of text.matchAll(scheme)) {
    if (realAuthToken(match[1] ?? match[2] ?? match[3] ?? "")) return true;
  }
  // A header, including one whose name mixes separators, then a token.
  // Ordinary failure prose has no assignment. A short word is not a token.
  const header = /\b(?:proxy-authorization|authorization|x-(?:api-key|auth-token|access-token|authorization))\s*[:=]\s*["']?(?:(?:bearer|basic|token)\s+)?["']?([A-Za-z0-9._~+/=:-]{8,})/gi;
  for (const match of text.matchAll(header)) {
    if (realAuthToken(match[1])) return true;
  }
  return false;
}

export function holdsClearCredential(text) {
  const value = String(text ?? "");
  if (!value) return false;
  if (holdsCredentialFlag(value)) return true;
  if (holdsAuthScheme(value)) return true;
  if (holdsMixedApiKey(value)) return true;
  return CLEAR_CREDENTIAL.some((pattern) => pattern.test(value));
}

const NAMED_SECRET_KEY_TAIL = new RegExp(`(?:${SECRET_WORDS}|authorization(?:[_.-]?(?:key|value))?)$`, "i");
const KEY_PREFIX_CHARS = /^[\w.-]*$/;

function matchesNamedSecretKey(label) {
  if (typeof label !== "string" || label === "") return false;
  const match = NAMED_SECRET_KEY_TAIL.exec(label);
  if (!match) return false;
  return KEY_PREFIX_CHARS.test(label.slice(0, match.index));
}

const NAMED_SECRET_KEY = { test: matchesNamedSecretKey };
// Everything redactSecrets removes, and the credentials that free text names.
export function scrubText(text) {
  const raw = String(text ?? "");
  const trimmed = raw.trim();
  if (isTruncatedSecretArray(trimmed)) return REDACTED;
  return hide(raw, true);
}

// A dash or underscore suffix is part of the marker, so canary-123 does not
// leave a trailing tail. The pattern is not global: callers that replace build
// a fresh copy, and a test must not keep lastIndex.
const CANARY = /SYNTHETIC-SECRET-MARKER-[A-Za-z0-9]+(?:[-_][A-Za-z0-9]+)*/;
const PEM_MARK = /-----BEGIN [A-Z0-9 ]{1,40}-----/;
const KEEP_IDS = new Set(["role", "id", "toolCallId", "name"]);
// A context hook that walks a cycle or a few thousand levels throws, and Pi
// then replays the original messages. Stop well under the stack limit.
export const SCRUB_DEPTH_CAP = 32;
// Credential words inside a key. CamelCase, snake_case and kebab-case are split
// into tokens first. Concatenated names (privatekey, SECRETKEY, passwordvalue,
// mysecretkey, dbpassword, clientsecret) are matched in any case. A final name,
// expiry or tokens keeps secretName, tokenExpiry, token-expiry, maxTokens and
// the key "tokens" intact.
const CREDENTIAL_TOKENS = new Set([
  "password", "passwd", "passphrase", "secret", "token", "cookie",
  "bearer", "authorization", "credential", "credentials", "apikey", "jwt",
]);
const CREDENTIAL_PAIRS = new Set([
  "apikey", "privatekey", "accesskey", "signingkey", "encryptionkey", "connectionstring",
]);
const CREDENTIAL_TRIPLES = new Set(["sasljaasconfig"]);
const SENSITIVE_KEY_TAIL = /(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|signing[_-]?key|encryption[_-]?key|connection[_-]?string|sasl[_.-]?jaas[_.-]?config|credentials?|authorization|cookie|bearer|jwt)(?:[_.-]?(?:key|value))?$/i;

function matchesSensitiveKeyPattern(text) {
  if (typeof text !== "string" || text === "") return false;
  const match = SENSITIVE_KEY_TAIL.exec(text);
  if (!match) return false;
  return KEY_PREFIX_CHARS.test(text.slice(0, match.index));
}

function replaceCanary(text) {
  return String(text).replace(new RegExp(CANARY.source, "g"), "[redacted]");
}

function keyTokens(key) {
  return String(key)
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((part) => part.toLowerCase());
}

function sensitiveKey(key) {
  const tokens = keyTokens(key);
  if (tokens.length === 0) return false;
  const last = tokens[tokens.length - 1];
  if (last === "name" || last === "expiry" || last === "tokens") return false;
  if (matchesSensitiveKeyPattern(key)) return true;
  if (tokens.some((token) => CREDENTIAL_TOKENS.has(token) || matchesSensitiveKeyPattern(token))) return true;
  for (let i = 0; i < tokens.length - 1; i += 1) {
    if (CREDENTIAL_PAIRS.has(`${tokens[i]}${tokens[i + 1]}`)) return true;
  }
  for (let i = 0; i < tokens.length - 2; i += 1) {
    if (CREDENTIAL_TRIPLES.has(`${tokens[i]}${tokens[i + 1]}${tokens[i + 2]}`)) return true;
  }
  return false;
}

function closedJsonShape(text) {
  return (text.startsWith("{") && text.endsWith("}")) || (text.startsWith("[") && text.endsWith("]"));
}

// A serialized tool-argument string, including one cut off before the closing
// bracket. A broker log or a Helm template does not start this way.
function serializedArgumentFragment(text) {
  return /^\{\s*["']/.test(text) || /^\[\s*[[{"']/.test(text);
}

// A truncated JSON fragment that already names a credential. Matches the
// sensitive suffix and walks backward over arbitrary-length prefix characters
// so >= 65-char prefixes are caught without a backtracking leading quantifier.
const JSON_CREDENTIAL_KEY_TAIL = /(?:password|passwd|passphrase|secret|token|api[_-]?key|apikey|private[_-]?key|access[_-]?key|signing[_-]?key|encryption[_-]?key|connection[_-]?string|sasl[_.-]?jaas[_.-]?config|credentials?|authorization|cookie|bearer|jwt)(?:[_.-]?(?:key|value))?["']?\s*:/gi;

function hasJsonCredentialKey(text) {
  for (const match of text.matchAll(JSON_CREDENTIAL_KEY_TAIL)) {
    let at = match.index - 1;
    while (at >= 0 && /[\w.-]/.test(text[at])) at -= 1;
    if (at >= 0 && (text[at] === '"' || text[at] === "'")) at -= 1;
    while (at >= 0 && /\s/.test(text[at])) at -= 1;
    if (at < 0 || text[at] === "{" || text[at] === "," || text[at] === "[") return true;
  }
  return false;
}

const MAX_INSPECT_STRING = 4096;
const MAX_INSPECT_TOKENS = 256;

function isSensitivePairLabel(label) {
  return typeof label === "string" && label !== "" && (NAMED_SECRET_KEY.test(label) || sensitiveKey(label));
}

function isPairLabelKey(key) {
  const lower = String(key).toLowerCase();
  return lower === "name" || lower === "key";
}

function isPairValueKey(key) {
  return String(key).toLowerCase() === "value";
}

function objectHoldsSensitiveName(obj) {
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return false;
  for (const [key, item] of Object.entries(obj)) {
    if (isPairLabelKey(key) && isSensitivePairLabel(item)) return true;
  }
  return false;
}

// A JSON array starts with '[' followed by whitespace and either '{', '[', a
// quote, or a valid JSON primitive (null/true/false/number) followed by a
// comma, ']', or end-of-input. A bracketed timestamp or log tag such as
// "[2026-12-01 10:00:00] INFO ..." or "[0] INFO ..." is not a JSON array.
const JSON_ARRAY_PREFIX = /^\[\s*(?:[{["']|(?:null|true|false|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)\s*(?:,|\]|$))/;

// Return the index right after a leading closed bracket prefix (such as
// "[2026-12-01 10:00:00] " or "[INFO] ") when followed by whitespace and text,
// or -1 when the text does not begin with a closed bracket log prefix.
function closedBracketPrefixEnd(text) {
  if (!text.startsWith("[")) return -1;
  let depth = 0;
  let inQuote = "";
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (inQuote) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === inQuote) inQuote = "";
      continue;
    }
    if (ch === '"' || ch === "'") inQuote = ch;
    else if (ch === "[") depth += 1;
    else if (ch === "]") {
      depth -= 1;
      if (depth === 0) {
        if (i < text.length - 1 && /^\s+\S/.test(text.slice(i + 1))) return i + 1;
        return -1;
      }
    }
  }
  return -1;
}

const EMBEDDED_JSON_BEFORE = /^[\s=:,(;|]$/;

function findBalancedClose(text, start, openCh, closeCh) {
  let depth = 0;
  let inQuote = "";
  for (let i = start; i < text.length; i += 1) {
    const ch = text[i];
    if (inQuote) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === inQuote) inQuote = "";
      continue;
    }
    if (ch === '"') inQuote = ch;
    else if (ch === openCh) depth += 1;
    else if (ch === closeCh) {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function findQuotedStringClose(text, start) {
  for (let i = start + 1; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === "\\") {
      i += 1;
      continue;
    }
    if (ch === '"') return i;
  }
  return -1;
}

// Multi-segment scanner for embedded JSON objects, arrays, and quoted
// JSON-encoded strings (single, double, triple, or deeper) inside log lines or
// prose. Scans past closed log tags ([2026-12-01 10:00:00], [0], [INFO]),
// recognizes assignment and punctuation prefixes (=, :, (, ,, ;, |), and
// handles encoded objects identically to encoded arrays. Shared symmetrically
// by scrubStringValue and hasUnredactedString.
function scanEmbeddedJson(text) {
  const segments = [];
  const stepBudget = Math.max(text.length * 4, 65_536);
  let steps = 0;
  let unclosedFailed = false;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch !== "{" && ch !== "[" && ch !== '"') continue;
    if (i > 0 && !EMBEDDED_JSON_BEFORE.test(text[i - 1])) continue;

    if (ch === "{") {
      const end = findBalancedClose(text, i, "{", "}");
      steps += (end >= 0 ? end - i : text.length - i) + 1;
      if (end >= 0) {
        const raw = text.slice(i, end + 1);
        try {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            segments.push({ start: i, end: end + 1, kind: "complete", parsed, raw });
            i = end;
            continue;
          }
        } catch {
          if (incompleteSecretJson(raw, 0)) {
            segments.push({ start: i, end: end + 1, kind: "withhold", raw });
            i = end;
            continue;
          }
        }
        if (steps > stepBudget) return [{ start: 0, end: text.length, kind: "withhold", raw: text }];
        continue;
      }
      if (!unclosedFailed) {
        const raw = text.slice(i);
        if (incompleteSecretJson(raw, 0)) {
          segments.push({ start: i, end: text.length, kind: "withhold", raw });
          break;
        }
        unclosedFailed = true;
      }
      continue;
    }

    if (ch === "[") {
      const end = findBalancedClose(text, i, "[", "]");
      steps += (end >= 0 ? end - i : text.length - i) + 1;
      if (end >= 0) {
        const raw = text.slice(i, end + 1);
        try {
          const parsed = JSON.parse(raw);
          if (Array.isArray(parsed)) {
            segments.push({ start: i, end: end + 1, kind: "complete", parsed, raw });
            i = end;
            continue;
          }
        } catch {
          if (JSON_ARRAY_PREFIX.test(raw) && incompleteSecretJson(raw, 0)) {
            segments.push({ start: i, end: end + 1, kind: "withhold", raw });
            i = end;
            continue;
          }
        }
        // Skip past closed non-JSON bracket tags (timestamps, [Broker id=1], [INFO]) and keep scanning.
        i = end;
        if (steps > stepBudget) return [{ start: 0, end: text.length, kind: "withhold", raw: text }];
        continue;
      }
      const raw = text.slice(i);
      if (JSON_ARRAY_PREFIX.test(raw) && incompleteSecretJson(raw, 0)) {
        segments.push({ start: i, end: text.length, kind: "withhold", raw });
        break;
      }
      continue;
    }

    // ch === '"' — single-, double-, or triple-encoded JSON object/array string literal (complete or truncated).
    const end = findQuotedStringClose(text, i);
    steps += (end >= 0 ? end - i : text.length - i) + 1;
    if (end >= 0) {
      const raw = text.slice(i, end + 1);
      try {
        const inner = JSON.parse(raw);
        if (typeof inner === "string") {
          const innerTrim = inner.trim();
          if (innerTrim.startsWith("{") || innerTrim.startsWith("[") || innerTrim.startsWith('"')) {
            segments.push({ start: i, end: end + 1, kind: "encoded-string", inner, raw });
          }
        }
      } catch {
        if (incompleteSecretJson(raw, 0)) {
          segments.push({ start: i, end: end + 1, kind: "withhold", raw });
        }
      }
      i = end;
      if (steps > stepBudget) return [{ start: 0, end: text.length, kind: "withhold", raw: text }];
      continue;
    }
    const raw = text.slice(i);
    const decoded = decodeTruncatedJsonString(raw);
    if (decoded !== null) {
      const dTrim = decoded.trim();
      if ((dTrim.startsWith("{") || dTrim.startsWith("[") || dTrim.startsWith('"')) && incompleteSecretJson(raw, 0)) {
        segments.push({ start: i, end: text.length, kind: "withhold", raw });
        break;
      }
    }
  }
  return segments;
}

// Quoted object keys in a fragment that did not parse. The first array element
// may be null, a number, or anything else; the key is what decides. String
// values inside the fragment are also inspected for nested JSON carrying secrets,
// and any exhausted inspection budget fails closed.
function inspectQuotedKeys(text, depth = 0) {
  let any = false;
  let tokens = 0;
  let lastKey = "";
  let hasSensitiveLabel = false;
  let hasValueKey = false;
  for (let i = 0; i < text.length; i += 1) {
    const quote = text[i];
    if (quote !== '"' && quote !== "'") continue;
    tokens += 1;
    if (tokens > MAX_INSPECT_TOKENS) return { any: true, sensitive: true };
    let j = i + 1;
    let decoded = "";
    let closed = false;
    let overBudget = false;
    while (j < text.length) {
      const ch = text[j];
      if (ch === "\\") {
        if (j + 1 >= text.length) {
          j += 1;
          break;
        }
        const next = text[j + 1];
        if (next === "u") {
          const hex = text.slice(j + 2, j + 6);
          if (/^[0-9a-fA-F]{4}$/.test(hex)) {
            if (decoded.length < MAX_INSPECT_STRING) decoded += String.fromCharCode(Number.parseInt(hex, 16));
            else overBudget = true;
            j += 6;
            continue;
          }
          overBudget = true;
        }
        if (decoded.length < MAX_INSPECT_STRING) {
          if (next === '"' || next === "'" || next === "\\" || next === "/") decoded += next;
          else if (next === "b") decoded += "\b";
          else if (next === "f") decoded += "\f";
          else if (next === "n") decoded += "\n";
          else if (next === "r") decoded += "\r";
          else if (next === "t") decoded += "\t";
          else decoded += next;
        } else {
          overBudget = true;
        }
        j += 2;
        continue;
      }
      if (ch === quote) {
        closed = true;
        j += 1;
        break;
      }
      if (decoded.length < MAX_INSPECT_STRING) decoded += ch;
      else overBudget = true;
      j += 1;
    }
    if (closed) {
      let k = j;
      while (k < text.length && (text[k] === " " || text[k] === "\t" || text[k] === "\n" || text[k] === "\r")) k += 1;
      if (text[k] === ":") {
        any = true;
        if (overBudget || decoded.length > 200 || sensitiveKey(decoded)) return { any: true, sensitive: true };
        if (isPairValueKey(decoded)) {
          hasValueKey = true;
          if (hasSensitiveLabel) return { any: true, sensitive: true };
        }
        lastKey = decoded;
        i = j - 1;
        continue;
      }
    }
    if (isPairLabelKey(lastKey) && (overBudget || isSensitivePairLabel(decoded))) {
      hasSensitiveLabel = true;
      if (hasValueKey) return { any: true, sensitive: true };
    }
    lastKey = "";
    const inner = decoded.trim();
    const looksNestedJson = inner.startsWith("{") || inner.startsWith("[") || inner.startsWith('"');
    if (overBudget && (any || looksNestedJson)) return { any: true, sensitive: true };
    if (looksNestedJson) {
      if (depth + 1 >= 4) return { any: true, sensitive: true };
      if (incompleteSecretJson(inner, depth + 1)) return { any: true, sensitive: true };
    }
    i = Math.max(j - 1, i);
  }
  return { any, sensitive: false };
}

function incompleteSecretJson(text, depth = 0) {
  if (depth >= 4) return true;
  const trimmed = text.trim();
  if (trimmed.startsWith('"')) {
    let decoded = null;
    if (trimmed.endsWith('"') && trimmed.length >= 2) {
      try {
        const parsed = JSON.parse(trimmed);
        if (typeof parsed === "string") decoded = parsed;
      } catch {
        // Fall through to truncated JSON string decoding.
      }
    }
    if (decoded === null) decoded = decodeTruncatedJsonString(trimmed);
    if (decoded === null || decoded === trimmed) return false;
    return incompleteSecretJson(decoded, depth + 1);
  }
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return false;
  if (trimmed.startsWith("[") && (!JSON_ARRAY_PREFIX.test(trimmed) || closedBracketPrefixEnd(trimmed) > 0)) {
    return false;
  }
  const keys = inspectQuotedKeys(trimmed, depth);
  if (keys.sensitive || hasJsonCredentialKey(trimmed)) return true;
  return keys.any && secretText(trimmed);
}

function isTruncatedSecretArray(trimmed, depth = 0) {
  if (depth >= 4) return true;
  if (trimmed.startsWith("[") && closedBracketPrefixEnd(trimmed) > 0) return false;
  if (!JSON_ARRAY_PREFIX.test(trimmed) && !trimmed.startsWith('"[') && !trimmed.startsWith('"\\"[')) return false;
  if (closedJsonShape(trimmed)) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object") return false;
    } catch {
      // Malformed or truncated array; inspect below.
    }
  } else if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
    try {
      const parsed = JSON.parse(trimmed);
      if (typeof parsed === "string") return isTruncatedSecretArray(parsed.trim(), depth + 1);
    } catch {
      // Truncated outer JSON string; inspect below.
    }
  } else if (trimmed.startsWith('"')) {
    const decoded = decodeTruncatedJsonString(trimmed);
    if (decoded === null || !isTruncatedSecretArray(decoded.trim(), depth + 1)) return false;
    return true;
  }
  return incompleteSecretJson(trimmed, depth);
}

// Decode a truncated JSON-encoded string (starts with '"', inner quotes escaped)
// so double-JSON-stringified truncated arrays and objects can be inspected.
function decodeTruncatedJsonString(text) {
  if (!text.startsWith('"')) return null;
  let out = "";
  for (let i = 1; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === '"') {
      const prefix = out.trimStart();
      if (prefix.startsWith("{") || prefix.startsWith("[") || prefix.startsWith('"')) return out;
      return null;
    }
    if (ch !== "\\") {
      out += ch;
      continue;
    }
    if (i + 1 >= text.length) break;
    const next = text[i + 1];
    if (next === '"' || next === "\\" || next === "/") {
      out += next;
      i += 1;
    } else if (next === "b") {
      out += "\b";
      i += 1;
    } else if (next === "f") {
      out += "\f";
      i += 1;
    } else if (next === "n") {
      out += "\n";
      i += 1;
    } else if (next === "r") {
      out += "\r";
      i += 1;
    } else if (next === "t") {
      out += "\t";
      i += 1;
    } else if (next === "u") {
      const hex = text.slice(i + 2, i + 6);
      if (/^[0-9a-fA-F]{4}$/.test(hex)) {
        out += String.fromCharCode(Number.parseInt(hex, 16));
        i += 5;
      } else {
        break;
      }
    } else {
      return null;
    }
  }
  return out;
}

function isWithheldJsonFragment(text) {
  let current = text;
  for (let layer = 0; layer < 4; layer += 1) {
    const trimmed = current.trim();
    if (serializedArgumentFragment(trimmed) || incompleteSecretJson(trimmed)) return true;
    if (!trimmed.startsWith('"')) return false;
    let decoded = null;
    if (trimmed.endsWith('"') && trimmed.length >= 2) {
      try {
        const parsed = JSON.parse(trimmed);
        if (typeof parsed === "string") decoded = parsed;
      } catch {
        // Fall through to truncated JSON string decoding.
      }
    }
    if (decoded === null) decoded = decodeTruncatedJsonString(trimmed);
    if (decoded === null || decoded === current) return false;
    current = decoded;
  }
  const rest = current.trim();
  return rest.startsWith("{") || rest.startsWith("[") || rest.startsWith('"');
}

function precededBySensitiveAssignment(text, start) {
  if (start <= 0) return false;
  let i = start - 1;
  while (i >= 0 && /\s/.test(text[i])) i -= 1;
  if (i < 0 || (text[i] !== ":" && text[i] !== "=")) return false;
  i -= 1;
  while (i >= 0 && /\s/.test(text[i])) i -= 1;
  if (i >= 0 && (text[i] === '"' || text[i] === "'")) i -= 1;
  const end = i + 1;
  while (i >= 0 && /[\w.-]/.test(text[i])) i -= 1;
  const keyStart = i + 1;
  if (keyStart >= end) return false;
  if (i >= 0 && !/[\s,(;|"']/.test(text[i])) return false;
  return sensitiveKey(text.slice(keyStart, end));
}

function buildEmbeddedSkeleton(text, segments) {
  let tag = "KSREJSONSEG";
  while (text.includes(tag)) tag += "X";
  const parts = [];
  let cursor = 0;
  for (let m = 0; m < segments.length; m += 1) {
    const seg = segments[m];
    if (seg.start > cursor) parts.push(text.slice(cursor, seg.start));
    parts.push(`${tag}${m}Z`);
    cursor = seg.end;
  }
  if (cursor < text.length) parts.push(text.slice(cursor));
  return { skeleton: parts.join(""), tag };
}

function scrubStringValue(text, depth) {
  const trimmed = text.trim();
  const closed = closedJsonShape(trimmed);
  if (closed && depth < 8) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object") {
        const serial = JSON.stringify(walk(parsed, depth + 1, false));
        JSON.parse(serial);
        if (secretSerial(serial)) return "[redacted]";
        return serial;
      }
    } catch {
      // A bracketed broker log is not JSON. Decide from the text below.
    }
  }
  if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2 && depth < 8) {
    try {
      const parsed = JSON.parse(trimmed);
      if (typeof parsed === "string") {
        const innerTrimmed = parsed.trim();
        if (innerTrimmed.startsWith("{") || innerTrimmed.startsWith("[") || innerTrimmed.startsWith('"')) {
          const inner = scrubStringValue(parsed, depth + 1);
          if (inner === "[redacted]") return "[redacted]";
          const serial = JSON.stringify(inner);
          if (secretSerial(serial)) return "[redacted]";
          return serial;
        }
      }
    } catch {
      // Fall through to truncated JSON string inspection below.
    }
  }
  // Malformed top-level argument JSON and fragments that name a credential stay
  // withheld, including double/triple-JSON-stringified truncated arrays and
  // objects. Ordinary text that only begins and ends with a bracket is scrubbed
  // as prose, not replaced wholesale.
  if (isWithheldJsonFragment(trimmed)) return "[redacted]";
  // Scan multi-segment log lines and prose for embedded JSON objects, arrays,
  // and encoded JSON strings while preserving whole-text credential matching
  // across segment boundaries (such as password="[...]", password="{...}",
  // and --password {...}).
  if (depth < 8) {
    const segments = scanEmbeddedJson(text);
    if (segments.length > 0) {
      const { skeleton, tag } = buildEmbeddedSkeleton(text, segments);
      const out = replaceCanary(hide(skeleton, true));
      const restorePattern = new RegExp(`${tag}(\\d+)Z`, "g");
      return out.replace(restorePattern, (match, indexStr) => {
        const m = Number(indexStr);
        if (!Number.isInteger(m) || m < 0 || m >= segments.length) return match;
        const seg = segments[m];
        if (seg.kind === "withhold" || precededBySensitiveAssignment(text, seg.start)) {
          return "[redacted]";
        }
        if (seg.kind === "complete") {
          const scrubbed = walk(seg.parsed, depth + 1, false);
          const serial = JSON.stringify(scrubbed);
          JSON.parse(serial);
          if (secretSerial(serial)) return "[redacted]";
          if (serial === JSON.stringify(seg.parsed)) return seg.raw;
          return serial;
        }
        if (seg.kind === "encoded-string") {
          const scrubbedInner = scrubStringValue(seg.inner, depth + 1);
          if (scrubbedInner === "[redacted]") return "[redacted]";
          const serial = JSON.stringify(scrubbedInner);
          if (secretSerial(serial)) return "[redacted]";
          if (scrubbedInner === seg.inner) return seg.raw;
          return serial;
        }
        return seg.raw;
      });
    }
  }
  return replaceCanary(scrubText(text));
}

const MAX_WALK_NODES = 10_000;

function setOwnProperty(target, key, value) {
  if (key === "__proto__") {
    Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
  } else {
    target[key] = value;
  }
}

function walk(rootValue, initialDepth, keepIds) {
  const startDepth = Number.isFinite(initialDepth) && initialDepth > 0 ? Math.floor(initialDepth) : 0;
  if (typeof rootValue === "string") return scrubStringValue(rootValue, startDepth);
  if (!rootValue || typeof rootValue !== "object") return rootValue;
  if (startDepth > SCRUB_DEPTH_CAP) return "[redacted]";

  const active = new WeakSet();
  let visited = 0;

  function enter(value, depth) {
    if (typeof value === "string") return { done: true, value: scrubStringValue(value, depth) };
    if (!value || typeof value !== "object") return { done: true, value };
    if (depth > SCRUB_DEPTH_CAP || active.has(value) || visited >= MAX_WALK_NODES) {
      return { done: true, value: "[redacted]" };
    }
    visited += 1;
    active.add(value);
    if (Array.isArray(value)) {
      return {
        done: false,
        frame: { kind: "array", source: value, out: new Array(value.length), index: 0, depth, pendingKey: 0 },
      };
    }
    return {
      done: false,
      frame: {
        kind: "object",
        source: value,
        entries: Object.entries(value),
        sensitiveValue: objectHoldsSensitiveName(value),
        out: {},
        index: 0,
        depth,
        pendingKey: "",
      },
    };
  }

  const first = enter(rootValue, startDepth);
  if (first.done) return first.value;
  const stack = [first.frame];
  let result;

  while (stack.length > 0) {
    const frame = stack[stack.length - 1];
    if (frame.kind === "array") {
      if (frame.index >= frame.source.length) {
        active.delete(frame.source);
        stack.pop();
        result = frame.out;
        if (stack.length > 0) {
          const parent = stack[stack.length - 1];
          if (parent.kind === "array") parent.out[parent.pendingKey] = result;
          else setOwnProperty(parent.out, parent.pendingKey, result);
        }
        continue;
      }
      const idx = frame.index;
      frame.index += 1;
      const step = enter(frame.source[idx], frame.depth + 1);
      if (step.done) {
        frame.out[idx] = step.value;
      } else {
        frame.pendingKey = idx;
        stack.push(step.frame);
      }
    } else {
      if (frame.index >= frame.entries.length) {
        active.delete(frame.source);
        stack.pop();
        result = frame.out;
        if (stack.length > 0) {
          const parent = stack[stack.length - 1];
          if (parent.kind === "array") parent.out[parent.pendingKey] = result;
          else setOwnProperty(parent.out, parent.pendingKey, result);
        }
        continue;
      }
      const [key, item] = frame.entries[frame.index];
      frame.index += 1;
      const nextKey = replaceCanary(scrubText(key));
      if (sensitiveKey(key) || (frame.sensitiveValue && isPairValueKey(key))) {
        setOwnProperty(frame.out, nextKey, "[redacted]");
        continue;
      }
      if (keepIds && KEEP_IDS.has(key) && (typeof item === "string" || typeof item === "number") && !secretText(item)) {
        setOwnProperty(frame.out, nextKey, item);
        continue;
      }
      const step = enter(item, frame.depth + 1);
      if (step.done) {
        setOwnProperty(frame.out, nextKey, step.value);
      } else {
        frame.pendingKey = nextKey;
        stack.push(step.frame);
      }
    }
  }
  return result;
}

// Walk objects, arrays, strings, and JSON strings. Numbers and booleans stay.
// A sensitive key's value is the quoted string "[redacted]", never a bare token.
export function scrubStructured(value, depth = 0) {
  return walk(value, depth, false);
}

// A projection for model history. Tool ids and roles stay. A name that itself
// holds a secret is still scrubbed. Cycles and deep trees cannot throw.
export function scrubProjection(value, depth = 0) {
  return walk(value, depth, true);
}

function secretText(value) {
  if (typeof value !== "string" && typeof value !== "number") return false;
  const text = String(value);
  return CANARY.test(text) || PEM_MARK.test(text) || hide(text, true) !== text;
}

function secretSerial(serial) {
  return CANARY.test(serial) || PEM_MARK.test(serial);
}

function hasUnredactedString(text, depth) {
  if (secretSerial(text)) return true;
  const trimmed = text.trim();
  if (depth < 8) {
    if (closedJsonShape(trimmed)) {
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed && typeof parsed === "object") return hasUnredactedValue(parsed, depth + 1);
      } catch {
        // Not valid JSON; check fragment and text rules below.
      }
    } else if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
      try {
        const parsed = JSON.parse(trimmed);
        if (typeof parsed === "string") {
          const inner = parsed.trim();
          if (inner.startsWith("{") || inner.startsWith("[") || inner.startsWith('"')) {
            return hasUnredactedString(parsed, depth + 1);
          }
        }
      } catch {
        // Fall through to fragment inspection below.
      }
    }
  }
  if (isWithheldJsonFragment(trimmed)) return true;
  if (depth < 8) {
    const segments = scanEmbeddedJson(text);
    if (segments.length > 0) {
      const { skeleton } = buildEmbeddedSkeleton(text, segments);
      if (secretText(skeleton)) return true;
      for (const seg of segments) {
        if (seg.kind === "withhold" || precededBySensitiveAssignment(text, seg.start)) return true;
        if (seg.kind === "complete") {
          if (hasUnredactedValue(seg.parsed, depth + 1)) return true;
        } else if (seg.kind === "encoded-string") {
          if (hasUnredactedString(seg.inner, depth + 1)) return true;
        }
      }
      return false;
    }
  }
  return secretText(text);
}

function hasUnredactedValue(root, jsonDepth = 0) {
  if (typeof root === "string") return hasUnredactedString(root, jsonDepth);
  if (!root || typeof root !== "object") return false;
  const active = new WeakSet();
  let visited = 0;

  function enter(value, depth) {
    if (typeof value === "string") return { done: true, secret: hasUnredactedString(value, jsonDepth) };
    if (!value || typeof value !== "object") return { done: true, secret: false };
    if (depth > SCRUB_DEPTH_CAP || active.has(value) || visited >= MAX_WALK_NODES) {
      return { done: true, secret: true };
    }
    visited += 1;
    active.add(value);
    if (Array.isArray(value)) {
      return { done: false, frame: { kind: "array", source: value, index: 0, depth } };
    }
    return {
      done: false,
      frame: {
        kind: "object",
        source: value,
        entries: Object.entries(value),
        sensitiveVal: objectHoldsSensitiveName(value),
        index: 0,
        depth,
      },
    };
  }

  const first = enter(root, 0);
  if (first.done) return first.secret;
  const stack = [first.frame];

  while (stack.length > 0) {
    const frame = stack[stack.length - 1];
    if (frame.kind === "array") {
      if (frame.index >= frame.source.length) {
        active.delete(frame.source);
        stack.pop();
        continue;
      }
      const item = frame.source[frame.index];
      frame.index += 1;
      const step = enter(item, frame.depth + 1);
      if (step.done) {
        if (step.secret) return true;
      } else {
        stack.push(step.frame);
      }
    } else {
      if (frame.index >= frame.entries.length) {
        active.delete(frame.source);
        stack.pop();
        continue;
      }
      const [key, item] = frame.entries[frame.index];
      frame.index += 1;
      if (secretText(key)) return true;
      if (sensitiveKey(key) || (frame.sensitiveVal && isPairValueKey(key))) {
        if (item !== "[redacted]") return true;
        continue;
      }
      const step = enter(item, frame.depth + 1);
      if (step.done) {
        if (step.secret) return true;
      } else {
        stack.push(step.frame);
      }
    }
  }
  return false;
}

// Fast iterative pre-check before JSON.stringify so raw deep/cyclic graphs or
// exponential diamond DAGs fail closed without blowing V8's stack or hanging,
// while leaving objects with toJSON or accessor getters untouched so
// JSON.stringify invokes them at most once.
function hasOwnOrProtoToJson(node) {
  let proto = node;
  for (let hops = 0; proto && hops < 16; hops += 1) {
    const desc = Object.getOwnPropertyDescriptor(proto, "toJSON");
    if (desc) return typeof desc.value === "function" || typeof desc.get === "function";
    proto = Object.getPrototypeOf(proto);
  }
  return false;
}

function exceedsSnapshotBounds(root) {
  if (!root || typeof root !== "object") return false;
  try {
    const active = new WeakSet();
    let visited = 0;

    function enter(value, depth) {
      if (!value || typeof value !== "object") return { done: true, bad: false };
      if (depth > SCRUB_DEPTH_CAP || active.has(value) || visited >= MAX_WALK_NODES) {
        return { done: true, bad: true };
      }
      if (hasOwnOrProtoToJson(value)) return { done: true, bad: false };
      visited += 1;
      active.add(value);
      if (Array.isArray(value)) {
        return { done: false, frame: { kind: "array", source: value, index: 0, depth } };
      }
      return { done: false, frame: { kind: "object", source: value, keys: Object.keys(value), index: 0, depth } };
    }

    const first = enter(root, 0);
    if (first.done) return first.bad;
    const stack = [first.frame];

    while (stack.length > 0) {
      const frame = stack[stack.length - 1];
      if (frame.kind === "array") {
        if (frame.index >= frame.source.length) {
          active.delete(frame.source);
          stack.pop();
          continue;
        }
        const idx = frame.index;
        frame.index += 1;
        const desc = Object.getOwnPropertyDescriptor(frame.source, idx);
        if (!desc || desc.get) continue;
        const step = enter(desc.value, frame.depth + 1);
        if (step.done) {
          if (step.bad) return true;
        } else {
          stack.push(step.frame);
        }
      } else {
        if (frame.index >= frame.keys.length) {
          active.delete(frame.source);
          stack.pop();
          continue;
        }
        const key = frame.keys[frame.index];
        frame.index += 1;
        const desc = Object.getOwnPropertyDescriptor(frame.source, key);
        if (!desc || !desc.enumerable || desc.get) continue;
        const step = enter(desc.value, frame.depth + 1);
        if (step.done) {
          if (step.bad) return true;
        } else {
          stack.push(step.frame);
        }
      }
    }
    return false;
  } catch {
    return true;
  }
}

// Serialize once, verify the serialized plain-data representation holds no
// canary, PEM header, or unredacted sensitive field, and return that checked
// plain-data snapshot (with no live toJSON methods or getters).
export function checkedSnapshot(value) {
  if (exceedsSnapshotBounds(value)) return { ok: false, value: null };
  let serial;
  try {
    serial = JSON.stringify(value);
  } catch {
    return { ok: false, value: null };
  }
  if (serial === undefined) return { ok: true, value: undefined };
  if (secretSerial(serial)) return { ok: false, value: null };
  let parsed;
  try {
    parsed = JSON.parse(serial);
  } catch {
    return { ok: false, value: null };
  }
  if (hasUnredactedValue(parsed, 0)) return { ok: false, value: null };
  return { ok: true, value: parsed };
}

// True when a serialized payload would still send a canary, a PEM header, or an
// unredacted sensitive field (for example via a custom toJSON() method).
export function payloadStillSecret(value) {
  if (typeof value === "string") {
    return secretSerial(value) || hasUnredactedString(value, 0);
  }
  return !checkedSnapshot(value).ok;
}
