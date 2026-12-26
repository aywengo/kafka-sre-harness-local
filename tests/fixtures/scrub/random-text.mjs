// Random texts for the scrubber, the same ones for the same seed. Each value that
// stands for a secret holds a marker of its own, so a test can say which one stayed.
// With fields, diagnostic fields follow the values, and each one and each harmless
// word is a marker too, so a test can say which one was lost.

export function randomTexts(seed, { fields = false } = {}) {
  let state = seed >>> 0;
  const random = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let x = Math.imul(state ^ (state >>> 15), 1 | state);
    x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
    return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
  };
  const pick = (list) => list[Math.floor(random() * list.length)];
  let serial = 0;
  const marker = () => `MARK${serial += 1}END`;
  const word = (plain) => (fields ? `DIAG${serial += 1}END` : plain);

  const FLAGS = ["--token", "--password", "--client-key", "--kubeconfig", "-token", "--sasl-password", "--data", "--set", "-H", "--max-tokens"];
  const NAMES = ["password", "client_secret", "secretKey", "token", "api_key", "ssl.truststore.password", "spring.kafka.properties.ssl.truststore.password", "url", "name", "authorization", "Authorization", "jdbc:demo;password"];
  const LINKS = ["https://h/x", "https://h/x?token=", "https://hooks.slack.com/x", "https://hooks.slack.com/x?a=1&token=", "wss://h/x", "wss://h/x?my_token=", "https://user:pw@h/x"];
  const TAILS = ["", "", "", "password=", ";password=", "secret=", "token: ", "--token", "--password ", " Bearer ", "\\", "[redacted]"];
  const QUOTES = ["", "", "\"", "\"", "\"", "'", "'", "\\\"", "\\'", "\\\\\\\""];
  const GAPS = ["", "", " ", " ", " ", ",", ",", ", ", ";", "; ", "\n", ")", "}", "&", "\\n", ":", ": ", ".", ". ", "|", "<", ">", "/>", "]"];

  function inner() {
    const parts = [];
    const count = 1 + Math.floor(random() * 3);
    for (let i = 0; i < count; i += 1) parts.push(pick([marker, marker, () => word("foo"), () => pick(LINKS), () => `${pick(NAMES)}=${marker()}`, () => `${pick(FLAGS)} ${marker()}`])());
    return `${parts.join(pick([" ", " ", ",", ""]))}${pick(TAILS)}`;
  }
  function quoted() {
    const open = pick(QUOTES);
    return `${open}${inner()}${random() < 0.9 ? open : pick(QUOTES)}`;
  }
  const key = () => {
    const quote = pick(QUOTES);
    return `${quote}${pick(NAMES)}${quote}`;
  };
  const PIECES = [
    () => `${pick(FLAGS)}${pick([" ", " ", "=", "  "])}${quoted()}`,
    () => `${key()}${pick(["=", ":", ": ", " = "])}${quoted()}`,
    () => `${key()}${pick(["=", ": "])}${quoted()}`,
    () => quoted(),
    () => pick(LINKS),
    () => pick([word("orders"), "Bearer", "[redacted]", "\"", "'", "\"password=\"", "\"secret=\"", "{", "UnderReplicatedPartitions", "eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl"]),
  ];
  // One value in a string of a JSON line, and fields after it.
  function record() {
    const said = `tool ${pick([PIECES[0], PIECES[1], PIECES[2]])()}`;
    return `{"cmd":"${said}${pick(["", "", " "])}"${pick([",", ", "])}"pod":"${word("")}","status":"${word("")} ${word("")}"}`;
  }
  return () => {
    serial = 0;
    if (fields && random() < 0.5) return `${random() < 0.2 ? `${PIECES[1]()} ` : ""}${record()}`;
    let text = "";
    const count = 1 + Math.floor(random() * 5);
    for (let i = 0; i < count; i += 1) text += `${i > 0 ? pick(GAPS) : ""}${pick(PIECES)()}${fields && random() < 0.5 ? ` pod=${word("")}` : ""}`;
    return text;
  };
}

export const markersIn = (text) => new Set(text.match(/(?:MARK|DIAG)\d+END/g) ?? []);

// What reviewers of pull request 115 found. No BOUNDARY may stay in any of them.
export const REVIEW_EXAMPLES = [
  'url="jdbc:demo;password=" --token "BOUNDARY"',
  '--token "secret=" --password "BOUNDARY"',
  "--client-key \"foo BOUNDARY password='x\" y'",
  "--token A--password='b BOUNDARY'--client-key \"d BOUNDARY\"",
  "--client-key BOUNDARY,client_secret: BOUNDARY",
  "--password=BOUNDARY,ssl.truststore.password='BOUNDARY https://hooks.slack.com/x',--token BOUNDARY",
  '--client-key "foo BOUNDARY https://h/x"',
  'password="foo BOUNDARY https://h/x"',
  'password="foo BOUNDARY wss://h/x"',
  'password="foo BOUNDARY https://hooks.slack.com/services/x"',
  'password="foo BOUNDARY --token x"',
  'password="foo BOUNDARY',
  'password="foo\\"BOUNDARY" on orders',
  '--password="foo",--token BOUNDARY',
  "--password='foo','token': BOUNDARY",
  'url="wss://h/x?my_token=" password="foo BOUNDARY"',
  'url="wss://h/x?token=" password="foo BOUNDARY"',
];

const SECRET = "(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?)";
const FLAG = new RegExp(`(?<![\\w-])--?[\\w.-]*(?:${SECRET}|bearer|authorization|kubeconfig|client-key|client-certificate)[\\w.-]*(?:\\s*=\\s*|\\s+)`, "gi");
const PAIR = new RegExp(`${SECRET}(?:[_.-]?(?:key|value))?(?:=\\\\*["']\\s*:\\s*(?=\\\\*["'])|(?:\\\\*["'])?\\s*[:=]\\s*)`, "gi");
// --max-tokens and --tokens name no secret, and --access-key is not a flag that is looked for.
const NAMES_SECRET = /passw(?:or)?d|passphrase|credential|(?:api|private)[_-]?key|bearer|authorization|kubeconfig|client-(?:key|certificate)|(?:[tT][oO][kK][eE][nN]|[sS][eE][cC][rR][eE][tT])(?![a-z])/;
const HEADER = /\bauthorization(?:\\*["'])?\s*[:=]\s*(?:(?:bearer|basic)\s+)?/gi;

// Why a text may hide a marker, read from the text alone and not in the way the
// scrubber reads it: each value of each secret name is taken by itself, up to the
// quote that closes it. The answer is a list of places, each with its reason.
export function reasonsToHide(text, { free = true } = {}) {
  const places = [];
  const lineEnd = (at) => (text.indexOf("\n", at) < 0 ? text.length : text.indexOf("\n", at));
  const values = [];
  for (const [names, stop] of free ? [[FLAG, /["'\s]/], [PAIR, /["'\s,;)}\]]/], [HEADER, /["'\s,;]/]] : [[FLAG, /["'\s]/]]) {
    for (const name of text.matchAll(names)) {
      if (names === FLAG && !NAMES_SECRET.test(name[0])) continue;
      const start = name.index + name[0].length;
      const open = /^(\\{0,8})(["'])/.exec(text.slice(start, start + 9));
      if (!open) {
        let end = start;
        while (end < text.length && !stop.test(text[end])) end += 1;
        values.push([start, end, "value of a secret name"]);
        continue;
      }
      const inner = start + open[0].length;
      let end = -1;
      let last = -1;
      for (let at = inner; at < lineEnd(inner) && end < 0; at += 1) {
        if (text[at] !== open[2]) continue;
        let slashes = 0;
        while (text[at - 1 - slashes] === "\\" && at - 1 - slashes >= inner) slashes += 1;
        const own = open[1].length;
        if (slashes <= own || (slashes - own) % (2 * (own + 1)) === 0) {
          end = at + 1;
          last = at - slashes;
        }
      }
      const line = text.lastIndexOf("\n", start) + 1;
      const before = text.slice(line, inner - 1).split(open[2]).length - 1;
      // The string can also begin at the last quote before the name.
      const begins = new RegExp(`(?:^|[\\s,;:=&()[\\]{}<>])\\\\*${open[2]}[^\\s${open[2]}][^${open[2]}]*$`).test(text.slice(line, inner - 1).replace(/\\+$/, ""));
      const next = text.slice(inner, inner + 2);
      const mayClose = (before % 2 === 1 && /^(?:$|[\s,;)}\]])/.test(next)) || (begins && /^(?:$|[\s,;)}\]&|<>:.]|\/>)/.test(next));
      // Where a string is open before the name, the last quote can open the next value.
      if (end >= 0) values.push([start, end, "value of a secret name", !mayClose && { to: begins ? last : end, shared: before % 2 === 1 ? last : end }]);
      else values.push([start, lineEnd(inner), "a quote that is not closed on the line", false, mayClose && { line, quote: open[2], at: inner - 1 }]);
    }
  }
  // A name inside a closed value says nothing about what follows that value.
  values.sort((a, b) => a[0] - b[0] || Number(Boolean(b[3])) - Number(Boolean(a[3])));
  let closedTo = 0;
  let shared = 0;
  let closedEnd = 0;
  const ended = [];
  // A quote that may close a string is not closed itself when the quotes before it are
  // in pairs. A closed value and a quote with a backslash count for nothing here.
  const pairedBefore = ({ line, quote, at }) => {
    let count = 0;
    for (let i = line; i < at; i += 1) {
      if (text[i] === "\\") i += 1;
      else if (text[i] === quote && !ended.some(([from, to]) => from <= i && i < to)) count += 1;
    }
    return count % 2 === 0;
  };
  for (const [from, to, why, closed, doubt] of values) {
    if (doubt && !pairedBefore(doubt)) continue;
    const inside = from < closedTo && !(closed && from >= shared);
    places.push([from, inside ? Math.min(to, closedEnd) : to, why]);
    if (closed && !inside) {
      closedTo = closed.to;
      shared = closed.shared;
      closedEnd = to;
      ended.push([from, to]);
    }
  }
  for (const shape of [/https?:\/\/\S*hooks\.slack\.com[^\s"']*/gi, /wss?:\/\/[^\s"']+/gi, /:\/\/[^\s/@:"']+:[^\s/@"']+@/g, /bearer\s+[\w.~+/=-]{8,}/gi, /eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,}/g]) {
    for (const match of text.matchAll(shape)) places.push([match.index, match.index + match[0].length, "a secret by its shape"]);
  }
  for (const match of text.matchAll(/-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[^"'\n]*/g)) places.push([match.index, match.index + match[0].length, "a private key with no end"]);
  // Free text also hides every later value glued on with a comma and no space,
  // and a JSON string that closes on a later line. redactSecrets does not.
  if (free) {
    const glued = /(?<![\w-])(?:[\w.-]{0,32}(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?|authorization|pwd)|password\d{1,3})\s*[:=]\s*(?:\[redacted\]|"[^"\n]*"|'[^'\n]*'|[^[\]\s"',;]{1,200}),(?![\s"']|\[redacted\])([^\s"',;)}\]]{1,200})/gi;
    for (const match of text.matchAll(glued)) {
      if (text[match.index] === "-") continue;
      const tail = match[1];
      const at = match.index + match[0].length - tail.length;
      places.push([at, at + tail.length, "a second value glued on with a comma"]);
      let to = at + tail.length;
      while (text[to] === ",") {
        const next = text[to + 1] ?? "";
        if (!next || /[\s"']/.test(next) || text.startsWith("[redacted]", to + 1)) break;
        const rest = /^[^\s"',;)}\]]{1,200}/.exec(text.slice(to + 1));
        if (!rest) break;
        places.push([to + 1, to + 1 + rest[0].length, "a second value glued on with a comma"]);
        to += 1 + rest[0].length;
      }
    }
    const jsonName = /[\w.-]{0,32}(?:password|passwd|passphrase|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|credentials?)(?:[_.-]?(?:key|value))?(?:\\{0,8}["'])?\s*[:=]\s*"/gi;
    for (const name of text.matchAll(jsonName)) {
      let at = name.index - 1;
      const floor = Math.max(0, name.index - 8);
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
      places.push([open, closed + 1, "a JSON value that closes on a later line"]);
    }
  }
  return places;
}
