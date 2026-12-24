// Two settings next to each other, each one closed by its own quotes, in every
// combination. What is right is read from how a text is built and never from what
// another scrubber does: each BOUNDARY has to go, and pod=p has to stay.

export const SEPARATORS = [" ", "\t", ",", ", ", ";", "; ", ")", "]", "}", "&", "|", "<", ">", "/>", ":", ": ", ".", ". "];
export const NAMES = ["password", "passwd", "passphrase", "secret", "token", "credentials", "api_key", "private_key", "access_key", "secretKey", "ssl.truststore.password", "authorization"];
export const FLAGS = ["--token", "--password", "--client-key", "--kubeconfig"];

// The first setting. flags says that redactSecrets has to hide its secret too.
const other = (q) => (q === "\"" ? "'" : "\"");
export const FIRST = [
  ...NAMES.map((name) => ({ kind: "a name with nothing after it ends the value", make: (q) => `url=${q}jdbc:demo;${name}=${q}` })),
  { kind: "a name with nothing after it ends the value", make: (q) => `cmd=${q}tool --token=${q}` },
  { kind: "a name with nothing after it ends the value", make: (q) => `cmd=${q}tool --token ${q}` },
  { kind: "empty", make: (q) => `password=${q}${q}` },
  { kind: "empty", make: (q) => `url=${q}${q}` },
  { kind: "plain", make: (q) => `url=${q}demo${q}` },
  { kind: "plain", make: (q) => `password=${q}foo BOUNDARY${q}` },
  { kind: "plain", flags: true, make: (q) => `--token=${q}foo BOUNDARY${q}` },
  { kind: "a setting inside", make: (q) => `url=${q}jdbc:demo;password=BOUNDARY${q}` },
  { kind: "a setting inside", make: (q) => `url=${q}jdbc:demo password=BOUNDARY next${q}` },
  { kind: "a setting inside", make: (q) => `password=${q}foo token=BOUNDARY${q}` },
  { kind: "a setting inside", make: (q, slash) => `password=${q}foo token=${slash}${other(q.at(-1))}BOUNDARY x${slash}${other(q.at(-1))}${q}` },
  { kind: "a setting inside", flags: true, make: (q) => `cmd=${q}tool --token BOUNDARY next${q}` },
  { kind: "a setting inside", flags: true, make: (q) => `cmd=${q}tool --token BOUNDARY${q}` },
];

export const SECOND = [
  ...NAMES.flatMap((name) => ["=", ": "].map((assign) => ({ make: (q) => `${name}${assign}${q}foo BOUNDARY${q}` }))),
  ...NAMES.map((name) => ({ make: (q) => `${q}${name}${q}: ${q}foo BOUNDARY${q}` })),
  ...FLAGS.flatMap((name) => ["=", " "].map((assign) => ({ flags: true, make: (q) => `${name}${assign}${q}foo BOUNDARY${q}` }))),
];

// Alone, in a string of a JSON line, and in JSON inside such a string. A tab between the
// settings is written as \t there, and the scrubber does not take that for a space, as in
// 0.4.0. So it is only used alone. credential-forms.mjs has it in JSON, for chat intake.
export const WRAPS = [
  { slash: "", wrap: (text) => text },
  { slash: "\\", wrap: (text) => `{"m":"${text}","n":1}` },
  { slash: "\\\\\\", wrap: (text) => `{"m":"{\\"k\\":\\"${text}\\"}","n":1}` },
];

export function* twoSettings() {
  for (const { slash, wrap } of WRAPS) {
    for (const one of ["\"", "'"]) for (const two of ["\"", "'"]) {
      // An apostrophe needs no backslash in JSON.
      const quote = (q) => (q === "'" ? q : `${slash}${q}`);
      for (const first of FIRST) for (const separator of SEPARATORS) for (const second of SECOND) {
        if (slash && separator === "\t") continue;
        const text = wrap(`${first.make(quote(one), one === "'" ? slash : "")}${separator}${second.make(quote(two))} pod=p`);
        if (slash) JSON.parse(text);
        yield { text, first, second, separator, one, two, slash, flags: Boolean(second.flags) && (first.flags || !first.make("\"", "").includes("BOUNDARY")) };
      }
    }
  }
}

// What is left out, because one text can be read in two ways. Each entry says what
// happens now: shows is what stays although it can be a secret, hides is what goes,
// and lost says that pod=p goes.
export const AMBIGUOUS = [
  { text: 'password="foo token="BB CC"" pod=p', shows: "BB CC", why: "The same quote inside a value, with no backslash: the second quote closes the first value, so BB CC stands outside of any quotes." },
  { text: `"password=". 'BB CC' pod=p`, shows: "BB CC", why: "A quoted text after a period belongs to no name. After a colon, as in \"password=\": 'x', it is the value and is hidden." },
  { text: '"password=": BBCC pod=p', shows: "BBCC", why: "The quote can end a string, and a word without quotes after the colon can be the next part of a sentence." },
  { text: 'split(",") password=" BB CC', shows: "BB CC", why: "The quote is not closed, and a space follows it: it can end a string as well as open a value." },
  { text: "can't token: '&SEC1Z token='SEC5Z' st=x", hides: "SEC5Z", why: "Crossed quotes: the second quote can close the first value or open the next one. Both are hidden, because the next one is closed." },
  { text: `url="a;",password=" x --token 'y" pod=p`, lost: true, why: "The quote after the comma can close a string, and the inner quote is not closed." },
  { text: `url="jdbc:demo;password="password='foo BOUNDARY' pod=p`, lost: true, why: "No separator: a quote with a word right after it opens a value, and that value is not closed." },
  { text: `url="jdbc:demo;password="?password='foo BOUNDARY' pod=p`, lost: true, why: "A character that is no separator: a value can start with it, and that value is not closed." },
  { text: `url=f"jdbc:demo;password=": password='foo BOUNDARY' pod=p`, lost: true, why: "Only the count of the quotes says that a string is open. A value can start with a colon, and that value is not closed." },
];
