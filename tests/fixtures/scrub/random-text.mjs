// Random texts for the scrubber, the same ones for the same seed. Each value that
// stands for a secret holds a marker of its own, so a test can say which one stayed.

export function randomTexts(seed) {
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

  const FLAGS = ["--token", "--password", "--client-key", "--kubeconfig", "-token", "--sasl-password", "--data", "--set", "-H"];
  const NAMES = ["password", "client_secret", "secretKey", "token", "api_key", "ssl.truststore.password", "spring.kafka.properties.ssl.truststore.password", "url", "name", "authorization", "Authorization", "jdbc:demo;password"];
  const LINKS = ["https://h/x", "https://h/x?token=", "https://hooks.slack.com/x", "https://hooks.slack.com/x?a=1&token=", "wss://h/x", "wss://h/x?my_token=", "https://user:pw@h/x"];
  const TAILS = ["", "", "", "password=", ";password=", "secret=", "token: ", "--token", "--password ", " Bearer ", "\\", "[redacted]"];
  const QUOTES = ["", "", "\"", "\"", "\"", "'", "'", "\\\"", "\\'", "\\\\\\\""];
  const GAPS = ["", "", " ", " ", " ", ",", ",", ", ", ";", "; ", "\n", ")", "}", "&", "\\n"];

  function inner() {
    const parts = [];
    const count = 1 + Math.floor(random() * 3);
    for (let i = 0; i < count; i += 1) parts.push(pick([marker, marker, () => "foo", () => pick(LINKS), () => `${pick(NAMES)}=${marker()}`, () => `${pick(FLAGS)} ${marker()}`])());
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
    () => pick(["orders", "Bearer", "[redacted]", "\"", "'", "\"password=\"", "\"secret=\"", "{", "UnderReplicatedPartitions", "eyJhbGciOiJI.eyJzdWIiOiIx.c2lnbmF0dXJl"]),
  ];
  return () => {
    serial = 0;
    let text = "";
    const count = 1 + Math.floor(random() * 5);
    for (let i = 0; i < count; i += 1) text += `${i > 0 ? pick(GAPS) : ""}${pick(PIECES)()}`;
    return text;
  };
}

export const markersIn = (text) => new Set(text.match(/MARK\d+END/g) ?? []);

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
