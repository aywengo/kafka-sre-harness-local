// Every form of a credential that chat intake must withhold, each one alone. The list
// is in docs/chat-intake.md, "What is withheld". A text is built raw first and then put
// into JSON by JSON.stringify, so each layer is real JSON.

export const MARK = "BOUNDARY";

const base64 = (text, kind = "base64") => Buffer.from(text).toString(kind);
// A pair in Base64 does not hold the mark as it is, so what stands for it is listed too.
const PAIRS = [`user:${MARK}`, `u:${MARK}?ÿ>`, `:${MARK}`, `${MARK}:`, "u:p"].map((pair) => base64(pair));
const CLAIMS = base64(JSON.stringify({ sub: MARK }), "base64url");
const SHORT = "a7X9zQ";
// What no file and no output may hold after one of these forms came in.
export const HIDDEN = [MARK, ...PAIRS.map((pair) => pair.replace(/=+$/, "")), CLAIMS, SHORT];
export const shows = (text) => HIDDEN.some((value) => text.includes(value));

const NAMES = [
  "password", "passwd", "passphrase", "secret", "token", "credential", "credentials", "api_key", "api-key", "apiKey", "private_key", "access_key",
  "secretKey", "clientSecretValue", "PASSWORD", "Token", "KAFKA_PASSWORD", "AWS_SECRET_ACCESS_KEY", "ssl.keystore.password", "authorization", "Authorization",
];
const ASSIGN = ["=", ":", ": ", " = ", "\t=\t", " :\n"];
const FLAGS = [
  "--token", "--password", "--passwd", "--secret", "--credential", "--credentials", "--passphrase", "--api-key", "--apikey", "--private-key", "--bearer", "--authorization",
  "--token-file", "--tokenFile", "--sasl-password", "--client-key", "--client-certificate", "--kubeconfig",
  "-token", "-password", "-client-key", "--PASSWORD", "--Token", "--Client-Key", "--KubeConfig",
];
const GAPS = ["=", " ", " = ", "\t", "\n", "\r", "\r\n"];

const bare = ["", ".", "/", "./", "../", ",", ";", ")", "]", "}", "\\", "C:\\", "&", "%", "$", "-", "@"];
const inside = ["", "foo ", " ", "\t", ".", "/", "./", ",", ";", "]", "\\", "C:\\dir\\", ": "];
const VALUES = [
  ...bare.map((start) => `${start}${MARK}`),
  ...["\"", "'"].flatMap((quote) => [
    ...inside.map((start) => `${quote}${start}${MARK}${quote}`),
    ...[" ", ".", "/", ";", ",", "\\\\", " bar"].map((end) => `${quote}${MARK}${end}${quote}`),
    `${quote}a\\${quote}${MARK}${quote}`,
  ]),
];

const SHAPES = [
  `Bearer ${MARK}abcdef`, `bearer\t${MARK}`, `Bearer "foo ${MARK}"`, `Authorization: Bearer ${MARK}`, `authorization: Token token=${MARK}`,
  `Basic ${MARK}abcdef==`, `Authorization: Basic ${MARK}`,
  ...PAIRS.map((pair) => `Basic ${pair}`), `basic\t${PAIRS[0]}`, `Basic ${PAIRS[1].replace(/=+$/, "")}`, `Basic ${base64(`u:${MARK}?ÿ>`, "base64url")}`, `Basic "${PAIRS[0]}"`, `Basic ${PAIRS[0]}, next`,
  `Bearer ${SHORT}`, `bearer ${SHORT}.`, `Bearer "${SHORT}"`, `Bearer ${MARK}`,
  `https://user:${MARK}@db.example/x`, `https://${MARK}@db.example/x`, `redis://:${MARK}@db.example`, `mongodb://user:a/${MARK}@db.example`, `amqp://user:p:${MARK}@db.example/x`,
  `jdbc:postgresql://db.example/x?user=a&password=${MARK}`, `https://db.example/x?a=1&token=${MARK}`, `https://db.example/x?access_token=${MARK}&b=2`,
  `Server=db;User Id=a;Password=${MARK};`, `PlainLoginModule required username="a" password="${MARK}";`,
  `https://hooks.slack.com/services/T0/B0/${MARK}`, `https://demo.webhook.office.com/${MARK}`, `https://outlook.office.com/webhook/${MARK}`,
  `xoxb-1-${MARK}`, `xoxp-1-${MARK}`, `xoxe-1-${MARK}`, `xoxe.xoxb-1-${MARK}`, `xoxe.xoxp-1-${MARK}`, `xapp-1-${MARK}`, `xwfp-1-${MARK}`,
  `wss://wss-primary.slack.com/link/?ticket=${MARK}`, `glsa_${MARK}abcdefghij_01`, `glc_${MARK}abcdefghij`,
  `ghp_${MARK}abcdefghijkl`, `github_pat_${MARK}abcdefghijkl`, `AKIA${MARK}01234567`, `ASIA${MARK}01234567`, `sk-${MARK}abcdefghijkl`, `sk-ant-${MARK}abcdefghijkl`, `sk-proj-${MARK}abcdefghijkl`,
  `eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.${MARK}`, `ghs_1_eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.${MARK}`, `eyJhbGciOiJkaXIifQ..${MARK}.${MARK}.${MARK}`,
  // The shortest parts: no signature, no claims, a header with one name, and spaces in it.
  `eyJhbGciOiJub25lIn0.${CLAIMS}.`, `eyJhbGciOiJub25lIn0.e30.${MARK}`, `eyJhIjoxfQ.e30.${MARK}`, `${base64("{ \"alg\": \"none\" }", "base64url")}.${CLAIMS}.`, `${base64("{\n\"alg\":\"none\"}", "base64url")}.${CLAIMS}.x`, `key_eyJhbGciOiJub25lIn0.${CLAIMS}.`,
  // Joined to a colour code or to another word, or without what comes first.
  ...["\u001b[31m", "key_"].flatMap((start) => [`${start}ghp_${MARK}abcdefghijkl_x`, `${start}xoxb-1-${MARK}`, `${start}glsa_${MARK}abcdefghij_01`, `${start}AKIA${MARK}01234567_x`]),
  `\u001b[1;31mBearer ${MARK}`, `\u001b[31m--token ${MARK}`, `\u001b[31msk-${MARK}abcdefghijkl`, `sk-svcacct-${MARK}abcdefghijkl`, `sk-or-v1-${MARK}abcdefghijkl`,
  `hooks.slack.com/services/T0/B0/${MARK}`, `//demo.webhook.office.com/webhookb2/${MARK}`, `${MARK}\n-----END PRIVATE KEY-----`,
  `Bearer 1|${MARK}`, `Bearer ab%${MARK}`, `Bearer " ${MARK}"`, `Basic a:${MARK}`, `Basic " a:${MARK}1"`,
  `HOOKS.SLACK.COM/services/T0/B0/${MARK}`, `hooks.slack.com:443/services/T0/B0/${MARK}`, `demo.webhook.office.com:443/webhookb2/${MARK}`, `HTTPBearer ${MARK}`,
  `\u001b[1mx\u001b(B\u001b[m--token ${MARK}`, `\u001b(BBearer ${MARK}`, `\u009b31m--token ${MARK}`, `[31mBearer ${MARK}`, `[0m--token ${MARK}`, `[31msk-${MARK}abcdefghijkl`,
  `redis://ab;${MARK}@db.example`, `redis://ab,${MARK}@db.example`, `postgres://user:12345!a/${MARK}@db.example`, `postgres://user:1-${MARK}/x@db.example`, `postgres://[user]:a/${MARK}@db.example`, `redis://:foo ${MARK}@db.example`,
  `redis://:123/${MARK}@db.example`, `postgres://user:foo ${MARK}@db.example`, `postgres://user:${MARK}${"p".repeat(150)}/x@db.example`,
  // A space first in the header, and a longer header after another word.
  `${base64(" {\"alg\":\"HS256\"}", "base64url")}.${CLAIMS}.x`, `${base64("\n\t{\"alg\":\"none\"}", "base64url")}.${CLAIMS}.`,
  `*Password*: ${MARK}`, `\`password\`: ${MARK}`, `**token**: ${MARK}`, `<b>Password</b>: ${MARK}`, `user[password]=${MARK}`, `config['password']=${MARK}`,
  `-----BEGIN A-B-----\n${MARK}`, `-----BEGIN -----\n${MARK}`, `//user:${MARK}@db.example`, `hooks.slack.com./services/T0/${MARK}`, `key_wss://a.example/?ticket=${MARK}`,
  `OAUTHBEARER a7${MARK}`, `sasl OAUTHBEARER "${MARK}"`, `oauthbearer=a7${MARK}`, `OAUTHBEARER " ${MARK}"`, `{"oauthbearer":"${MARK}"}`,
  // Longer than any number that a check could stop at.
  `redis://u:${MARK}${"a".repeat(1016)}@db`, `redis://${"u".repeat(3_000)}:${MARK}@db`, `postgres://${"u".repeat(300)}:a/${"b".repeat(3_000)}${MARK}@db.example`, `redis://${MARK}${"a".repeat(3_000)}@db`, `redis://:a${"b/".repeat(2_000)}${MARK}@db`,
  `--${"a".repeat(70)}-password ${MARK}`, `--token-${"a".repeat(70)} ${MARK}`, `Bearer ${"a".repeat(3_000)}${MARK}`, `sk-${"a".repeat(600)}1${MARK}`, `https://${"a".repeat(300)}.example/hooks.slack.com/${MARK}`,
  `\u001b[${"0;".repeat(30)}1m--token ${MARK}`, `-----BEGIN ${"A".repeat(60)} PRIVATE KEY-----\n${MARK}`,
  `-----BEGIN PRIVATE KEY-----\n${MARK}\n-----END PRIVATE KEY-----`, `-----BEGIN RSA PRIVATE KEY-----\n${MARK}`, `-----BEGIN PRIVATE KEY----- ${MARK}`,
];

export const FORMS = [
  ...NAMES.flatMap((name) => ASSIGN.flatMap((assign) => VALUES.map((value) => `${name}${assign}${value}`))),
  ...["\"", "'"].flatMap((quote) => NAMES.flatMap((name) => VALUES.map((value) => `${quote}${name}${quote}: ${value}`))),
  ...FLAGS.flatMap((name) => GAPS.flatMap((gap) => VALUES.map((value) => `${name}${gap}${value}`))),
  ...SHAPES,
];

// A few of each kind, for tests where every text costs a whole triage.
export const FEW = [
  `password=${MARK}`, `"password": "foo ${MARK}"`, `token: ,${MARK}`, `KAFKA_PASSWORD\t=\t./${MARK}`, `apiKey=' ${MARK}'`,
  `--token ${MARK}`, `--token\t${MARK}`, `--password\n"foo ${MARK}"`, `--client-key\r\n./${MARK}`, `--kubeconfig=${MARK}`, `-password '${MARK}'`,
  ...SHAPES,
];

// What can stand before a form and has no credential in it.
export const BEFORE = ["", "Lag is high ", "Lag is high\n", "Lag\t", "Lag\r\n", "it's high ", "say \"up\" ", "(", "[", "C:\\temp\\ "];

// Another setting beside the form, and what stands between the two.
export const BESIDE = ["pod=demo-0", "url=\"jdbc:demo;password=\"", "url='jdbc:demo;password='", "msg=\" login failed password=\"", "cmd=\" tool --token \"", "password=\"\"", "--token \"A\"", "password='A'"];
export const BETWEEN = [" ", "\t", "\n", "\r\n", ",", ", ", ";", ": ", ". ", ")", "|"];

// The text itself, and one, two and three real layers of JSON.
export function layersOf(raw, depth = 3) {
  const out = [raw];
  for (let layer = 1; layer <= depth; layer += 1) {
    const inner = out[layer - 1];
    const text = JSON.stringify(layer % 2 ? { m: inner, pod: "demo-0" } : inner);
    const back = JSON.parse(text);
    if ((layer % 2 ? back.m : back) !== inner) throw new Error("A layer of JSON does not give the text back.");
    out.push(text);
  }
  return out;
}

// A Bearer value that is signs only, or that looks like an ordinary word. Each stands alone.
export const BEARER_ALONE = ["Bearer +/+/", "Bearer -._~+/", "Bearer ErRoR==", "Bearer ToKeN.", "Bearer token", "Bearer realm=", "OAUTHBEARER +/+/"];

// No credential in any of them, however close.
export const CLEAN = [
  "Lag on orders is above 1000 for 5 minutes. Dashboard: https://grafana.example.com/d/abc123/kafka?orgId=1&var-topic=orders&from=now-1h",
  "Paging <@U0123|Jane Doe> and <!here>, see <https://runbooks.example.com/lag|the runbook>",
  "The token expired. Rotate the password and the client secret by hand",
  "Basic authentication failed for the consumer, a basic check of the bearer is next",
  "Basic PodMonitor for KafkaTopic, a basic 5-minute check, Basic KafkaTopic, basic https://runbooks.example.com",
  "SASL OAUTHBEARER authentication failed, SASL/OAUTHBEARER login failed, sasl.mechanism=OAUTHBEARER: no login",
  "www-authenticate: Bearer realm=\"kafka\", Basic realm=\"kafka\"",
  "Broker http://broker-0:9092. Write to ops@example.com",
  "Get http://prom:9090: connection refused, owner ops@example.com",
  "// see user@example.com, path//to:here ops@example.com",
  "Bearer token expired. The bearer was rejected, bearer auth failed, no bearer in header",
  "File C:\\token\\new was not found, and neither was C:\\password\\table",
  "Broker https://broker-0.example.com:9093/x@y is down, write to oncall@example.com",
  "--max-tokens 5 --tokens 7, tokens: 5, token-expiry: 3, secretName: demo",
  "Secret demo-user was not found, it's \"down\" and 'late'",
  "{\"name\":\"demo-0\",\"ready\":false,\"note\":\"say \\\"up\\\"\\tnow\"}",
  "password=[redacted] on orders",
  "Pod nginxapp-7d9f8b-abc is not ready, linuxapp-1 restarted, topic sk-orders-payments-events has lag",
  "com.example.KeyJsonDeserializer.initialize.converters is missing, rate(errors_total[5m]) is high",
  "listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093 owner a@example.com",
  "advertised PLAINTEXT://:9092 (owner:kafka) a@example.com, SSL://:9093,mail b@example.com",
  "<https://grafana.example.com|Dashboard:orders> cc <@U0123>",
  "{\"url\":\"https://grafana.example.com\",\"state\":\"firing\", \"to\": \"oncall@example.com\"}",
  "Bootstrap kafka://b1:9092,b2:9092/orders@3 and https://[::1]:9090/graph?u=a@example.com",
  "The risk-assessment-for-orders-and-payments job and task-abcdefghijklmnopqrstuvw are late",
];
