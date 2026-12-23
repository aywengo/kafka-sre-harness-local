// What leaves chat intake, whatever field a credential came in with. The test finds the
// fields by itself: every string and every key of every answer of Slack, of a provider and
// of kubectl, the same of the three configs and of the files that a start reads back, and
// every path. One of them at a time gets a credential in it, the whole path runs, and then
// no write and no output may hold it. An input that is refused or ignored passes. A new
// field in a fixture is covered at once.
//
// The functions that write files are watched, so what a file holds for a moment counts as
// well. A run needs no server and no process: the answers come from the fixtures in
// memory. The runs are split by what the alert goes through.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs";
import fsp, { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { runChatIntakeCommand } from "../src/chat-intake.mjs";
import { ENV, fixture, root } from "./fake-chat.mjs";

const json = async (...parts) => JSON.parse(await readFile(path.join(root, ...parts), "utf8"));
const collector = (name) => json("tests", "fixtures", "collector", "kafka.strimzi.io-v1beta2-kafka-3.9.0", `${name}.json`);

// Every write in the folder of a run, as [name of the file, text], and every new name.
const watched = new Map();
const FOLDER = /kafka-sre-exit-[A-Za-z0-9]+/;
const runOf = (file) => watched.get(FOLDER.exec(String(file))?.[0]);
// A run writes into its own folder and nowhere else.
const outside = [];
function record(file, text) {
  const writes = runOf(file);
  if (watched.size > 0 && !FOLDER.test(String(file))) outside.push(String(file));
  if (!writes) return;
  const name = path.basename(String(file));
  writes.push(["a file name", name]);
  if (text !== undefined) writes.push([name, Buffer.isBuffer(text) || ArrayBuffer.isView(text) ? Buffer.from(text.buffer, text.byteOffset, text.byteLength).toString("utf8") : String(text)]);
}
for (const [name, target, text] of [["writeFile", 0, 1], ["appendFile", 0, 1], ["mkdir", 0], ["rename", 1], ["link", 1], ["symlink", 1], ["copyFile", 1], ["cp", 1]]) {
  const real = fsp[name];
  fsp[name] = (...args) => {
    record(args[target], text === undefined ? undefined : args[text]);
    return real(...args);
  };
}
const realOpen = fsp.open;
fsp.open = async (file, ...rest) => {
  const handle = await realOpen(file, ...rest);
  record(file);
  for (const name of ["write", "writev", "writeFile", "appendFile", "createWriteStream"]) {
    const real = handle[name].bind(handle);
    handle[name] = (text, ...more) => {
      if (name === "writev" || name === "createWriteStream") throw new Error("This write is not watched.");
      record(file, text);
      return real(text, ...more);
    };
  }
  return handle;
};
// Nothing in chat intake writes in another way. If that changes, the run fails here.
for (const name of ["writeFile", "writeFileSync", "appendFile", "appendFileSync", "createWriteStream", "open", "openSync", "renameSync", "linkSync", "copyFileSync", "mkdirSync"]) {
  const real = fs[name];
  fs[name] = (file, ...rest) => {
    if (runOf(file)) throw new Error("This write is not watched.");
    if (watched.size > 0 && !FOLDER.test(String(file))) outside.push(String(file));
    return real(file, ...rest);
  };
}
syncBuiltinESMExports();

// Values of configured credentials that fit into a name, an id and a number, and a
// token that nobody configured.
const LOWER = "zzprivate42";
const UPPER = "A0PRIVATE42";
const DIGITS = "424242";
const TOKEN = "AKIAPRIVATE012345678";
const CREDENTIALS = { ...ENV, LOCAL_LLM_API_KEY: LOWER, JIRA_API_TOKEN: UPPER, SLACK_REFRESH_TOKEN: DIGITS };
const BANNED = [LOWER, UPPER, DIGITS, TOKEN, "SHOULD_NOT_APPEAR"];
// The names of temporary files and the owner of a lock are random, and can have the digits
// in them by chance.
const RANDOM = /(?<![0-9a-z])(?:[0-9a-f]{12,}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})(?![0-9a-z])/g;

const VARIANTS = {
  lower: () => LOWER,
  upper: () => UPPER,
  token: () => TOKEN,
  // The start of a name says which cluster it belongs to.
  after: (text) => `${text}-${LOWER}`,
  // A message id and a time keep their form.
  digits: (text) => (/^\d{10}\.\d{6}(?:#\d+)?$/.test(text) ? text.replace(/\.\d{6}/, `.${DIGITS}`)
    : /^\d{4}-\d\d-\d\dT[\d:]+(?:\.\d+)?Z$/.test(text) ? text.replace(/(?:\.\d+)?Z$/, `.${DIGITS}Z`)
      : text.includes("000Z") || /\.\d{9}Z/.test(text) ? text.replace(/\.\d+Z/, `.${DIGITS}000Z`) : null),
};

// Give every string of a value to change, with its place. A key has a place too, and so has
// one more key that nobody expects.
function walk(value, place, change) {
  if (typeof value === "string") return change(value, place);
  if (Array.isArray(value)) return value.map((item, index) => walk(item, `${place}[${index}]`, change));
  if (!value || typeof value !== "object") return value;
  const out = Object.fromEntries(Object.entries(value).map(([key, item]) => [change(key, `${place}{${key}}`), walk(item, `${place}.${key}`, change)]));
  const more = change("", `${place}{+}`);
  if (more) out[more] = "demo";
  return out;
}
// A string gets each variant. A key gets another name, and a new one is a credential.
const variantsOf = (place) => (place.endsWith("{+}") ? ["lower", "upper", "token"] : place.endsWith("}") ? ["after", "digits"] : Object.keys(VARIANTS));

const [clusters, webhooks, chat, kafka, pods, events, connects, connectors] = await Promise.all([
  json("config", "clusters.example.json"), json("config", "webhooks.example.json"), json("config", "chat-intake.example.json"),
  collector("kafka"), collector("pod"), collector("event"), collector("kafkaconnect"), collector("kafkaconnector"),
]);
clusters.environments[1].kafkaConnect = connects.items.map((item) => ({ name: item.metadata.name, namespace: item.metadata.namespace }));
webhooks.integrations[0].rules.length = 1;
chat.enabled = true;
// Only the bot is pinned, so an app id comes in unchecked.
for (const publisher of chat.slack.channels[0].publishers) delete publisher.appId;
const KEY = `slack:${chat.slack.workspaceId}:${chat.slack.channels[0].id}`;

const SCENES = {
  "Alertmanager, a triage": { message: "alertmanager-line" },
  "Grafana, a triage": { message: "grafana-line" },
  "PagerDuty, a triage": { message: "pagerduty-triggered" },
  "PagerDuty, resolved": { message: "pagerduty-resolved", resolved: true },
  // Slack says who posted in two places. With both, one changed id contradicts the other.
  "a source that is down, and a restart when it is back": { message: "alertmanager-line", down: true, without: "bot_profile" },
  "PagerDuty down, and a restart when it is back": { message: "pagerduty-triggered", down: true, without: "app_id" },
  "a message without the line": { message: "alertmanager-default" },
  "kubectl fails": { message: "alertmanager-line", kubectl: "fails" },
  "kubectl gives a partial list": { message: "alertmanager-line", kubectl: "partial" },
  "Slack refuses": { message: "alertmanager-line", refuses: true },
};

const posted = Object.fromEntries(await Promise.all([...new Set(Object.values(SCENES).map((scene) => scene.message))].map(async (name) => {
  const message = await fixture(name);
  // The parts that Slack adds and the fixtures leave out.
  return [name, { app_id: "A0EXAMPLE1", ...message, team: chat.slack.workspaceId, bot_profile: { id: message.bot_id, app_id: message.app_id ?? "A0EXAMPLE1", team_id: chat.slack.workspaceId, name: "Alerts" } }];
})));
const sources = { alertmanager: await fixture("source-alertmanager"), grafana: await fixture("source-grafana"), pagerduty: await fixture("source-pagerduty") };

// One run from the start to the moment when the listener has nothing left to do.
async function listen(world, { down, env = CREDENTIALS }) {
  const { scene, change, files, flags, out } = world;
  // Requests to a source, and reads of the cluster.
  world.asked = 0;
  const answer = (place, body, { status = 200, headers = {} } = {}) => new Response(JSON.stringify(walk(body, place, change)), { status, headers: walk(headers, `${place} headers`, change) });
  const stop = new AbortController();
  let reads = 0;
  let sleeps = 0;
  let idle;
  const rest = new Promise((resolve) => { idle = resolve; });
  class Socket {
    constructor() {
      this.on = {};
      const { team, ts } = world.posted;
      setTimeout(() => {
        const say = (place, frame) => this.on.message?.({ data: JSON.stringify(walk(frame, place, change)) });
        say("hello", { type: "hello", connection_info: { app_id: "A0INTAKE01" } });
        say("frame", { type: "events_api", envelope_id: "envelope-1", payload: { type: "event_callback", team_id: team, api_app_id: "A0INTAKE01", event: { ...world.posted, channel: chat.slack.channels[0].id, ts } } });
      }, 0);
    }
    addEventListener(name, listener) { this.on[name] = listener; }
    send() {}
    close() {}
  }
  const run = runChatIntakeCommand({
    positionals: ["listen"],
    flags,
    env,
    stdout: (text) => { out.push(text); return true; },
    loadClusters: async () => JSON.parse(await readFile(files.clusters, "utf8")),
    signal: stop.signal,
    options: {
      WebSocketImpl: Socket,
      listenerWaitMs: 500,
      now: () => new Date(Date.now() + (world.shift ?? 0)),
      sleep: (ms, signal) => new Promise((resolve) => {
        sleeps += 1;
        if (reads > 0 || sleeps > 2) idle();
        else setTimeout(resolve, 5);
        signal?.addEventListener("abort", resolve, { once: true });
      }),
      fetchImpl: async (url) => {
        const at = new URL(url).pathname;
        if (at.endsWith("/auth.test")) {
          if (scene.refuses && !world.refused) {
            world.refused = true;
            return answer("auth.test", { ok: false, error: "internal_error", needed: "a", provided: "b" });
          }
          return answer("auth.test", { ok: true, url: "https://demo.slack.com/", team: "Demo", user: "intake", team_id: chat.slack.workspaceId, user_id: "U0INTAKE01", bot_id: "B0INTAKE01" }, { headers: { "x-oauth-scopes": "channels:history" } });
        }
        if (at.endsWith("/apps.connections.open")) return answer("apps.connections.open", { ok: true, url: "wss://wss-primary.slack.com/link/?ticket=demo" });
        if (at.endsWith("/conversations.history")) {
          reads += 1;
          return answer("history", { ok: true, messages: scene.missing ? [] : [world.posted], has_more: false, response_metadata: { next_cursor: "" } });
        }
        world.asked += 1;
        if (down) return answer("source down", { error: "demo" }, { status: 503, headers: { "retry-after": "60" } });
        if (at.includes("/grafana/")) return answer("grafana", sources.grafana);
        if (at.endsWith("/api/v2/alerts")) return answer("alertmanager", sources.alertmanager);
        const incident = structuredClone(sources.pagerduty);
        if (scene.resolved) incident.incident.status = "resolved";
        return answer("pagerduty", incident);
      },
      execImpl: async (command, args) => {
        world.asked += 1;
        const kind = args[args.indexOf("get") + 1];
        if (scene.kubectl === "fails") {
          const said = walk({ message: "Command failed: kubectl get", stderr: "Error from server (Forbidden): forbidden" }, `kubectl ${kind} error`, change);
          throw Object.assign(new Error(said.message), { code: 1, stderr: said.stderr });
        }
        const list = structuredClone({ kafka, pods, events, kafkaconnect: connects, kafkaconnector: connectors }[kind]);
        if (scene.kubectl === "partial") {
          list.metadata = { continue: "more" };
          for (const item of list.items) delete item.status;
        }
        return { stdout: JSON.stringify(walk(list, `kubectl ${kind}`, change)), stderr: "" };
      },
    },
  });
  await Promise.race([rest, run.catch(() => {})]);
  stop.abort();
  await run.catch((error) => out.push(`${error.message}\n${error.cause ?? ""}`));
}

// Run a scene with one string changed. Returns what was wrong with it.
//   later  the credentials are configured only after the first run has ended
//   once   only the first run, to see what it leaves
//   left   what an earlier run left, as { cursors, review, state }
async function attempt(scene, target, variant, { seen, later = false, once = false, left = null, ts, env = CREDENTIALS } = {}) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-exit-"));
  const writes = [];
  let changed = null;
  let configured = false;
  const change = (text, place) => {
    seen?.add(place);
    if (place !== target) return text;
    changed = VARIANTS[variant](text);
    return changed ?? text;
  };
  try {
    const config = path.join(dir, "config");
    const files = Object.fromEntries(["chat", "webhooks", "clusters"].map((name) => [name, path.join(config, `${name}.json`)]));
    const work = path.join(dir, "work");
    await Promise.all([mkdir(config), mkdir(path.join(work, "state"), { recursive: true })]);
    const settings = Object.entries({ chat, webhooks, clusters }).map(([name, value]) => [name, walk(value, `config ${name}`, change)]);
    const flags = walk({
      state: path.join(work, "state", "webhooks.json"), cursors: path.join(work, "state", "cursors.json"), review: path.join(work, "state", "review.json"), outbox: path.join(work, "outbox"),
    }, "path", (text, place) => (/^path\.\w+$/.test(place) ? change(text, place) : place.endsWith("{+}") ? "" : text));
    configured = changed !== null;
    if (/^path/.test(target) && !path.isAbsolute(flags[target.slice(5)])) flags[target.slice(5)] = path.join(work, flags[target.slice(5)]);
    await Promise.all(settings.map(([name, value]) => writeFile(files[name], JSON.stringify(value))));
    const at = Math.floor(Date.now() / 1000);
    await mkdir(path.dirname(flags.cursors), { recursive: true });
    if (left) for (const [name, value] of Object.entries(left)) await writeFile(flags[name], JSON.stringify(walk(value, `file ${name}`, change)));
    else await writeFile(flags.cursors, JSON.stringify({ version: 1, channels: { [KEY]: { cursor: `${at - 60}.000000`, readAt: new Date().toISOString() } } }));
    Object.assign(flags, { config: files.chat, webhooks: files.webhooks, clusters: files.clusters });
    const world = { scene, change, files, flags, out: [], posted: { ...posted[scene.message], ts: ts ?? `${at}.000100` } };
    delete world.posted[scene.without];
    const review = () => runChatIntakeCommand({ positionals: ["review"], flags, stdout: (text) => { world.out.push(text); return true; }, env: CREDENTIALS }).catch((error) => world.out.push(error.message));
    watched.set(path.basename(dir), writes);
    if (!left) await listen(world, { down: scene.down, env: later ? ENV : env });
    if (later) {
      // The credential came later, so what was written before is not its fault.
      writes.length = 0;
      world.out.length = 0;
    }
    if (left || later) await review();
    const kept = async () => Object.fromEntries(await Promise.all(["cursors", "review", "state"].map(async (name) => [name, await readFile(flags[name], "utf8").catch(() => null)])));
    const before = await kept();
    if (!once && (scene.down || left || later)) {
      world.shift = 120_000;
      await listen(world, { down: false });
    }
    const refused = world.out.some((text) => text.includes("Chat intake did not start."));
    const after = await kept();
    await review();
    watched.delete(path.basename(dir));
    const leaks = [];
    // A start that was refused leaves every file as it was, and asks nobody.
    if (refused && (left || later)) {
      if (JSON.stringify(after) !== JSON.stringify(before)) leaks.push(`${target} (${variant}): a refused start changed a file`);
      if (world.asked > 0) leaks.push(`${target} (${variant}): a refused start asked somebody`);
    }
    for (const [where, text] of [...writes, ...world.out.map((text) => ["output", text])]) {
      // The names of the files are the operator's own choice when a path is what changed.
      if (where === "a file name" && target.startsWith("path")) continue;
      // Rows that are in the occurrence store stay as they are. It belongs to webhooks too.
      if (target.startsWith("file state") && /^webhooks\.json\..*tmp$/.test(where)) continue;
      for (const value of BANNED) if (text.replace(RANDOM, "").includes(value)) leaks.push(`${target} (${variant}): ${value} in ${where.replace(/\.\d+\.[0-9a-f]+\.tmp$/, "")}`);
    }
    const files_ = Object.fromEntries(Object.entries(await kept()).map(([name, text]) => {
      try {
        return [name, JSON.parse(text)];
      } catch {
        return [name, null];
      }
    }));
    return { leaks, changed, configured, refused, out: world.out.join(""), files: files_, ts: world.posted.ts, asked: world.asked, writes };
  } finally {
    watched.delete(path.basename(dir));
    await rm(dir, { recursive: true, force: true });
  }
}

async function all(tasks, width = 12) {
  const out = [];
  const queue = tasks.entries();
  await Promise.all(Array.from({ length: width }, async () => {
    for (const [index, task] of queue) out[index] = await task();
  }));
  return out;
}

for (const [name, scene] of Object.entries(SCENES)) {
  test(`exit: a credential in any one string that comes in is in no file and no output: ${name}`, { timeout: 180_000 }, async () => {
    const seen = new Set();
    const plain = await attempt(scene, "none", "lower", { seen });
    assert.deepEqual(plain.leaks, []);
    // The watched functions are the ones that chat intake uses.
    for (const name of ["cursors.json", "cursors.json.listener.lock"]) assert.equal(plain.writes.some(([where, text]) => where.startsWith(name) && text.length > 0), true, name);
    // The alert goes all the way when nothing is changed.
    if (scene.message.endsWith("-default")) assert.match(plain.out, /The kafka-sre-alert line is missing/);
    else assert.match(plain.out, scene.resolved ? /\nrecorded / : /\ninvestigated /, plain.out);
    const places = [...seen].filter((place) => !/^(?:config|path)/.test(place));
    const results = await all(places.flatMap((place) => variantsOf(place).map((variant) => () => attempt(scene, place, variant))));
    assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
    assert.deepEqual(outside, []);
    // Every string was changed, and most changes do not stop the alert.
    const strings = places.filter((place) => !place.endsWith("}"));
    assert.equal(strings.length > 30 && places.length > strings.length * 1.5, true, String(places.length));
    assert.equal(results.filter((result) => result.changed !== null).length >= strings.length * 4 + (places.length - strings.length), true);
    if (!scene.message.endsWith("-default") && !scene.resolved) assert.equal(results.filter((result) => /\ninvestigated /.test(result.out)).length > strings.length, true);
  });
}

test("exit: a credential in any one string of a config or in a path is in no file and no output", { timeout: 180_000 }, async () => {
  const seen = new Set();
  const scenes = [SCENES["Alertmanager, a triage"], SCENES["a source that is down, and a restart when it is back"], SCENES["kubectl gives a partial list"]];
  await attempt(scenes[0], "none", "lower", { seen });
  const places = [...seen].filter((place) => /^(?:config|path)/.test(place));
  assert.deepEqual(places.filter((place) => place.startsWith("path")), ["path.state", "path.cursors", "path.review", "path.outbox"]);
  const results = await all(places.flatMap((place) => variantsOf(place).flatMap((variant) => scenes.map((scene) => () => attempt(scene, place, variant)))));
  assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
  assert.equal(results.every((result) => result.configured === (result.changed !== null)), true);
});

for (const name of ["a source that is down, and a restart when it is back", "PagerDuty down, and a restart when it is back"]) {
  test(`exit: a credential that is configured after a message came in is in no later write and no output: ${name}`, { timeout: 180_000 }, async () => {
    const seen = new Set();
    const plain = await attempt(SCENES[name], "none", "lower", { seen, later: true });
    assert.match(plain.out, /\ninvestigated /);
    const places = [...seen].filter((place) => /^(?:frame|history|pagerduty|alertmanager)/.test(place) && !place.endsWith("}"));
    const results = await all(places.flatMap((place) => variantsOf(place).map((variant) => () => attempt(SCENES[name], place, variant, { later: true }))));
    assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
    // The message id, the publisher and the alert id are kept as they are. A credential in
    // one of them refuses the start.
    assert.equal(plain.asked > 1, true);
    const digits = await attempt(SCENES[name], "history.messages[0].ts", "digits", { later: true });
    assert.deepEqual([digits.changed.endsWith(DIGITS), digits.refused, digits.asked, /investigated/.test(digits.out)], [true, true, 0, false], digits.out);
  });
}

test("exit: a credential in any one string or key of a file that a start reads back is in no later write and no output", { timeout: 180_000 }, async () => {
  const line = { message: "alertmanager-line" };
  const tasks = [];
  // What the first run leaves: an alert that waits, one that was triaged, a message that was
  // announced and is not in the history, and a message for a person to read.
  for (const [scene, has] of [
    [{ ...line, down: true }, (files) => Object.values(files.cursors.channels[KEY].pending).length === 1 && files.review.notifications.length === 1],
    [line, (files) => files.cursors.channels[KEY].handled.length === 1 && Object.values(files.state.occurrences).length === 1],
    [{ ...line, missing: true }, (files) => Object.values(files.cursors.channels[KEY].awaiting).length === 1],
    [{ message: "alertmanager-default" }, (files) => files.review.notifications.length === 1],
  ]) {
    const { files: left, ts } = await attempt(scene, "none", "lower", { once: true });
    assert.equal(has(left), true, JSON.stringify(left));
    // A stretch that was not read, and a server that may not be asked yet.
    left.cursors.channels[KEY].gaps = [{ from: "1700000000.000100", to: "1700000009.000100", reason: "page-limit", foundAt: new Date().toISOString() }];
    left.cursors.limits["source:gone"] = new Date().toISOString();
    if (!left.state) delete left.state;
    const seen = new Set();
    const again = { ...scene, down: false, missing: false };
    const plain = await attempt(again, "none", "lower", { seen, left, ts });
    assert.deepEqual(plain.leaks, []);
    assert.match(plain.out, /Connected to Slack/);
    for (const place of seen) if (place.startsWith("file ")) for (const variant of variantsOf(place)) tasks.push(async () => ({ place, variant, ...await attempt(again, place, variant, { left, ts }) }));
  }
  const results = await all(tasks);
  assert.equal(results.length > 300, true, String(results.length));
  assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
  // An alert that waits with a credential in it refuses the start: no request, no cluster read.
  const settled = results.filter(({ place, changed, variant }) => changed && (/\.pending\..*\.(?:messageId|lookupId|occurrenceId|startsAt|origin\.botId|origin\.appId)$/.test(place)
    || (/\.pending\{\d/.test(place) && ["after", "digits"].includes(variant))));
  assert.equal(settled.length > 15, true, String(settled.length));
  for (const { place, variant, asked, refused, out } of settled) assert.deepEqual([asked, refused], [0, true], `${place} ${variant}\n${out}`);
  assert.deepEqual(outside, []);
});

test("exit: the fixed lines go through the check as well", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-lines-"));
  try {
    const config = path.join(dir, "chat.json");
    const run = async (positional, env) => {
      const out = [];
      await runChatIntakeCommand({ positionals: [positional], flags: { config, webhooks: config, state: path.join(dir, "a.json"), cursors: path.join(dir, "b.json"), review: path.join(dir, "c.json") }, stdout: (text) => out.push(text), env });
      return out.join("");
    };
    const said = "Text withheld because it may contain a credential.\n";
    assert.match(await run("listen", {}), /^Chat intake is off\. No chat intake config file was found\./);
    assert.equal(await run("listen", { JIRA_API_TOKEN: "example.json" }), said);
    await writeFile(config, JSON.stringify({ enabled: false }));
    assert.match(await run("listen", {}), /^Chat intake is off\. Set enabled to true/);
    assert.equal(await run("listen", { JIRA_API_TOKEN: "enabled to" }), said);
    assert.equal(await run("review", {}), "No unverified notification.\n");
    assert.equal(await run("review", { JIRA_API_TOKEN: "unverified" }), said);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  // The last line of a listener.
  for (const [value, line] of [["not in any line", "Chat intake stopped."], ["intake stopped", "Text withheld because it may contain a credential."]]) {
    const { out } = await attempt(SCENES["a message without the line"], "none", "lower", { env: { ...ENV, JIRA_API_TOKEN: value } });
    assert.equal(out.split("\nslack:")[0].endsWith(`\n${line}`), true, out);
  }
});

test("exit: an error of the command line holds no credential", { timeout: 180_000 }, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-errors-"));
  try {
    const file = async (name, text) => {
      await writeFile(path.join(dir, name), typeof text === "string" ? text : JSON.stringify(text));
      return path.join(dir, name);
    };
    const good = { config: await file("chat.json", chat), webhooks: await file("webhooks.json", webhooks), clusters: await file("clusters.json", clusters), state: path.join(dir, "a.json"), cursors: path.join(dir, "b.json"), review: path.join(dir, "c.json"), outbox: path.join(dir, "outbox") };
    const broken = await file("broken.json", `{"${LOWER}": ${UPPER}`);
    const other = await file("other.json", { version: 1, [LOWER]: UPPER, enabled: true, integrations: [{ id: LOWER, provider: UPPER }], slack: { workspaceId: LOWER }, clusters: [{ name: LOWER }] });
    const cases = [["listen", {}, [LOWER]], ["listen", {}, [`--${LOWER}`, UPPER]], [LOWER, {}], ["review", { cursors: broken }], ["review", { review: other }], ["review", { cursors: path.join(dir, `${LOWER}.lock`) }], ["review", { cursors: path.join(dir, LOWER), review: path.join(dir, LOWER) }]];
    for (const name of Object.keys(good)) for (const value of [broken, other, dir, path.join(dir, LOWER, "x.json"), path.join(broken, LOWER, "x.json"), path.join(dir, `${LOWER}.lock`)]) cases.push(["listen", { [name]: value }]);
    // Slack is never reached: without a token of the right shape a complete config stops.
    const env = { ...process.env, ...CREDENTIALS, SLACK_INTAKE_APP_TOKEN: "not-an-app-token-1" };
    delete env.SLACK_TOKEN;
    const results = await all(cases.map(([command, flags, more = []]) => () => new Promise((resolve) => {
      const args = Object.entries({ ...good, ...flags }).flatMap(([name, value]) => [`--${name}`, value]);
      execFile(process.execPath, [path.join(root, "src", "cli.mjs"), "chat-intake", command, ...args, ...more], { cwd: dir, env, timeout: 60_000 }, (error, stdout, stderr) => resolve({ code: error?.code ?? 0, said: stdout + stderr }));
    })), 6);
    for (const [index, { code, said }] of results.entries()) {
      const about = `${JSON.stringify(cases[index]).replaceAll(dir, "")}\n${said}`;
      assert.equal(said.length > 0, true, about);
      if (cases[index][0] !== "review") assert.equal(code === 1 || /^Chat intake is off\. /.test(said), true, about);
      for (const value of BANNED) assert.equal(said.includes(value), false, about);
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("exit: a path or an id of the config with a credential in it stops the start, and the message says which one", async () => {
  const scene = SCENES["Alertmanager, a triage"];
  for (const [place, says] of [
    ["path.outbox", "The path of --outbox"], ["path.state", "The path of --state"], ["path.cursors", "The path of --cursors"], ["path.review", "The path of --review"],
    ["config webhooks.integrations[2].rules[0].namespace", "A cluster or namespace of a rule in the webhook config"],
  ]) {
    const { out } = await attempt(scene, place, "after");
    assert.equal(out.includes(`${says} contains the value of LOCAL_LLM_API_KEY, and chat intake would write or print it. Change one of them.`), true, out);
    assert.equal(out.includes("Connected"), false);
  }
});
