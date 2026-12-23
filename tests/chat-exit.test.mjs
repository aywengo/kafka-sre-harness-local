// What leaves chat intake, whatever field a credential came in with. The test finds the
// fields by itself: every string of every answer of Slack, of a provider and of kubectl,
// every string of the three configs, and every path. One string at a time gets a
// credential in it, the whole path runs, and then no file and no output may hold it. An
// input that is refused or ignored passes. A new field in a fixture is covered at once.
//
// A run needs no server and no process: the answers come from the fixtures in memory. So
// all runs take a few seconds. They are split by what the alert goes through.

import assert from "node:assert/strict";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { runChatIntakeCommand } from "../src/chat-intake.mjs";
import { ENV, fixture, root } from "./fake-chat.mjs";

const json = async (...parts) => JSON.parse(await readFile(path.join(root, ...parts), "utf8"));
const collector = (name) => json("tests", "fixtures", "collector", "kafka.strimzi.io-v1beta2-kafka-3.9.0", `${name}.json`);

// Values of configured credentials that fit into a name, an id and a number, and a
// token that nobody configured.
const LOWER = "zzprivate42";
const UPPER = "A0PRIVATE42";
const DIGITS = "424242";
const TOKEN = "AKIAPRIVATE012345678";
const CREDENTIALS = { ...ENV, LOCAL_LLM_API_KEY: LOWER, JIRA_API_TOKEN: UPPER, SLACK_REFRESH_TOKEN: DIGITS };
const BANNED = [LOWER, UPPER, DIGITS, TOKEN, "SHOULD_NOT_APPEAR"];

const VARIANTS = {
  lower: () => LOWER,
  upper: () => UPPER,
  token: () => TOKEN,
  // The start of a name says which cluster it belongs to.
  after: (text) => `${text}-${LOWER}`,
  // A message id and a time keep their form.
  digits: (text) => (/^\d{10}\.\d{6}$/.test(text) ? `${text.slice(0, -6)}${DIGITS}`
    : /^\d{4}-\d\d-\d\dT[\d:]+(?:\.\d+)?Z$/.test(text) ? text.replace(/(?:\.\d+)?Z$/, `.${DIGITS}Z`)
      : text.includes("000Z") || /\.\d{9}Z/.test(text) ? text.replace(/\.\d+Z/, `.${DIGITS}000Z`) : null),
};

// Give every string of a value to change, with its place.
function walk(value, place, change) {
  if (typeof value === "string") return change(value, place);
  if (Array.isArray(value)) return value.map((item, index) => walk(item, `${place}[${index}]`, change));
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, walk(item, `${place}.${key}`, change)]));
}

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
async function listen(world, { down }) {
  const { scene, change, files, flags, out } = world;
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
    env: CREDENTIALS,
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
          return answer("history", { ok: true, messages: [world.posted], has_more: false, response_metadata: { next_cursor: "" } });
        }
        await world.look();
        if (down) return answer("source down", { error: "demo" }, { status: 503, headers: { "retry-after": "60" } });
        if (at.includes("/grafana/")) return answer("grafana", sources.grafana);
        if (at.endsWith("/api/v2/alerts")) return answer("alertmanager", sources.alertmanager);
        const incident = structuredClone(sources.pagerduty);
        if (scene.resolved) incident.incident.status = "resolved";
        return answer("pagerduty", incident);
      },
      execImpl: async (command, args) => {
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
async function attempt(scene, target, variant, seen) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-exit-"));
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
    }, "path", change);
    configured = changed !== null;
    if (/^path/.test(target) && !path.isAbsolute(flags[target.slice(5)])) flags[target.slice(5)] = path.join(work, flags[target.slice(5)]);
    await Promise.all(settings.map(([name, value]) => writeFile(files[name], JSON.stringify(value))));
    const at = Math.floor(Date.now() / 1000);
    await mkdir(path.dirname(flags.cursors), { recursive: true });
    await writeFile(flags.cursors, JSON.stringify({ version: 1, channels: { [KEY]: { cursor: `${at - 60}.000000`, readAt: new Date().toISOString() } } }));
    Object.assign(flags, { config: files.chat, webhooks: files.webhooks, clusters: files.clusters });
    const world = { scene, change, files, flags, out: [], posted: { ...posted[scene.message], ts: `${at}.000100` } };
    delete world.posted[scene.without];
    const kept = [];
    const look = async () => {
      for (const entry of await readdir(work, { recursive: true, withFileTypes: true })) {
        // The names of these files are the operator's own choice when a path is what changed.
        if (!target.startsWith("path")) kept.push(["a file name", entry.name]);
        // A lock or a temporary file can be gone by now.
        if (entry.isFile()) kept.push([entry.name, await readFile(path.join(entry.parentPath, entry.name), "utf8").catch(() => "")]);
      }
    };
    // What a file holds for a moment counts as well, such as an alert that waits.
    world.look = look;
    await listen(world, { down: scene.down });
    if (scene.down) {
      await look();
      world.shift = 120_000;
      await listen(world, { down: false });
    }
    await runChatIntakeCommand({ positionals: ["review"], flags, stdout: (text) => { world.out.push(text); return true; }, env: {} }).catch((error) => world.out.push(error.message));
    await look();
    kept.push(["output", world.out.join("")]);
    const leaks = [];
    for (const [where, text] of kept) for (const value of BANNED) if (text.includes(value)) leaks.push(`${target} (${variant}): ${value} in ${where}`);
    return { leaks, changed, configured, out: world.out.join(""), kept };
  } finally {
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
    const plain = await attempt(scene, "none", "lower", seen);
    assert.deepEqual(plain.leaks, []);
    // The alert goes all the way when nothing is changed.
    if (scene.message.endsWith("-default")) assert.match(plain.out, /The kafka-sre-alert line is missing/);
    else assert.match(plain.out, scene.resolved ? /\nrecorded / : /\ninvestigated /, plain.out);
    const places = [...seen].filter((place) => !/^(?:config|path)/.test(place));
    const results = await all(places.flatMap((place) => Object.keys(VARIANTS).map((variant) => () => attempt(scene, place, variant))));
    assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
    // Every string was changed, and most changes do not stop the alert.
    assert.equal(places.length > 30, true, String(places.length));
    assert.equal(results.filter((result) => result.changed !== null).length >= places.length * 4, true);
    if (!scene.message.endsWith("-default") && !scene.resolved) assert.equal(results.filter((result) => /\ninvestigated /.test(result.out)).length > places.length, true);
  });
}

test("exit: a credential in any one string of a config or in a path is in no file and no output", { timeout: 180_000 }, async () => {
  const seen = new Set();
  const scenes = [SCENES["Alertmanager, a triage"], SCENES["a source that is down, and a restart when it is back"], SCENES["kubectl gives a partial list"]];
  await attempt(scenes[0], "none", "lower", seen);
  const places = [...seen].filter((place) => /^(?:config|path)/.test(place));
  assert.deepEqual(places.filter((place) => place.startsWith("path")), ["path.state", "path.cursors", "path.review", "path.outbox"]);
  const results = await all(places.flatMap((place) => Object.keys(VARIANTS).flatMap((variant) => scenes.map((scene) => () => attempt(scene, place, variant)))));
  assert.deepEqual([...new Set(results.flatMap((result) => result.leaks))], []);
  assert.equal(results.every((result) => result.configured === (result.changed !== null)), true);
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
