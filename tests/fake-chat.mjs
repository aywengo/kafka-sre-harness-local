// A stand-in for Slack and for the three provider APIs, on 127.0.0.1 only. The
// tests use it, and a person can run the whole path with it:
//
//   node tests/fake-chat.mjs
//
// That starts the real `chat-intake listen` against these servers, with a stub
// kubectl, posts a set of fixtures, prints what the listener said, and removes
// its temporary folder. No Slack workspace, provider account or cluster is used.

import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

// The listener connects with the WebSocket of the runtime. Node 20 has none, so what
// needs a connection is skipped there, with this reason. False where there is one.
export const NO_WEBSOCKET = typeof globalThis.WebSocket === "function" ? false : "needs the WebSocket built into Node 22";
export const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const WORKSPACE = "T0EXAMPLE1";
export const CHANNEL = "C0EXAMPLE1";
const CHANNELS = [CHANNEL, "C0EXAMPLE2"];
export const APP_TOKEN = "xapp-1-A0INTAKE01-SHOULD_NOT_APPEAR-app";
export const BOT_TOKEN = "xoxb-000-SHOULD_NOT_APPEAR-bot";
export const TICKET = "SHOULD_NOT_APPEAR-ticket";
export const ENV = {
  SLACK_INTAKE_APP_TOKEN: APP_TOKEN,
  SLACK_INTAKE_BOT_TOKEN: BOT_TOKEN,
  GRAFANA_READ_TOKEN: "glsa_SHOULD_NOT_APPEAR_grafana",
  PAGERDUTY_READ_KEY: "SHOULD_NOT_APPEAR-pagerduty",
};

export async function fixture(name) {
  return JSON.parse(await readFile(path.join(root, "fixtures", "chat", `${name}.json`), "utf8"));
}

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve(server.address().port));
  });
}

function close(server) {
  server.closeAllConnections();
  return new Promise((resolve) => server.close(resolve));
}

// RFC 6455, only what one text conversation needs.
function encodeFrame(text, opcode = 1) {
  const body = Buffer.from(text);
  let head;
  if (body.length < 126) head = Buffer.from([0x80 | opcode, body.length]);
  else if (body.length < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | opcode;
    head[1] = 126;
    head.writeUInt16BE(body.length, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | opcode;
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(body.length), 2);
  }
  return Buffer.concat([head, body]);
}

function readFrames(socket, onText) {
  let buffer = Buffer.alloc(0);
  socket.on("data", (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 6) {
      const opcode = buffer[0] & 0x0f;
      let length = buffer[1] & 0x7f;
      let at = 2;
      if (length === 126) {
        if (buffer.length < 8) return;
        length = buffer.readUInt16BE(2);
        at = 4;
      }
      if (buffer.length < at + 4 + length) return;
      const mask = buffer.subarray(at, at + 4);
      const body = Buffer.from(buffer.subarray(at + 4, at + 4 + length));
      for (let i = 0; i < body.length; i += 1) body[i] ^= mask[i % 4];
      buffer = buffer.subarray(at + 4 + length);
      if (opcode === 8) socket.end(encodeFrame("", 8));
      else if (opcode === 1) onText(body.toString("utf8"));
    }
  });
}

export async function startFakeSlack() {
  const slack = {
    team: WORKSPACE,
    channels: CHANNELS,
    scopes: "channels:history",
    pageSize: 200,
    messages: [],
    calls: [],
    acks: [],
    sockets: new Set(),
    hellos: 0,
    // Method name to a list of answers used once each, before the normal one.
    plan: {},
  };
  let last = 0n;
  let envelopes = 0;
  const server = http.createServer((request, response) => {
    const url = new URL(request.url, "http://127.0.0.1");
    const method = url.pathname.replace("/api/", "");
    const token = request.headers.authorization ?? "";
    slack.calls.push({ method, verb: request.method, token, params: Object.fromEntries(url.searchParams) });
    const send = (body, status = 200, headers = {}) => {
      response.writeHead(status, { "content-type": "application/json", ...headers });
      response.end(typeof body === "string" ? body : JSON.stringify(body));
    };
    const planned = slack.plan[method]?.shift();
    if (planned) return send(planned.body ?? { ok: false, error: "internal_error" }, planned.status ?? 200, planned.headers);
    const wanted = method === "apps.connections.open" ? APP_TOKEN : BOT_TOKEN;
    if (token !== `Bearer ${wanted}`) return send({ ok: false, error: "invalid_auth" });
    if (method === "auth.test") {
      return send({ ok: true, team_id: slack.team, user_id: "U0INTAKE01", bot_id: "B0INTAKE01" }, 200, slack.scopes === null ? {} : { "x-oauth-scopes": slack.scopes });
    }
    if (method === "apps.connections.open") return send({ ok: true, url: `ws://127.0.0.1:${slack.port}/link/?ticket=${TICKET}` });
    if (method === "conversations.history") {
      const channel = url.searchParams.get("channel");
      if (!slack.channels.includes(channel)) return send({ ok: false, error: "channel_not_found" });
      const latest = url.searchParams.get("latest") ?? "9";
      const inclusive = url.searchParams.get("inclusive") === "true";
      const oldest = url.searchParams.get("oldest") ?? "0";
      const size = Math.min(Number(url.searchParams.get("limit") ?? 100), slack.pageSize);
      const from = Number(url.searchParams.get("cursor") || 0);
      const found = slack.messages.filter((message) => (message.channel ?? CHANNEL) === channel
        && (inclusive ? message.ts >= oldest && message.ts <= latest : message.ts > oldest && message.ts < latest)).sort((a, b) => (a.ts < b.ts ? 1 : -1));
      const more = found.length > from + size;
      return send({ ok: true, messages: found.slice(from, from + size), has_more: more, response_metadata: { next_cursor: more ? String(from + size) : "" } });
    }
    return send({ ok: false, error: "unknown_method" });
  });
  server.on("upgrade", (request, socket) => {
    const accept = createHash("sha1").update(`${request.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest("base64");
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
    slack.sockets.add(socket);
    socket.on("close", () => slack.sockets.delete(socket));
    socket.on("error", () => slack.sockets.delete(socket));
    readFrames(socket, (text) => slack.acks.push(JSON.parse(text).envelope_id));
    slack.hellos += 1;
    socket.write(encodeFrame(JSON.stringify({ type: "hello", num_connections: 1, connection_info: { app_id: "A0INTAKE01" }, debug_info: { approximate_connection_time: 18060 } })));
  });
  slack.port = await listen(server);
  slack.url = `http://127.0.0.1:${slack.port}/api`;
  slack.nextTs = () => {
    const now = BigInt(Date.now()) * 1000n;
    last = now > last ? now : last + 1n;
    const text = String(last).padStart(16, "0");
    return `${text.slice(0, -6)}.${text.slice(-6)}`;
  };
  slack.frame = (frame) => {
    for (const socket of slack.sockets) socket.write(encodeFrame(JSON.stringify(frame)));
  };
  slack.announce = (event, extra = {}) => {
    envelopes += 1;
    const id = `envelope-${envelopes}`;
    slack.frame({ type: "events_api", envelope_id: id, accepts_response_payload: false, payload: { type: "event_callback", team_id: slack.team, api_app_id: "A0INTAKE01", event: { channel: CHANNEL, ...event }, ...extra } });
    return id;
  };
  // A message goes into the history, and the socket says so unless told not to.
  slack.post = (message, { announce = true } = {}) => {
    const posted = { ...message, ts: message.ts ?? slack.nextTs() };
    slack.messages.push(posted);
    if (announce) slack.announce(posted);
    return posted.ts;
  };
  slack.drop = () => {
    for (const socket of slack.sockets) socket.destroy();
  };
  slack.close = async () => {
    slack.drop();
    await close(server);
  };
  return slack;
}

export async function startFakeProviders() {
  const providers = {
    alertmanager: await fixture("source-alertmanager"),
    grafana: await fixture("source-grafana"),
    incidents: new Map([["QDEMO123", (await fixture("source-pagerduty")).incident]]),
    calls: [],
    // Answers used once each, before the normal one. always is used every time.
    plan: [],
    always: null,
    // The start of a path, and the answer it gives every time.
    fail: {},
  };
  const server = http.createServer(async (request, response) => {
    providers.calls.push({ verb: request.method, url: request.url, token: request.headers.authorization ?? "" });
    const send = (body, status = 200, headers = {}) => {
      response.writeHead(status, { "content-type": "application/json", ...headers });
      response.end(typeof body === "string" ? body : JSON.stringify(body));
    };
    const planned = providers.plan.shift() ?? providers.always
      ?? Object.entries(providers.fail).find(([start]) => request.url.startsWith(start))?.[1];
    if (planned?.wait) await planned.wait;
    if (planned && !planned.wait) return send(planned.body ?? {}, planned.status ?? 200, planned.headers);
    if (request.url === "/am/api/v2/alerts") return send(providers.alertmanager);
    if (request.url === "/grafana/api/alertmanager/grafana/api/v2/alerts") {
      return request.headers.authorization === `Bearer ${ENV.GRAFANA_READ_TOKEN}` ? send(providers.grafana) : send({}, 401);
    }
    const incident = providers.incidents.get(/^\/pd\/incidents\/([^/?]+)$/.exec(request.url)?.[1]);
    if (incident) return request.headers.authorization === `Token token=${ENV.PAGERDUTY_READ_KEY}` ? send({ incident }) : send({}, 401);
    return send({ error: "not found" }, 404);
  });
  const port = await listen(server);
  providers.url = `http://127.0.0.1:${port}`;
  providers.close = () => close(server);
  return providers;
}

// The example configs, turned on and pointed at the two servers.
export async function writeConfigs(dir, slack, providers, change = {}) {
  const read = async (name) => JSON.parse(await readFile(path.join(root, "config", name), "utf8"));
  const chat = await read("chat-intake.example.json");
  chat.enabled = true;
  chat.sources[0].baseUrl = `${providers.url}/am`;
  chat.sources[1].baseUrl = `${providers.url}/grafana`;
  chat.sources[2].baseUrl = `${providers.url}/pd`;
  chat.slack.loopbackApiUrl = slack.url;
  change.chat?.(chat);
  const webhooks = await read("webhooks.example.json");
  change.webhooks?.(webhooks);
  const files = {
    config: path.join(dir, "chat-intake.json"),
    webhooks: path.join(dir, "webhooks-config.json"),
    clusters: path.join(root, "config", "clusters.example.json"),
    state: path.join(dir, "state", "webhooks.json"),
    cursors: path.join(dir, "state", "chat-intake.json"),
    review: path.join(dir, "state", "chat-review.json"),
    outbox: path.join(dir, "outbox"),
  };
  await writeFile(files.config, JSON.stringify(chat));
  await writeFile(files.webhooks, JSON.stringify(webhooks));
  return files;
}

// A kubectl that answers the three reads of a triage and logs every call.
export async function writeStubKubectl(dir, { delayMs = 0 } = {}) {
  const bin = path.join(dir, "bin");
  const log = path.join(dir, "kubectl.log");
  await mkdir(bin, { recursive: true });
  await writeFile(log, "");
  const file = path.join(bin, "kubectl");
  await writeFile(file, `#!${process.execPath}
const { appendFileSync } = require("node:fs");
const args = process.argv.slice(2);
appendFileSync(${JSON.stringify(log)}, args.join(" ") + "\\n");
const pod = { metadata: { name: "demo-broker-0" }, status: { phase: "Running", containerStatuses: [{ name: "kafka", ready: true, restartCount: 0 }] } };
const kafka = { metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } };
const items = args.includes("pods") ? [pod] : args.includes("kafka") && !args.includes("events") ? [kafka] : [];
setTimeout(() => console.log(JSON.stringify({ items })), ${delayMs});
`);
  await chmod(file, 0o755);
  return { bin, log, calls: async () => (await readFile(log, "utf8")).split("\n").filter(Boolean) };
}

export function flagsOf(files) {
  return Object.entries(files).flatMap(([name, value]) => [`--${name}`, value]);
}

export function startCli(args, { bin, env = {} }) {
  const childEnv = { ...process.env, ...ENV, ...env, PATH: `${bin}${path.delimiter}${process.env.PATH ?? ""}` };
  delete childEnv.SLACK_TOKEN;
  const child = spawn(process.execPath, [path.join(root, "src", "cli.mjs"), ...args], { cwd: root, env: childEnv, stdio: ["ignore", "pipe", "pipe"] });
  const run = { child, output: "" };
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding("utf8");
    stream.on("data", (text) => { run.output += text; });
  }
  run.done = new Promise((resolve) => child.on("close", (code, signal) => resolve({ code, signal })));
  return run;
}

export async function until(check, label, timeoutMs = 20_000) {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error(`Timed out: ${typeof label === "function" ? label() : label}`);
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
}

async function rehearse() {
  if (NO_WEBSOCKET) {
    process.stderr.write("The rehearsal needs Node 22 or later, for the built-in WebSocket.\n");
    process.exitCode = 1;
    return;
  }
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-chat-rehearsal-"));
  const slack = await startFakeSlack();
  const providers = await startFakeProviders();
  let listener;
  try {
    const kubectl = await writeStubKubectl(dir);
    const files = await writeConfigs(dir, slack, providers);
    listener = startCli(["chat-intake", "listen", ...flagsOf(files)], kubectl);
    await until(() => listener.output.includes("Connected to Slack."), () => listener.output);
    const steps = ["alertmanager-line", "alertmanager-line", "grafana-line", "pagerduty-triggered", "alertmanager-default", "human-lookalike", "forwarded", "instructions"];
    for (const name of steps) {
      const ts = slack.post(await fixture(name));
      await until(() => listener.output.includes(`${ts}:`), () => `${name}\n${listener.output}`);
      process.stdout.write(`posted ${name} as ${ts}\n`);
    }
    providers.incidents.get("QDEMO123").status = "resolved";
    const ts = slack.post(await fixture("pagerduty-resolved"));
    await until(() => listener.output.includes(`${ts}:`), () => listener.output);
    process.stdout.write(`posted pagerduty-resolved as ${ts}\n`);
    listener.child.kill("SIGTERM");
    const ended = await listener.done;
    const reads = await kubectl.calls();
    const reports = (await readdir(path.join(files.outbox, "webhooks"))).filter((name) => name.endsWith(".md"));
    const kept = await Promise.all([files.state, files.cursors, files.review].map((file) => readFile(file, "utf8")));
    const leaked = [listener.output, ...kept].some((text) => text.includes("SHOULD_NOT_APPEAR"));
    process.stdout.write(`\n${listener.output}\nexit ${ended.code}, ${reports.length} reports, ${reads.length} kubectl reads, secrets in output or state: ${leaked ? "yes" : "no"}\n`);
    const unverified = listener.output.split("\nunverified ").length - 1;
    if (ended.code !== 0 || reports.length !== 3 || reads.length !== 9 || leaked || unverified !== 4) process.exitCode = 1;
  } finally {
    listener?.child.kill("SIGKILL");
    await slack.close();
    await providers.close();
    await rm(dir, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await rehearse();
