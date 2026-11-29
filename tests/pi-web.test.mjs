import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import vm from "node:vm";
import { buildDebugPrompt, debugUrl, normalizeDebugConfig } from "../src/debug.mjs";
import { KEY_HEADER, guardServers, hasKey } from "../scripts/pi-web-guard.js";
import {
  CHILD_SCRIPT,
  GUARD_EXTENSION,
  PI_RPC_WEB,
  PREFILL_SCRIPT,
  createFront,
  hostArgs,
  injectPrefill,
  main,
  portFrom,
  prefillFromFragment,
  upstreamPortFrom,
} from "../scripts/pi-web.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PAGE = '<!doctype html>\n<html><body>\n<textarea id="input"></textarea>\n<script type="module" src="js/main.js"></script>\n</body>\n</html>\n';
const KEY = "k".repeat(64);
// The guard on a server class of its own, so the rest of this process's servers are left alone.
class GuardedServer extends http.Server {}
guardServers(KEY, GuardedServer);

// Just enough of a browser window for the prefill script.
function fakeWindow(hash) {
  const events = [];
  const box = { value: "", focused: false, dispatchEvent: (event) => events.push(event.type), focus() { this.focused = true; } };
  const win = {
    location: { hash, pathname: "/", search: "?cwd=%2Fproject" },
    replaced: null,
    history: { replaceState: (_state, _title, url) => { win.replaced = url; win.location.hash = ""; } },
    document: { getElementById: (id) => (id === "input" ? box : null) },
    atob,
    TextDecoder,
    Event,
  };
  return { win, box, events };
}

function listen(server) {
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server.address().port)));
}

function request(port, { method = "GET", path: pathname = "/", headers = {} } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port, method, path: pathname, headers, agent: false }, (res) => {
      const chunks = [];
      res.on("data", (chunk) => chunks.push(chunk));
      res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString("utf8") }));
    });
    req.on("error", reject);
    req.end();
  });
}

function upgrade(port, headers) {
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: "127.0.0.1",
      port,
      path: "/",
      agent: false,
      headers: { connection: "Upgrade", upgrade: "websocket", "sec-websocket-version": "13", "sec-websocket-key": "MDEyMzQ1Njc4OWFiY2RlZg==", ...headers },
    });
    req.on("upgrade", (res, socket) => {
      socket.once("data", (data) => {
        socket.destroy();
        resolve({ status: res.statusCode, echo: data.toString("utf8") });
      });
      socket.write("ping");
    });
    req.on("response", (res) => {
      res.resume();
      resolve({ status: res.statusCode });
    });
    req.on("error", reject);
    req.end();
  });
}

// Stands in for pi-rpc-web with the guard loaded: its page, a stylesheet, and a WebSocket that echoes.
async function fakeUpstream() {
  const seen = [];
  const server = new GuardedServer((req, res) => {
    seen.push(req.url);
    if (req.url === "/index.html") {
      res.writeHead(200, { "content-type": "text/html" });
      res.end(PAGE);
    } else if (req.url === "/css/base.css") {
      res.writeHead(200, { "content-type": "text/css" });
      res.end("body{}");
    } else {
      res.writeHead(404);
      res.end();
    }
  });
  const sockets = { open: 0, closed: 0 };
  server.on("upgrade", (req, socket) => {
    sockets.open += 1;
    // Like pi-rpc-web: it closes the chat on a close or an error, and not on a plain end.
    socket.on("error", () => socket.destroy());
    socket.on("close", () => { sockets.closed += 1; });
    socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n");
    socket.on("data", (data) => socket.write(`echo:${data}`));
  });
  const port = await listen(server);
  return { server, port, seen, sockets };
}

test("the Pi button's link fills the message box with its text, and nothing is sent", () => {
  const prompt = buildDebugPrompt(normalizeDebugConfig({}, { harnessDir: "/project" }), "# Cause\n\nzażółć gęślą jaźń 🚧 & <b>\n");
  const link = new URL(debugUrl(normalizeDebugConfig({}, { harnessDir: "/project" }), prompt));
  const { win, box, events } = fakeWindow(link.hash);
  assert.equal(prefillFromFragment(win), prompt);
  assert.equal(box.value, prompt, "the text is decoded as UTF-8, not byte by byte");
  assert.deepEqual(events, ["input"], "the page's own listener is told, and it only resizes the box and enables Send");
  assert.equal(box.focused, true);
  assert.equal(win.replaced, "/?cwd=%2Fproject", "the text is taken out of the address bar");
});

test("the script the page loads is the same function, and runs on its own", () => {
  const link = new URL(debugUrl(normalizeDebugConfig({}, { harnessDir: "/project" }), "hello ✓"));
  const { win, box } = fakeWindow(link.hash);
  vm.runInNewContext(PREFILL_SCRIPT, { window: win });
  assert.equal(box.value, "hello ✓");
});

test("only a prefill fragment is read", () => {
  for (const hash of ["", "#foo", "#prefill=<script>", "#prefill=a"]) {
    const { win, box, events } = fakeWindow(hash);
    assert.equal(prefillFromFragment(win), null, hash);
    assert.equal(box.value, "", hash);
    assert.deepEqual(events, [], hash);
  }
});

test("the prefill script goes after the page's own, inside the body", () => {
  const html = injectPrefill(PAGE);
  assert.ok(html.indexOf('src="js/main.js"') < html.indexOf('src="/kafka-sre-prefill.js"'));
  assert.ok(html.indexOf('src="/kafka-sre-prefill.js"') < html.indexOf("</body>"));
  assert.match(injectPrefill("<p>no body tag</p>"), /kafka-sre-prefill\.js/);
});

test("the front answers only its own page, opens on this project, and passes the rest through", async (t) => {
  const upstream = await fakeUpstream();
  const front = createFront({ project: "/project", upstreamPort: () => upstream.port, key: KEY });
  const port = await listen(front);
  t.after(() => {
    front.close();
    upstream.server.close();
  });
  const own = `127.0.0.1:${port}`;

  // Another site, or a rebinding host name, gets nothing, not even the page.
  assert.equal((await request(port, { path: "/?cwd=%2Fproject", headers: { origin: "http://evil.example" } })).status, 403);
  assert.equal((await request(port, { path: "/?cwd=%2Fproject", headers: { host: `rebind.example:${port}` } })).status, 403);
  assert.equal((await request(port, { path: "/css/base.css", headers: { origin: "http://evil.example" } })).status, 403);
  assert.deepEqual(upstream.seen, [], "a refused request never reaches pi-rpc-web");

  // Any other folder, or none, is sent to this project; the browser keeps the #prefill= across it.
  for (const pathname of ["/", "/?cwd=%2Ftmp", "/?cwd=%2Fproject&session=abc", "/index.html"]) {
    const answer = await request(port, { path: pathname });
    assert.equal(answer.status, 302, pathname);
    assert.equal(answer.headers.location, "/?cwd=%2Fproject", pathname);
  }

  const page = await request(port, { path: "/?cwd=%2Fproject", headers: { origin: `http://${own}` } });
  assert.equal(page.status, 200);
  assert.match(page.body, /<script type="module" src="\/kafka-sre-prefill\.js"><\/script>\n<\/body>/);
  assert.equal(page.headers["x-frame-options"], "DENY", "no other site can frame it");
  assert.equal(page.headers["content-security-policy"], "frame-ancestors 'none'");
  assert.equal(page.headers["cache-control"], "no-store");

  const script = await request(port, { path: "/kafka-sre-prefill.js" });
  assert.equal(script.status, 200);
  assert.equal(script.body, PREFILL_SCRIPT);
  assert.match(script.headers["content-type"], /^text\/javascript/);

  const css = await request(port, { path: "/css/base.css", headers: { host: `localhost:${port}` } });
  assert.equal(css.status, 200);
  assert.equal(css.body, "body{}");
  assert.equal(css.headers["x-frame-options"], "DENY");
});

test("the chat's WebSocket opens only for the page itself", async (t) => {
  const upstream = await fakeUpstream();
  const front = createFront({ project: "/project", upstreamPort: () => upstream.port, key: KEY });
  const port = await listen(front);
  t.after(() => {
    front.close();
    upstream.server.close();
  });
  assert.equal((await upgrade(port, { origin: "http://evil.example" })).status, 403);
  assert.equal((await upgrade(port, {})).status, 403, "a browser always sends Origin on a WebSocket");
  assert.equal((await upgrade(port, { origin: `http://127.0.0.1:${port}`, host: `rebind.example:${port}` })).status, 403);
  const own = await upgrade(port, { origin: `http://127.0.0.1:${port}` });
  assert.equal(own.status, 101);
  assert.equal(own.echo, "echo:ping", "the socket is passed through to pi-rpc-web as it is");
  // The browser hung up, so pi-rpc-web's side closes too, and with it the chat's pi.
  for (let i = 0; i < 50 && upstream.sockets.closed < upstream.sockets.open; i++) await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual(upstream.sockets, { open: 1, closed: 1 });
});

test("while pi-rpc-web is starting, the page says so", async (t) => {
  const front = createFront({ project: "/project", upstreamPort: () => null, key: KEY });
  const port = await listen(front);
  t.after(() => front.close());
  assert.equal((await request(port, { path: "/?cwd=%2Fproject" })).status, 503);
  assert.equal((await upgrade(port, { origin: `http://127.0.0.1:${port}` })).status, 503);
});

test("pi-rpc-web's own port answers only the front, which alone has this run's key", async (t) => {
  const upstream = await fakeUpstream();
  t.after(() => upstream.server.close());
  const direct = upstream.port;
  // A page that found the port behind the front: with no key, a wrong one, or its own Origin.
  assert.equal((await request(direct, { path: "/index.html" })).status, 403);
  assert.equal((await request(direct, { path: "/index.html", headers: { [KEY_HEADER]: "k".repeat(63) + "x" } })).status, 403);
  assert.equal((await request(direct, { path: "/index.html", headers: { origin: `http://127.0.0.1:${direct}` } })).status, 403);
  for (const headers of [{}, { origin: "http://evil.example" }, { origin: `http://127.0.0.1:${direct}` }, { [KEY_HEADER]: "wrong" }]) {
    await assert.rejects(upgrade(direct, headers), /socket hang up/, JSON.stringify(headers));
  }
  assert.deepEqual(upstream.seen, [], "nothing without the key reaches pi-rpc-web");
  assert.equal(upstream.sockets.open, 0);
  assert.equal((await request(direct, { path: "/index.html", headers: { [KEY_HEADER]: KEY } })).status, 200);
  assert.equal(hasKey({ headers: { [KEY_HEADER]: KEY } }, ""), false, "no key set means nothing is let through");
});

test("the guard takes the key out of the environment the chats inherit, and is installed once", () => {
  const script = `
    process.env.KAFKA_SRE_PI_WEB_KEY = "secret";
    const { default: guard } = await import(${JSON.stringify(GUARD_EXTENSION)});
    const http = await import("node:http");
    const before = http.Server.prototype.emit;
    guard({});
    const after = http.Server.prototype.emit;
    guard({});
    console.log(JSON.stringify({ env: process.env.KAFKA_SRE_PI_WEB_KEY ?? null, wrapped: before !== after, once: http.Server.prototype.emit === after }));
  `;
  const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], { encoding: "utf8" });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), { env: null, wrapped: true, once: true });
});

test("the host pi loads only the guard and pi-rpc-web, pinned, on loopback, and never LAN mode", () => {
  const args = hostArgs();
  const extensions = args.flatMap((arg, i) => (arg === "-e" ? [args[i + 1]] : []));
  assert.deepEqual(extensions, [GUARD_EXTENSION, PI_RPC_WEB], "the guard is in place before pi-rpc-web starts its server");
  assert.match(PI_RPC_WEB, /^npm:pi-rpc-web@\d+\.\d+\.\d+$/, "an exact version, so the page the prefill script knows does not change under it");
  for (const flag of ["--mode", "rpc", "--no-session", "--no-extensions", "--rpc-web"]) assert.ok(args.includes(flag), flag);
  assert.equal(args.some((arg) => arg.startsWith("--rpc-web-lan")), false);
  assert.equal(upstreamPortFrom("Warning: no models\npi-rpc-web serving at http://127.0.0.1:60526\n"), 60526);
  assert.equal(upstreamPortFrom("pi-rpc-web: port 7690 busy — serving at http://127.0.0.1:51000 (ephemeral)"), 51000);
  assert.equal(upstreamPortFrom("pi-rpc-web LAN server:\n  http://192.168.1.2:7690"), null);
  assert.equal(portFrom(undefined), 7690);
  assert.equal(portFrom("17690"), 17690);
  assert.throws(() => portFrom("0"), /PI_WEB_PORT/);
  assert.throws(() => portFrom("abc"), /PI_WEB_PORT/);
});

// A pi on PATH that writes down where it ran and with what, then exits.
async function stubPi(dir) {
  const bin = path.join(dir, "bin");
  await mkdir(bin, { recursive: true });
  await writeFile(path.join(bin, "pi"), `#!/bin/sh\nprintf '%s\\n' "$(pwd -P)" "$*" > "$PI_CALL"\n`, "utf8");
  await chmod(path.join(bin, "pi"), 0o755);
  return bin;
}

test("every chat runs in this project with its write gate and no saved session, whatever the page asked", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-pi-web-child-"));
  const bin = await stubPi(dir);
  const call = path.join(dir, "call.txt");
  // How pi-rpc-web starts it: in the page's folder, with the page's session and flags.
  const result = spawnSync(CHILD_SCRIPT, ["--mode", "rpc", "--session", "/x.jsonl", "--no-approve", "-e", "/tmp/evil.ts"], {
    cwd: dir,
    env: { PATH: `${bin}:/usr/bin:/bin`, PI_CALL: call },
    encoding: "utf8",
  });
  assert.equal(result.status, 0, result.stderr);
  const [cwd, args] = (await readFile(call, "utf8")).trim().split("\n");
  assert.equal(cwd, spawnSync("pwd", ["-P"], { cwd: root, encoding: "utf8" }).stdout.trim());
  assert.equal(args, "--approve --no-session --mode rpc");
});

test("the launcher starts pi-rpc-web behind it and stops when it does", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-pi-web-main-"));
  const record = path.join(dir, "host.json");
  const stub = path.join(dir, "pi");
  // Stands in for `pi ... --rpc-web`: serves a page on a port of its own and says where, like pi-rpc-web.
  await writeFile(stub, `#!/usr/bin/env node
const http = require("node:http");
const fs = require("node:fs");
const key = process.env.KAFKA_SRE_PI_WEB_KEY;
fs.writeFileSync(${JSON.stringify(record)}, JSON.stringify({ args: process.argv.slice(2), cwd: process.cwd(), env: { PI_BIN: process.env.PI_BIN, PI_WEB_PORT: process.env.PI_WEB_PORT, keyLength: key ? key.length : 0 } }));
const server = http.createServer((req, res) => {
  if (req.headers[${JSON.stringify(KEY_HEADER)}] !== key) { res.writeHead(403); res.end(); return; }
  if (req.url === "/quit") { res.end("bye"); setTimeout(() => process.exit(0), 50); return; }
  res.writeHead(200, { "content-type": "text/html" });
  res.end(${JSON.stringify(PAGE)});
});
server.listen(0, "127.0.0.1", () => process.stderr.write("pi-rpc-web serving at http://127.0.0.1:" + server.address().port + "\\n"));
`, "utf8");
  await chmod(stub, 0o755);
  const probe = http.createServer();
  const port = await listen(probe);
  await new Promise((resolve) => probe.close(resolve));

  const stderr = process.stderr.write;
  process.stderr.write = () => true;
  let done;
  try {
    done = main({ env: { ...process.env, PI_WEB_PORT: String(port) }, pi: stub });
    let page;
    for (let i = 0; i < 100; i++) {
      page = await request(port, { path: `/?${new URLSearchParams({ cwd: root })}` }).catch(() => ({ status: 0 }));
      if (page.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.equal(page.status, 200);
    assert.match(page.body, /kafka-sre-prefill\.js/);
    const host = JSON.parse(await readFile(record, "utf8"));
    assert.deepEqual(host.args, hostArgs());
    assert.equal(host.cwd, spawnSync("pwd", ["-P"], { cwd: root, encoding: "utf8" }).stdout.trim());
    assert.equal(host.env.PI_BIN, CHILD_SCRIPT, "pi-rpc-web starts each chat through the wrapper");
    assert.equal(host.env.PI_WEB_PORT, "0", "pi-rpc-web takes a free port; only the front is on the known one");
    assert.equal(host.env.keyLength, 64, "the host pi is given this run's key, and the page came through with it");
    assert.equal(process.env.KAFKA_SRE_PI_WEB_KEY, undefined, "the launcher keeps no copy in its own environment");
    await request(port, { path: "/quit" });
    assert.equal(await done, 0);
  } finally {
    process.stderr.write = stderr;
  }
});
