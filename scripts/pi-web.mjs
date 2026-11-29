#!/usr/bin/env node
// The Pi web UI launcher: http://127.0.0.1:7690/ (PI_WEB_PORT), in front of the
// published pi-rpc-web extension, which runs unmodified behind it on a port of
// its own. What this adds to it:
//
// - Every chat runs in this project, with its write gate and skills, and is not
//   saved. pi-rpc-web starts one `pi --mode rpc` per chat, in whatever folder
//   the page names; PI_BIN points it at scripts/pi-web-child.sh instead, which
//   runs `pi --approve --no-session --mode rpc` here, whatever the page asked.
// - It answers only its own page. A request whose Host is not this loopback
//   address, or whose Origin is another site, gets a 403, and that includes the
//   WebSocket the chat runs over, so another web page cannot drive an agent
//   that has a shell. The page cannot be framed by another site either.
//   pi-rpc-web's own port answers only this front: scripts/pi-web-guard.js,
//   loaded into the pi that hosts it, refuses anything without this run's key.
// - The page reads #prefill= (the dashboard's Pi button) into the message box.
//   It only fills the box: nothing is sent until a person presses Enter.
// - It listens on 127.0.0.1 only, and LAN mode is never turned on.
//
// Run by scripts/start.sh, or by hand: node scripts/pi-web.mjs

import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import http from "node:http";
import net from "node:net";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { isSameOriginRequest } from "../src/dashboard.mjs";
import { KEY_HEADER } from "./pi-web-guard.js";

export const PROJECT_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const CHILD_SCRIPT = path.join(PROJECT_DIR, "scripts", "pi-web-child.sh");
export const GUARD_EXTENSION = path.join(PROJECT_DIR, "scripts", "pi-web-guard.js");
// The version this launcher was written against: the prefill script relies on
// its page (the message box is #input). An exact version is not re-checked.
export const PI_RPC_WEB = "npm:pi-rpc-web@0.1.0";
export const DEFAULT_PORT = 7690;
const HOST = "127.0.0.1";
const PREFILL_PATH = "/kafka-sre-prefill.js";
const START_TIMEOUT_MS = 120_000;
// No site may put this page in a frame, where a click could be steered onto Send.
const PAGE_HEADERS = { "x-frame-options": "DENY", "content-security-policy": "frame-ancestors 'none'" };

// Runs in the Pi web page, after the stock page has set up its message box. It
// decodes the fragment the way src/debug.mjs encodes it (base64url, UTF-8),
// takes it out of the address bar, and puts the text in the box. It never sends.
export function prefillFromFragment(win) {
  const match = /^#prefill=([A-Za-z0-9_-]*)$/.exec(String(win.location.hash ?? ""));
  if (!match) return null;
  win.history.replaceState(null, "", `${win.location.pathname}${win.location.search}`);
  let text;
  try {
    const base64 = match[1].replace(/-/g, "+").replace(/_/g, "/");
    const binary = win.atob(base64 + "=".repeat((4 - (base64.length % 4)) % 4));
    text = new win.TextDecoder().decode(Uint8Array.from(binary, (char) => char.charCodeAt(0)));
  } catch {
    return null;
  }
  const box = win.document.getElementById("input");
  if (!box || !text) return null;
  box.value = text;
  // The page's own listener sizes the box and enables Send; pressing it is left to the person.
  box.dispatchEvent(new win.Event("input", { bubbles: true }));
  box.focus();
  return text;
}

export const PREFILL_SCRIPT = `(${prefillFromFragment.toString()})(window);\n`;

// The stock page with the prefill script added after its own, so the message box exists when it runs.
export function injectPrefill(html) {
  const tag = `<script type="module" src="${PREFILL_PATH}"></script>`;
  const at = html.lastIndexOf("</body>");
  return at === -1 ? `${html}${tag}\n` : `${html.slice(0, at)}${tag}\n${html.slice(at)}`;
}

// The page always opens on this project, so the folder it shows is the one the
// chat runs in, and a link without ?cwd= opens a chat instead of a folder picker.
// The fragment (the prefill) is kept by the browser across the redirect.
function projectRedirect(url, project) {
  const keys = [...url.searchParams.keys()];
  if (keys.length === 1 && url.searchParams.get("cwd") === project) return null;
  return `/?${new URLSearchParams({ cwd: project })}`;
}

function plain(res, status, text, headers = {}) {
  res.writeHead(status, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store", ...PAGE_HEADERS, ...headers });
  res.end(`${text}\n`);
}

function fetchUpstream(port, key, pathname) {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: HOST, port, path: pathname, agent: false, headers: { [KEY_HEADER]: key } }, (res) => {
      const chunks = [];
      res.on("data", (chunk) => chunks.push(chunk));
      res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
      res.on("error", reject);
    });
    req.on("error", reject);
  });
}

function proxyRequest(req, res, port, key) {
  const headers = { ...req.headers, [KEY_HEADER]: key };
  const upstream = http.request({ host: HOST, port, method: req.method, path: req.url, headers, agent: false }, (answer) => {
    res.writeHead(answer.statusCode ?? 502, { ...answer.headers, ...PAGE_HEADERS });
    answer.pipe(res);
  });
  upstream.on("error", () => {
    if (!res.headersSent) plain(res, 502, "Pi web is not answering.");
    else res.destroy();
  });
  req.pipe(upstream);
}

// The WebSocket is passed through byte for byte once its upgrade request is allowed.
function proxyUpgrade(req, socket, head, port, key) {
  // http leaves an upgraded socket half open, so a browser that hangs up would
  // leave this connection, and the chat's pi behind it, running.
  socket.allowHalfOpen = false;
  const upstream = net.connect(port, HOST, () => {
    const lines = [`${req.method} ${req.url} HTTP/${req.httpVersion}`];
    for (let i = 0; i < req.rawHeaders.length; i += 2) {
      if (req.rawHeaders[i].toLowerCase() !== KEY_HEADER) lines.push(`${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}`);
    }
    lines.push(`${KEY_HEADER}: ${key}`);
    upstream.write(`${lines.join("\r\n")}\r\n\r\n`);
    if (head?.length) upstream.write(head);
    upstream.pipe(socket);
    // Not passed on: the browser's end. pi-rpc-web stops reading after one, so it would never see the reset below.
    socket.pipe(upstream, { end: false });
  });
  const drop = () => {
    upstream.destroy();
    socket.destroy();
  };
  upstream.on("error", drop);
  socket.on("error", drop);
  // pi-rpc-web gone: the browser gets what is still on its way to it, then the end.
  upstream.on("close", () => {
    socket.end();
    setTimeout(() => socket.destroy(), 1000).unref();
  });
  // The browser gone without a WebSocket close (a closed tab sends one, a lost
  // connection does not): the connection to pi-rpc-web is reset. pi-rpc-web
  // stops a chat's pi when its socket errors or closes, and a plain end would
  // leave it half open with the chat still running.
  socket.on("close", () => {
    if (!upstream.destroyed) upstream.resetAndDestroy();
  });
}

function refuseUpgrade(socket, status) {
  socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}

// The server in front of pi-rpc-web. upstreamPort() is its port, or null while
// it starts; key is what pi-web-guard.js expects on every request to it.
export function createFront({ project = PROJECT_DIR, upstreamPort, key }) {
  const server = http.createServer(async (req, res) => {
    try {
      if (!isSameOriginRequest(req, HOST, server.address().port)) {
        plain(res, 403, "Pi web only answers its own page.");
        return;
      }
      const port = upstreamPort();
      if (!port) {
        plain(res, 503, "Pi web is starting.", { "retry-after": "1" });
        return;
      }
      const url = new URL(req.url || "/", `http://${HOST}`);
      if (req.method === "GET" && url.pathname === PREFILL_PATH) {
        res.writeHead(200, { "content-type": "text/javascript; charset=utf-8", "cache-control": "no-store", ...PAGE_HEADERS });
        res.end(PREFILL_SCRIPT);
        return;
      }
      if ((req.method === "GET" || req.method === "HEAD") && (url.pathname === "/" || url.pathname === "/index.html")) {
        const location = projectRedirect(url, project);
        if (location) {
          res.writeHead(302, { location, "cache-control": "no-store", ...PAGE_HEADERS });
          res.end();
          return;
        }
        const page = await fetchUpstream(port, key, "/index.html");
        if (page.status !== 200) {
          plain(res, 502, `Pi web answered ${page.status} for its page.`);
          return;
        }
        res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", ...PAGE_HEADERS });
        res.end(req.method === "HEAD" ? undefined : injectPrefill(page.body));
        return;
      }
      proxyRequest(req, res, port, key);
    } catch {
      if (!res.headersSent) plain(res, 502, "Pi web is not answering.");
      else res.destroy();
    }
  });
  server.on("upgrade", (req, socket, head) => {
    socket.on("error", () => socket.destroy());
    // A browser always sends Origin on a WebSocket, so one without it is not the page.
    if (req.headers.origin === undefined || !isSameOriginRequest(req, HOST, server.address().port)) {
      refuseUpgrade(socket, "403 Forbidden");
      return;
    }
    const port = upstreamPort();
    if (!port) {
      refuseUpgrade(socket, "503 Service Unavailable");
      return;
    }
    proxyUpgrade(req, socket, head, port, key);
  });
  return server;
}

// pi-rpc-web prints where it listens on stderr: "pi-rpc-web serving at http://127.0.0.1:<port>".
export function upstreamPortFrom(text) {
  const match = /serving at http:\/\/127\.0\.0\.1:(\d+)/.exec(String(text));
  return match ? Number(match[1]) : null;
}

// The pi that hosts pi-rpc-web. It runs no chat of its own, so it loads only
// the guard and that extension (--no-extensions keeps a second, installed copy
// from loading) and none of the project's files. Its chats are the PI_BIN processes.
export function hostArgs() {
  return ["--mode", "rpc", "--no-session", "--no-approve", "--no-extensions", "-e", GUARD_EXTENSION, "-e", PI_RPC_WEB, "--rpc-web"];
}

export function portFrom(value) {
  if (value === undefined || value === "") return DEFAULT_PORT;
  const port = Number(value);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error(`PI_WEB_PORT must be a port number, not ${JSON.stringify(value)}.`);
  return port;
}

export async function main({ env = process.env, pi = "pi" } = {}) {
  const port = portFrom(env.PI_WEB_PORT);
  let upstream = null;
  // Made for this run only, and given only to the host pi, which takes it out of its environment.
  const key = randomBytes(32).toString("hex");
  const front = createFront({ project: PROJECT_DIR, upstreamPort: () => upstream, key });
  await new Promise((resolve, reject) => {
    front.once("error", reject);
    front.listen(port, HOST, resolve);
  }).catch((error) => {
    throw new Error(error?.code === "EADDRINUSE" ? `Port ${port} on ${HOST} is in use. Set PI_WEB_PORT to another port.` : error.message);
  });

  const child = spawn(pi, hostArgs(), {
    cwd: PROJECT_DIR,
    // Port 0: pi-rpc-web picks a free loopback port and says which.
    env: { ...env, PI_WEB_PORT: "0", PI_BIN: CHILD_SCRIPT, KAFKA_SRE_PI_WEB_KEY: key },
    // stdin stays open and unused: the host pi is never given a prompt.
    stdio: ["pipe", "ignore", "pipe"],
  });
  let said = "";
  const timer = setTimeout(() => {
    process.stderr.write(`Pi web: pi-rpc-web did not start within ${START_TIMEOUT_MS / 1000} seconds.\n`);
    child.kill("SIGTERM");
  }, START_TIMEOUT_MS);
  child.stderr.on("data", (chunk) => {
    process.stderr.write(chunk);
    if (upstream) return;
    said = (said + chunk.toString("utf8")).slice(-8192);
    upstream = upstreamPortFrom(said);
    if (upstream) {
      clearTimeout(timer);
      process.stderr.write(`Pi web: http://${HOST}:${port}/ (every chat runs in ${PROJECT_DIR})\n`);
    }
  });

  // Stopping the launcher stops pi, and so every chat it started.
  const stop = () => child.kill("SIGTERM");
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  const finish = () => {
    clearTimeout(timer);
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    front.close();
    front.closeAllConnections();
  };

  return new Promise((resolve) => {
    child.on("error", (error) => {
      finish();
      process.stderr.write(`Pi web: ${pi} could not be started: ${error.message}\n`);
      resolve(1);
    });
    child.on("exit", (code) => {
      finish();
      resolve(upstream ? code ?? 0 : code || 1);
    });
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  main().then(
    (code) => process.exit(code),
    (error) => {
      process.stderr.write(`Pi web: ${error.message}\n`);
      process.exit(1);
    },
  );
}
