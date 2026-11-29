// A Pi extension that scripts/pi-web.mjs loads into the pi hosting pi-rpc-web,
// and nowhere else. pi-rpc-web listens on a loopback port of its own and checks
// neither Host nor Origin, so a web page that found that port could skip the
// launcher's checks and open a chat directly. This makes every HTTP request
// and WebSocket upgrade in that pi carry the key the launcher made for this run
// (in KAFKA_SRE_PI_WEB_KEY), which only the launcher's front adds. Anything
// else gets a 403, or a closed socket. pi-rpc-web's own files are unchanged.
//
// The host pi runs no chat and no other server (it is started with
// --no-extensions), so the guard covers every HTTP server in it.

import { timingSafeEqual } from "node:crypto";
import http from "node:http";

export const KEY_HEADER = "x-kafka-sre-pi-web-key";

export function hasKey(req, key) {
  const given = req?.headers?.[KEY_HEADER];
  if (typeof given !== "string" || !key) return false;
  const a = Buffer.from(given);
  const b = Buffer.from(key);
  return a.length === b.length && timingSafeEqual(a, b);
}

// Wraps http.Server's emit so a request or upgrade without the key never reaches a listener.
export function guardServers(key, Server = http.Server) {
  const emit = Server.prototype.emit;
  Server.prototype.emit = function guardedEmit(event, ...args) {
    if (event === "request" && !hasKey(args[0], key)) {
      const res = args[1];
      res.writeHead(403, { "content-type": "text/plain; charset=utf-8", connection: "close" });
      res.end("Pi web only answers its own page.\n");
      return true;
    }
    if (event === "upgrade" && !hasKey(args[0], key)) {
      args[1].destroy();
      return true;
    }
    return emit.call(this, event, ...args);
  };
  return () => {
    Server.prototype.emit = emit;
  };
}

// Once per process, even if pi loads the extension again (a reload would find the key already gone).
const INSTALLED = Symbol.for("kafka-sre.pi-web-guard");

export default function piWebGuard() {
  if (globalThis[INSTALLED]) return;
  globalThis[INSTALLED] = true;
  const key = process.env.KAFKA_SRE_PI_WEB_KEY ?? "";
  // The chats pi-rpc-web starts inherit this process's environment, and have a shell: the key is not theirs.
  delete process.env.KAFKA_SRE_PI_WEB_KEY;
  if (!key) process.stderr.write("pi-web-guard: KAFKA_SRE_PI_WEB_KEY is not set, so every request is refused.\n");
  guardServers(key);
}
