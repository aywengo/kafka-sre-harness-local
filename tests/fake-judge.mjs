// A stand-in for the risk judge's model endpoint, shared by the tests that run
// the pinned service with its judge switched on. A helper, not a test. There is
// no model behind it: it records every request and answers as scripted.

import { createServer } from "node:http";

export const RUBRIC_IDS = ["missing-caveats", "ambiguous-blast-radius", "contradicts-telemetry", "missing-rollback", "scope-exceeds-request"];

export function verdictContent(verdict, concerns = [], rationale = "Looks fine to this reviewer.") {
  return JSON.stringify({
    verdict,
    rationale,
    checklist: RUBRIC_IDS.map((id) => ({ id, status: concerns.includes(id) ? "concern" : "ok" })),
  });
}

// A tiny OpenAI-compatible endpoint on 127.0.0.1 that records every request and
// answers as scripted. There is no model behind it.
export async function startFakeJudge() {
  const requests = [];
  let mode = { kind: "content", content: verdictContent("pass") };
  const server = createServer((req, res) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let json = null;
      try { json = JSON.parse(raw); } catch { json = null; }
      requests.push({ method: req.method, url: req.url, headers: req.headers, raw, json });
      if (mode.kind === "hang") return;
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "x", object: "chat.completion", choices: [{ index: 0, message: { role: "assistant", content: mode.content }, finish_reason: "stop" }] }));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;
  return {
    port,
    url: `http://127.0.0.1:${port}/v1`,
    requests,
    reply(content) { mode = { kind: "content", content }; },
    hang() { mode = { kind: "hang" }; },
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}
