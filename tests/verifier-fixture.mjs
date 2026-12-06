// A stand-in for the loopback verifier. One scripted reply is served on every
// route, with the tool name and gate taken from the request so the envelope
// still validates. It never copies the request into the response.

import { createServer } from "node:http";
import { passEnvelope } from "../src/verifier.mjs";

const TOOLS = ["check_action", "plan_diagnostics", "check_config", "check_manifest", "check_command"];

function scripted(tool, gate, script) {
  if (script.kind === "malformed") return { nope: true };
  const body = passEnvelope(tool, gate);
  if (script.kind === "version") {
    body.ontology = { ...body.ontology, version: "0.2.0" };
    body.result.contract_version = "0.2.0";
    return body;
  }
  if (script.kind === "digest") {
    const digest = `sha256:${"0".repeat(64)}`;
    body.ontology = { ...body.ontology, bundle_digest: digest };
    body.result.bundle_digest = digest;
    return body;
  }
  if (script.kind === "authority") {
    body.grants_write_authority = true;
    return body;
  }
  body.result.verdict = script.verdict;
  body.result.deterministic_verdict = script.verdict;
  body.result.claim_status = script.claim ?? "observed";
  body.result.quarantined = false;
  body.result.violations = script.violations;
  delete body.result.failure_mode;
  // passEnvelope's details is {}. findings go there, as the live service does.
  if (Array.isArray(script.findings)) body.details = { findings: script.findings };
  return body;
}

export async function startFixture(script = { kind: "pass" }) {
  const requests = [];
  const server = createServer((req, res) => {
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body = {};
      try {
        body = raw ? JSON.parse(raw) : {};
      } catch {
        body = {};
      }
      requests.push({ url: req.url, body });
      // script.sequence: request i (0-based, counted across every route) uses
      // sequence[min(i, length - 1)]. A script in it may hang.
      const current = Array.isArray(script.sequence) && script.sequence.length
        ? script.sequence[Math.min(requests.length - 1, script.sequence.length - 1)]
        : script;
      if (current.hang) return;
      const name = String(req.url.split("?")[0]).replace("/v1/", "").replaceAll("-", "_");
      const tool = TOOLS.includes(name) ? name : "check_command";
      const gate = tool === "plan_diagnostics" ? "proposal" : (body.gate_context === "proposal" ? "proposal" : "tool-execution");
      const chosen = current.only && current.only !== tool ? { kind: "pass" } : current;
      const payload = chosen.kind === "pass" || !chosen.kind ? passEnvelope(tool, gate) : scripted(tool, gate, chosen);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(payload));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    requests,
    close() {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}
