// A stand-in for the loopback verifier. One scripted reply is served on every
// route, with the tool name and gate taken from the request so the envelope
// still validates. It never copies the request into the response.

import { createServer } from "node:http";
import { passEnvelope } from "../src/verifier.mjs";

const LOOKUPS = ["lookup_fact_frames", "lookup_kb"];
const TOOLS = ["check_action", "plan_diagnostics", "check_config", "check_manifest", "check_command", ...LOOKUPS];

// The shape the pinned service answers a lookup with: details.kb, a page of
// records, and the match counts.
export function lookupRecord(overrides = {}) {
  return {
    component: null,
    conditions: [],
    id: "overlay:broker-disk-low.md#1",
    kind: "note",
    match: "lexical",
    provenance: "org-overlay",
    rank: 1,
    required_collectors: [],
    source: { lines: [1, 5], path: "broker-disk-low.md", upstream: [] },
    text: "A broker's disk is low, or will be soon.",
    text_truncated: false,
    title: "A broker's disk is low, or will be soon",
    version: null,
    ...overrides,
  };
}

export function lookupDetails(records = [lookupRecord()]) {
  return {
    kb: {
      bundle: null,
      overlay: { digest: "a".repeat(64), files: 1, records: records.length, refused: { entry: 0, malformed: 0, secret_shaped: 0 } },
    },
    matches_by_provenance: { "org-overlay": records.length, "public-pinned": 0 },
    records,
    total_matches: records.length,
    truncated: false,
  };
}

// A plan_diagnostics pass: the shape of the service's details.plan.
export function planScript(collectors = ["ksre:collector/inspect-isr-status"], rootCauses = ["ksre:state/isr-shrink"]) {
  return {
    kind: "plan",
    verdict: "pass",
    claim: "cited",
    violations: [],
    details: {
      plan: {
        symptom_id: "ksre:symptom/under-replicated-partitions",
        collectors: collectors.map((id) => ({ id, read_only: true })),
        premature_actions_to_avoid: [],
        steps: [],
        upstream_states: [],
        candidate_root_causes: rootCauses,
      },
    },
  };
}

function scripted(tool, gate, script) {
  if (script.kind === "malformed") return { nope: true };
  const body = passEnvelope(tool, gate);
  if (script.kind === "nohit") {
    const rule = script.rule ?? "verifier:rule/kb-no-match";
    body.result.verdict = "repair";
    body.result.deterministic_verdict = "repair";
    body.result.claim_status = "unverified";
    body.result.violations = [{
      code: "ksre:violation-category/missing-precondition",
      category: "ksre:violation-category/missing-precondition",
      rule,
      message: rule.endsWith("kb-not-loaded") ? "No knowledge base is loaded in this service." : "No record of the loaded knowledge base matches the request.",
    }];
    body.details = lookupDetails([]);
    return body;
  }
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
  if (script.details !== undefined) body.details = script.details;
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
      const picked = Array.isArray(script.sequence) && script.sequence.length
        ? script.sequence[Math.min(requests.length - 1, script.sequence.length - 1)]
        : script;
      const name = String(req.url.split("?")[0]).replace("/v1/", "").replaceAll("-", "_");
      const tool = TOOLS.includes(name) ? name : "check_command";
      // script.byTool: { <tool>: <script> } answers each tool its own way.
      // A tool it does not name gets a plain pass.
      const current = picked.byTool ? (picked.byTool[tool] ?? { kind: "pass" }) : picked;
      if (current.hang) return;
      const lookup = LOOKUPS.includes(tool);
      const gate = tool === "plan_diagnostics" || lookup ? "proposal" : (body.gate_context === "proposal" ? "proposal" : "tool-execution");
      const chosen = current.only && current.only !== tool ? { kind: "pass" } : current;
      let payload = chosen.kind === "pass" || !chosen.kind ? passEnvelope(tool, gate) : scripted(tool, gate, chosen);
      // A plain pass on a lookup carries a record, as the real service does.
      if (lookup && (chosen.kind === "pass" || !chosen.kind)) payload.details = chosen.details ?? lookupDetails();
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
