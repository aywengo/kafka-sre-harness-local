#!/usr/bin/env node
// stdio MCP bridge for the loopback verifier. Pi and Claude Code start this
// process. It registers the five Phase 1 tools and forwards each call to
// loopback HTTP. lookup_fact_frames is Phase 2 and is not registered. stdout
// carries only MCP frames. A missing or unreadable reply is a fail-closed
// envelope, not a pass.

import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createInterface } from "node:readline";
import {
  VERIFIER_TOOLS,
  callVerifier,
  canonicalJson,
  unknownToolEnvelope,
} from "../src/verifier.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const PUBLISHED = {
  check_action: JSON.parse(readFileSync(path.join(root, "src/verifier-schemas/check_action.input.json"), "utf8")),
  plan_diagnostics: JSON.parse(readFileSync(path.join(root, "src/verifier-schemas/plan_diagnostics.input.json"), "utf8")),
};

const PROVISIONAL = {
  type: "object",
  additionalProperties: false,
  properties: {
    api_version: { const: "1" },
    gate_context: { enum: ["tool-execution", "proposal"] },
    expected_ontology_version: { type: "string" },
    expected_bundle_digest: { type: "string" },
  },
};

function provisional(required, extra) {
  return {
    ...PROVISIONAL,
    required,
    properties: { ...PROVISIONAL.properties, ...extra },
    description: "Provisional request. The published wire contract does not define this tool yet. A reply that is not the shared envelope fails closed.",
  };
}

const INPUTS = {
  ...PUBLISHED,
  check_config: provisional(["config"], {
    config: { type: "object" },
    context: { type: "object" },
    kind: { enum: ["broker", "topic", "producer", "consumer", "connect"] },
  }),
  check_manifest: provisional(["manifest"], {
    manifest: { type: "string" },
  }),
  check_command: provisional(["argv"], {
    argv: { type: "array", items: { type: "string" }, minItems: 1 },
  }),
};

const OUTPUT = {
  type: "object",
  additionalProperties: true,
  required: ["api_version", "tool", "result", "grants_write_authority"],
  properties: {
    api_version: { const: "1" },
    tool: { type: "string" },
    result: { type: "object" },
    details: { type: "object" },
    ontology: { type: "object" },
    grants_write_authority: { const: false },
  },
};

const DESCRIPTIONS = {
  check_action: "Check a proposed mutation against the pinned ontology. Read-only commands are not this tool.",
  plan_diagnostics: "Ordered read-only collectors and premature actions to avoid for one known symptom.",
  check_config: "Check a Kafka config snippet. The published server may not implement this yet; a missing tool fails closed.",
  check_manifest: "Check a Kubernetes or Strimzi manifest. Offline only: server dry-run is not sent.",
  check_command: "Check a kubectl, helm, or Kafka command before it runs or is given as advice.",
};

function tools() {
  return VERIFIER_TOOLS.map((name) => ({
    name,
    description: DESCRIPTIONS[name],
    inputSchema: INPUTS[name],
    outputSchema: OUTPUT,
  }));
}

function send(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function toolResult(envelope) {
  return {
    content: [{ type: "text", text: canonicalJson(envelope) }],
    structuredContent: envelope,
    isError: false,
  };
}

async function handle(message) {
  if (!message || typeof message !== "object" || message.jsonrpc !== "2.0") {
    send({ jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid request" } });
    return;
  }
  const { id, method, params } = message;
  if (id === undefined) return;
  if (method === "initialize") {
    const version = typeof params?.protocolVersion === "string" ? params.protocolVersion : "2024-11-05";
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: "kafka-sre-verifier-mcp", version: "0.1.0" },
      },
    });
    return;
  }
  if (method === "ping") {
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }
  if (method === "tools/list") {
    send({ jsonrpc: "2.0", id, result: { tools: tools() } });
    return;
  }
  if (method === "tools/call") {
    const name = params?.name;
    const args = params?.arguments;
    let envelope;
    if (typeof name !== "string" || !VERIFIER_TOOLS.includes(name) || (args !== undefined && (typeof args !== "object" || Array.isArray(args)))) {
      envelope = unknownToolEnvelope();
    } else {
      const reply = await callVerifier(name, args ?? {}, {});
      envelope = reply.envelope;
    }
    send({ jsonrpc: "2.0", id, result: toolResult(envelope) });
    return;
  }
  send({ jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found" } });
}

const lines = createInterface({ input: process.stdin, terminal: false });
lines.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let message;
  try {
    message = JSON.parse(trimmed);
  } catch {
    send({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } });
    return;
  }
  handle(message).catch(() => {
    const id = message && typeof message === "object" ? message.id ?? null : null;
    if (id === undefined || id === null) return;
    send({ jsonrpc: "2.0", id, result: toolResult(unknownToolEnvelope()) });
  });
});
