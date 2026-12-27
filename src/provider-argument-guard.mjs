// Raw provider tool arguments, checked before Pi or a local client parses or
// coerces them. Duplicate keys and a string where the schema wants an integer
// refuse the call, and nothing is forwarded.

import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ONTOLOGY_PIN } from "./ontology-pin.mjs";
import { VERIFIER_TOOLS } from "./verifier.mjs";
import { canonicalArgumentError, decodeStrictJson, validateSchema } from "./verifier-input.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PIN = { version: ONTOLOGY_PIN.version, bundleDigest: ONTOLOGY_PIN.bundle_digest };
const SCHEMAS = Object.fromEntries(VERIFIER_TOOLS.map((name) => {
  const file = path.join(root, "src/verifier-schemas", `${name}.input.json`);
  return [name, JSON.parse(readFileSync(file, "utf8"))];
}));

export function schemaForToolName(name) {
  if (typeof name !== "string" || !name) return undefined;
  const leaf = name.includes("__") ? name.split("__").pop() : name;
  return SCHEMAS[leaf];
}

export function preParseArguments(raw, schema) {
  if (typeof raw !== "string") return { forward: false, reason: "Tool arguments are not a raw JSON string." };
  const decoded = decodeStrictJson(raw);
  if (!decoded.ok) return { forward: false, reason: decoded.error || "malformed JSON" };
  const args = decoded.value;
  if (!args || typeof args !== "object" || Array.isArray(args)) return { forward: false, reason: "arguments are not an object" };
  const conflict = canonicalArgumentError(args, PIN);
  if (conflict) return { forward: false, reason: conflict };
  if (schema) {
    const copy = { ...args };
    if (!Object.hasOwn(copy, "api_version")) copy.api_version = "1";
    if (!Object.hasOwn(copy, "expected_ontology_version")) copy.expected_ontology_version = PIN.version;
    if (!Object.hasOwn(copy, "expected_bundle_digest")) copy.expected_bundle_digest = PIN.bundleDigest;
    const checked = validateSchema(copy, schema);
    if (!checked.ok) return { forward: false, reason: checked.error || "schema" };
  }
  return { forward: true, value: args, reason: "" };
}

const TOOL_CARRYING_TOKENS = new Set([
  "arguments",
  "tool_calls",
  "toolCalls",
  "tool_use",
  "toolUse",
  "function_call",
  "functionCall",
  "functionCalls",
  "input_json_delta",
  "partial_json",
  "response.function_call_arguments.delta",
  "response.function_call_arguments.done",
  "function.call.delta",
  "function.call.done",
]);

function decodeJsonStringLiteral(text, start) {
  let out = "";
  let i = start + 1;
  while (i < text.length) {
    const ch = text[i];
    if (ch === '"') return { ok: true, value: out, end: i + 1 };
    if (ch === "\\") {
      if (i + 1 >= text.length) return { ok: false, end: text.length };
      const esc = text[i + 1];
      if (esc === '"' || esc === "\\" || esc === "/") {
        out += esc;
        i += 2;
      } else if (esc === "b") {
        out += "\b";
        i += 2;
      } else if (esc === "f") {
        out += "\f";
        i += 2;
      } else if (esc === "n") {
        out += "\n";
        i += 2;
      } else if (esc === "r") {
        out += "\r";
        i += 2;
      } else if (esc === "t") {
        out += "\t";
        i += 2;
      } else if (esc === "u") {
        const hex = text.slice(i + 2, i + 6);
        if (!/^[0-9a-fA-F]{4}$/.test(hex)) return { ok: false, end: i + 2 };
        const unit = Number.parseInt(hex, 16);
        i += 6;
        if (unit >= 0xd800 && unit <= 0xdbff && text[i] === "\\" && text[i + 1] === "u") {
          const lowHex = text.slice(i + 2, i + 6);
          if (/^[0-9a-fA-F]{4}$/.test(lowHex)) {
            const pair = Number.parseInt(lowHex, 16);
            if (pair >= 0xdc00 && pair <= 0xdfff) {
              out += String.fromCharCode(unit, pair);
              i += 6;
              continue;
            }
          }
        }
        out += String.fromCharCode(unit);
      } else {
        return { ok: false, end: i + 2 };
      }
      continue;
    }
    out += ch;
    i += 1;
  }
  return { ok: false, end: text.length };
}

function carriesToolArguments(text) {
  if (/"arguments"\s*:/.test(text) || /"tool_calls"/.test(text) || /"tool_use"/.test(text)) return true;
  // Scan JSON string literals with full escape decoding so \uXXXX-escaped
  // tool_calls / arguments / tool_use / functionCall keys cannot hide behind
  // an outer duplicate key.
  for (let i = 0; i < text.length; i += 1) {
    if (text[i] !== '"') continue;
    const lit = decodeJsonStringLiteral(text, i);
    if (!lit.ok) return true;
    if (TOOL_CARRYING_TOKENS.has(lit.value)) return true;
    i = lit.end - 1;
  }
  return false;
}

function collectArgumentStrings(value, found, depth) {
  if (!value || typeof value !== "object" || depth > 32) return;
  if (Array.isArray(value)) {
    for (const item of value) collectArgumentStrings(item, found, depth + 1);
    return;
  }
  const fn = value.function;
  if (fn && typeof fn === "object" && typeof fn.arguments === "string") {
    found.push({ raw: fn.arguments, name: typeof fn.name === "string" ? fn.name : "" });
  }
  if (value.type === "tool_use" && typeof value.input === "string") {
    found.push({ raw: value.input, name: typeof value.name === "string" ? value.name : "" });
  }
  if (
    (value.type === "function_call" || value.type === "response.function_call_arguments.done" || value.type === "function.call.done")
    && typeof value.arguments === "string"
  ) {
    found.push({ raw: value.arguments, name: typeof value.name === "string" ? value.name : "" });
  }
  const fc = value.functionCall ?? value.function_call;
  if (fc && typeof fc === "object" && typeof fc.args === "string") {
    found.push({ raw: fc.args, name: typeof fc.name === "string" ? fc.name : "" });
  }
  const tu = value.toolUse ?? value.tool_use;
  if (tu && typeof tu === "object" && typeof tu.input === "string") {
    found.push({ raw: tu.input, name: typeof tu.name === "string" ? tu.name : "" });
  }
  for (const item of Object.values(value)) collectArgumentStrings(item, found, depth + 1);
}

// Parse a raw SSE stream or raw JSON payload string using decodeStrictJson so
// escape-equivalent duplicate keys in outer SSE envelopes or inline objects
// fail closed before any JSON.parse can drop a key.
export function parseSsePayloads(text) {
  if (typeof text !== "string") return { ok: false, isSse: false, payloads: [], error: "malformed JSON" };
  const cleaned = text.startsWith("\uFEFF") ? text.slice(1) : text;
  const trimmed = cleaned.trim();
  if (!trimmed) return { ok: true, isSse: false, payloads: [], error: "" };
  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    const decoded = decodeStrictJson(trimmed);
    if (!decoded.ok) return { ok: false, isSse: false, payloads: [], error: decoded.error || "malformed JSON" };
    return { ok: true, isSse: false, payloads: [decoded.value], error: "" };
  }
  if (trimmed === "[DONE]") return { ok: true, isSse: true, payloads: [], error: "" };

  const normalized = cleaned.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  const blocks = normalized.split(/\n[ \t]*\n/);
  const payloads = [];
  let sawSseLine = false;
  for (const block of blocks) {
    const lines = block.split("\n");
    const dataLines = [];
    for (const line of lines) {
      if (line === "" || line.startsWith(":")) {
        if (line.startsWith(":")) sawSseLine = true;
        continue;
      }
      if (line.startsWith("data:")) {
        sawSseLine = true;
        let payload = line.slice("data:".length);
        if (payload.startsWith(" ")) payload = payload.slice(1);
        dataLines.push(payload);
        continue;
      }
      if (/^(?:event|id|retry):/.test(line)) {
        sawSseLine = true;
        continue;
      }
      return { ok: false, isSse: sawSseLine, payloads: [], error: "malformed JSON" };
    }
    const nonEmpty = dataLines.filter((item) => {
      const t = item.trim();
      return t !== "" && t !== "[DONE]";
    });
    if (nonEmpty.length === 0) continue;
    if (nonEmpty.length === 1) {
      const decoded = decodeStrictJson(nonEmpty[0]);
      if (!decoded.ok) return { ok: false, isSse: true, payloads: [], error: decoded.error || "malformed JSON" };
      payloads.push(decoded.value);
      continue;
    }
    const joined = nonEmpty.join("\n");
    const joinedDecoded = decodeStrictJson(joined);
    if (joinedDecoded.ok) {
      payloads.push(joinedDecoded.value);
      continue;
    }
    if (nonEmpty.every((item) => {
      const t = item.trim();
      return t.startsWith("{") || t.startsWith("[");
    })) {
      for (const item of nonEmpty) {
        const decoded = decodeStrictJson(item);
        if (!decoded.ok) return { ok: false, isSse: true, payloads: [], error: decoded.error || "malformed JSON" };
        payloads.push(decoded.value);
      }
      continue;
    }
    return { ok: false, isSse: true, payloads: [], error: joinedDecoded.error || "malformed JSON" };
  }
  if (!sawSseLine) return { ok: false, isSse: false, payloads: [], error: "malformed JSON" };
  return { ok: true, isSse: true, payloads, error: "" };
}

function collectSseFragmentedCalls(payloads) {
  const buffers = [];
  const byId = new Map();
  const byIndex = new Map();

  function note({ id, altId, index, name, piece, complete, invalid = false }) {
    const idKey = typeof id === "string" && id ? id : null;
    const altIdKey = typeof altId === "string" && altId && altId !== idKey ? altId : null;
    const indexKey = Number.isInteger(index) ? `index:${index}` : null;
    const byPrimary = idKey ? byId.get(idKey) : null;
    const byAlt = altIdKey ? byId.get(altIdKey) : null;
    if (byPrimary && byAlt && byPrimary !== byAlt) {
      byPrimary.conflict = true;
      byAlt.conflict = true;
      return;
    }
    let buf = byPrimary || byAlt || (idKey || altIdKey ? null : (indexKey ? byIndex.get(indexKey) : null));
    if (!buf && (idKey || altIdKey) && indexKey) {
      const existing = byIndex.get(indexKey);
      if (existing && !existing.id) buf = existing;
    }
    if (!buf) {
      buf = { id: idKey || altIdKey || "", index: indexKey, name: "", parts: [], conflict: false };
      buffers.push(buf);
    }
    if (idKey) {
      buf.id = idKey;
      byId.set(idKey, buf);
    }
    if (altIdKey) {
      if (!buf.id) buf.id = altIdKey;
      byId.set(altIdKey, buf);
    }
    if (indexKey) byIndex.set(indexKey, buf);
    if (typeof name === "string" && name) {
      if (buf.name && buf.name !== name) buf.conflict = true;
      else buf.name = name;
    }
    if (invalid) buf.conflict = true;
    if (typeof piece === "string" && piece) buf.parts.push(piece);
    if (typeof complete === "string") {
      if (buf.parts.length === 0) buf.parts.push(complete);
      else if (buf.parts.join("") !== complete) buf.conflict = true;
    }
  }

  function visit(data) {
    if (!data || typeof data !== "object") return;
    if (data.data && typeof data.data === "object" && !Array.isArray(data.data)
      && (Array.isArray(data.data.choices) || typeof data.data.type === "string")) {
      visit(data.data);
    }
    if (Array.isArray(data.choices)) {
      for (const choice of data.choices) {
        const deltaCalls = choice?.delta?.tool_calls ?? choice?.delta?.toolCalls;
        const msgCalls = choice?.message?.tool_calls ?? choice?.message?.toolCalls;
        const calls = Array.isArray(deltaCalls) ? deltaCalls : (Array.isArray(msgCalls) ? msgCalls : null);
        if (!calls) continue;
        const isMsg = !Array.isArray(deltaCalls) && Array.isArray(msgCalls);
        for (const call of calls) {
          if (!call || typeof call !== "object") continue;
          const rawArgs = call.function?.arguments;
          if (typeof rawArgs === "string") {
            note({ id: call.id, index: call.index, name: call.function?.name, ...(isMsg ? { complete: rawArgs } : { piece: rawArgs }) });
          } else if (rawArgs !== undefined) {
            note({
              id: call.id,
              index: call.index,
              name: call.function?.name,
              complete: rawArgs && typeof rawArgs === "object" && !Array.isArray(rawArgs) ? JSON.stringify(rawArgs) : undefined,
              invalid: !rawArgs || typeof rawArgs !== "object" || Array.isArray(rawArgs),
            });
          } else {
            note({ id: call.id, index: call.index, name: call.function?.name, piece: "" });
          }
        }
      }
    }
    if (data.type === "function.call.delta" || data.type === "function.call.done") {
      const rawArgs = data.arguments ?? data.delta ?? data.function?.arguments;
      const isDone = data.type === "function.call.done";
      if (typeof rawArgs === "string") {
        note({ id: data.tool_call_id ?? data.toolCallId ?? data.id, index: data.index ?? data.output_index, name: data.name ?? data.function?.name, ...(isDone ? { complete: rawArgs } : { piece: rawArgs }) });
      }
    }
    if (data.type === "content_block_start" && data.content_block?.type === "tool_use") {
      note({ id: data.content_block.id, index: data.index, name: data.content_block.name, piece: "" });
    }
    if (data.type === "content_block_delta" && data.delta?.type === "input_json_delta") {
      note({ id: data.content_block?.id, index: data.index, piece: data.delta.partial_json });
    }
    if (data.type === "response.output_item.added" && data.item?.type === "function_call") {
      note({ id: data.item.call_id ?? data.item.id, altId: data.item.call_id ? data.item.id : null, index: data.output_index, name: data.item.name, piece: typeof data.item.arguments === "string" ? data.item.arguments : "" });
    }
    if (data.type === "response.function_call_arguments.delta") {
      note({ id: data.call_id ?? data.item_id, altId: data.call_id ? data.item_id : null, index: data.output_index, name: data.name, piece: typeof data.delta === "string" ? data.delta : "" });
    }
    if (data.type === "response.function_call_arguments.done" && typeof data.arguments === "string") {
      note({ id: data.call_id ?? data.item_id, altId: data.call_id ? data.item_id : null, index: data.output_index, name: data.name, complete: data.arguments });
    }
    if (data.type === "response.output_item.done" && data.item?.type === "function_call" && typeof data.item.arguments === "string") {
      note({ id: data.item.call_id ?? data.item.id, altId: data.item.call_id ? data.item.id : null, index: data.output_index, name: data.item.name, complete: data.item.arguments });
    }
    const cbStart = data.contentBlockStart ?? (data.type === "contentBlockStart" ? data : null);
    if (cbStart && typeof cbStart === "object" && (cbStart.start?.toolUse || cbStart.start?.tool_use)) {
      const tu = cbStart.start.toolUse ?? cbStart.start.tool_use;
      note({ id: tu.toolUseId ?? tu.tool_use_id ?? tu.id, index: cbStart.contentBlockIndex ?? cbStart.index, name: tu.name, piece: typeof tu.input === "string" ? tu.input : "" });
    }
    const cbDelta = data.contentBlockDelta ?? (data.type === "contentBlockDelta" ? data : null);
    if (cbDelta && typeof cbDelta === "object" && (cbDelta.delta?.toolUse || cbDelta.delta?.tool_use)) {
      const tu = cbDelta.delta.toolUse ?? cbDelta.delta.tool_use;
      if (typeof tu.input === "string") note({ id: tu.toolUseId ?? tu.tool_use_id ?? tu.id, index: cbDelta.contentBlockIndex ?? cbDelta.index, name: tu.name, piece: tu.input });
    }
    const tuStart = data.toolUseStart ?? (data.type === "toolUseStart" ? data : null);
    if (tuStart && typeof tuStart === "object") {
      note({ id: tuStart.toolUseId ?? tuStart.tool_use_id ?? tuStart.id, index: tuStart.contentBlockIndex ?? tuStart.index, name: tuStart.name, piece: typeof tuStart.input === "string" ? tuStart.input : "" });
    }
    const tuDelta = data.toolUseDelta ?? (data.type === "toolUseDelta" ? data : null);
    if (tuDelta && typeof tuDelta === "object" && typeof tuDelta.input === "string") {
      note({ id: tuDelta.toolUseId ?? tuDelta.tool_use_id ?? tuDelta.id, index: tuDelta.contentBlockIndex ?? tuDelta.index, name: tuDelta.name, piece: tuDelta.input });
    }
    const googleContainers = [
      ...(Array.isArray(data.candidates) ? data.candidates.map((c) => c?.content?.parts) : []),
      ...(Array.isArray(data.response?.candidates) ? data.response.candidates.map((c) => c?.content?.parts) : []),
      data.content?.parts,
      data.parts,
    ];
    for (const parts of googleContainers) {
      if (!Array.isArray(parts)) continue;
      for (const part of parts) {
        const fc = part?.functionCall ?? part?.function_call;
        if (!fc || typeof fc !== "object") continue;
        if (typeof fc.args === "string") note({ id: fc.id, name: fc.name, piece: fc.args });
        else if (fc.args !== undefined) {
          note({
            id: fc.id,
            name: fc.name,
            complete: fc.args && typeof fc.args === "object" && !Array.isArray(fc.args) ? JSON.stringify(fc.args) : undefined,
            invalid: !fc.args || typeof fc.args !== "object" || Array.isArray(fc.args),
          });
        }
      }
    }
  }

  for (const payload of payloads) visit(payload);
  return buffers;
}

// `send` runs only after every raw argument string is accepted. A refusal
// leaves the count at zero.
export function forwardGuardedCalls(rawArguments, send, schema) {
  const accepted = [];
  for (const raw of rawArguments) {
    const verdict = preParseArguments(raw, schema);
    if (!verdict.forward) return { forward: false, forwarded: 0, reason: verdict.reason };
    accepted.push(verdict.value);
  }
  for (const value of accepted) send(value);
  return { forward: true, forwarded: accepted.length, reason: "" };
}

export function guardProviderText(text, send = () => {}) {
  if (typeof text !== "string") return { forward: false, forwarded: 0, reason: "Provider body is not text." };
  const trimmed = (text.startsWith("\uFEFF") ? text.slice(1) : text).trim();
  if (trimmed && !trimmed.startsWith("{") && !trimmed.startsWith("[") && /^(?:data|event|id|retry|:)/m.test(trimmed)) {
    const sse = parseSsePayloads(text);
    if (!sse.ok) return { forward: false, forwarded: 0, reason: sse.error || "malformed JSON" };
    const buffers = collectSseFragmentedCalls(sse.payloads);
    const accepted = [];
    for (const buf of buffers) {
      if (buf.conflict) return { forward: false, forwarded: 0, reason: "Conflicting tool call stream fragments." };
      const verdict = preParseArguments(buf.parts.join(""), schemaForToolName(buf.name));
      if (!verdict.forward) return { forward: false, forwarded: 0, reason: verdict.reason };
      accepted.push(verdict.value);
    }
    for (const value of accepted) send(value);
    return { forward: true, forwarded: accepted.length, value: sse.payloads, reason: "" };
  }
  const decoded = decodeStrictJson(text);
  if (!decoded.ok) {
    if (carriesToolArguments(text)) return { forward: false, forwarded: 0, reason: decoded.error || "malformed JSON" };
    let fallback;
    try {
      fallback = JSON.parse(text);
    } catch {
      return { forward: false, forwarded: 0, reason: decoded.error || "malformed JSON" };
    }
    const found = [];
    collectArgumentStrings(fallback, found, 0);
    if (found.length > 0) return { forward: false, forwarded: 0, reason: decoded.error || "malformed JSON" };
    return { forward: true, forwarded: 0, value: fallback, reason: "" };
  }
  const found = [];
  collectArgumentStrings(decoded.value, found, 0);
  const accepted = [];
  for (const item of found) {
    const verdict = preParseArguments(item.raw, schemaForToolName(item.name));
    if (!verdict.forward) return { forward: false, forwarded: 0, reason: verdict.reason };
    accepted.push(verdict.value);
  }
  for (const value of accepted) send(value);
  return { forward: true, forwarded: accepted.length, value: decoded.value, reason: "" };
}
