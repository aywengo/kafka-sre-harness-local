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
  for (const item of Object.values(value)) collectArgumentStrings(item, found, depth + 1);
}

function carriesToolArguments(text) {
  return /"arguments"\s*:/.test(text) || /"tool_calls"/.test(text) || /"tool_use"/.test(text);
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
  const decoded = decodeStrictJson(text);
  if (!decoded.ok) {
    if (carriesToolArguments(text)) return { forward: false, forwarded: 0, reason: decoded.error || "malformed JSON" };
    return { forward: true, forwarded: 0, value: JSON.parse(text), reason: "" };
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
