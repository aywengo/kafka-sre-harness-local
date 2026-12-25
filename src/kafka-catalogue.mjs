// The pinned offline Kafka property catalogue that Check E of model-guard.mjs
// reads. It is a compact table derived from two catalogues of
// kafka-sre-verifier-mcp (kafka_config and kafka_config_history) at the
// verifier commit this harness is configured to use: which property keys the
// generated Kafka configuration reference holds, and on which Kafka lines.
// Descriptions, defaults, types and valid values are not carried.
//
// The vendored file, src/kafka-catalogue.json, is checked against its pinned
// SHA-256 before it is used. A file whose bytes do not match is no catalogue,
// and Check E then says nothing. Nothing here touches the network: the file is
// read from this folder, once. scripts/sync-kafka-catalogue.mjs rebuilds the
// file from a local checkout of the verifier, and refuses source files whose
// hashes are not the pinned ones.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

// Where the snapshot comes from. The verifier commit is VERIFIER_COMMIT in
// src/verifier.mjs. The two file hashes are the ones the verifier's own
// data/catalogue_pin.json names, and the upstream fields are copied from it.
export const KAFKA_CATALOGUE_PIN = Object.freeze({
  verifier_repository: "https://github.com/aywengo/kafka-sre-verifier-mcp",
  verifier_commit: "5177468262ff8310366be5f49df1222eab718d98",
  upstream_repository: "https://github.com/aywengo/kafka-sre-llm",
  upstream_commit: "0a8c27cc5e292b90518cb3205701a85a44b2944c",
  apache_kafka_config_commit: "cd727c4dd8664857751a87cd0442e51a3d3aca8f",
  kafka: "4.3.2",
  kafka_lines: Object.freeze(["4.1", "4.2", "4.3"]),
  source_files: Object.freeze({
    "catalogues/kafka_config.json": "sha256:436bd532f48ccd5f0c6a6e845746a2fdfdf6733ad11bdb1979835bcee228236d",
    "catalogues/kafka_config_history.json": "sha256:2f88ace30c40bdf44f0964fc87eecb3bcb5b2da14ab93f41abaa18ff23f3d8ed",
  }),
  // The bytes of src/kafka-catalogue.json.
  snapshot_sha256: "sha256:b17da26429a61be5cb5110eeef7487d4e96d65a17405ca475c017c934cd74537",
});

export const KAFKA_CATALOGUE_FILE = new URL("./kafka-catalogue.json", import.meta.url);
export const SNAPSHOT_FORMAT = 1;
const KEY = /^[a-z][a-z0-9_-]*(?:\.[a-z0-9][a-z0-9_-]*)*$/;
const LINE = /^\d+\.\d+$/;

export function sha256Of(bytes) {
  return `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
}

// ---- building the snapshot from the verifier's two catalogues ----

// A key is on a line when any scope lists it there. kafka_config is the newest
// line, complete per scope; kafka_config_history lists every key whose
// existence (or default, type or valid values) differs between the lines, with
// null for a line whose page does not hold it. A scope entry the history does
// not name is the same on every line.
export function deriveSnapshot(config, history, pin = KAFKA_CATALOGUE_PIN) {
  if (!config || config.catalogue !== "kafka_config" || config.complete !== true || !Array.isArray(config.entries)) {
    throw new Error("kafka_config is not a complete catalogue.");
  }
  if (!history || history.catalogue !== "kafka_config_history" || history.complete !== true || !Array.isArray(history.entries)) {
    throw new Error("kafka_config_history is not a complete catalogue.");
  }
  const lines = [...pin.kafka_lines];
  if (!lines.every((line) => LINE.test(line))) throw new Error("A Kafka line is not major.minor.");
  const newest = lines[lines.length - 1];
  if (!Array.isArray(config.versions) || config.versions.join(",") !== newest) throw new Error(`kafka_config is not the ${newest} page set.`);
  if (!Array.isArray(history.versions) || history.versions.join(",") !== lines.join(",")) throw new Error("kafka_config_history does not cover the pinned lines.");

  const on = new Map();
  const add = (key, line) => {
    if (typeof key !== "string" || !KEY.test(key)) throw new Error("A catalogue key is not a property key.");
    if (!on.has(key)) on.set(key, new Set());
    if (line) on.get(key).add(line);
  };
  const changed = new Set();
  for (const entry of history.entries) {
    changed.add(`${entry.scope}\u0000${entry.key}`);
    add(entry.key, null);
    for (const line of lines) {
      if (entry.versions && entry.versions[line] != null) add(entry.key, line);
    }
  }
  for (const entry of config.entries) {
    if (changed.has(`${entry.scope}\u0000${entry.key}`)) {
      add(entry.key, null);
      continue;
    }
    for (const line of lines) add(entry.key, line);
  }
  // all: on every line. limited: a key and the lines it is on, when that is not every line.
  const all = [];
  const limited = {};
  for (const key of [...on.keys()].sort()) {
    const held = lines.filter((line) => on.get(key).has(line));
    if (held.length === lines.length) all.push(key);
    else limited[key] = held;
  }
  return {
    catalogue: "kafka-property-snapshot",
    format: SNAPSHOT_FORMAT,
    license: "Apache-2.0",
    notice: "Property keys derived from the Apache Kafka configuration reference (Apache-2.0), through the kafka_config and kafka_config_history catalogues of kafka-sre-verifier-mcp.",
    source: {
      verifier_repository: pin.verifier_repository,
      verifier_commit: pin.verifier_commit,
      upstream_repository: pin.upstream_repository,
      upstream_commit: pin.upstream_commit,
      apache_kafka_config_commit: pin.apache_kafka_config_commit,
      kafka: pin.kafka,
      source_files: { ...pin.source_files },
    },
    lines,
    all,
    limited,
  };
}

// The file's exact bytes: two-space JSON with a final newline.
export function serializeSnapshot(snapshot) {
  return `${JSON.stringify(snapshot, null, 2)}\n`;
}

// ---- reading it ----

// The lookup Check E is given: the lines, every key with the lines it is on,
// and each key's family (the key without its last segment).
export function catalogueFrom(snapshot) {
  if (!snapshot || snapshot.catalogue !== "kafka-property-snapshot" || snapshot.format !== SNAPSHOT_FORMAT) return null;
  if (!Array.isArray(snapshot.lines) || !snapshot.lines.every((line) => typeof line === "string" && LINE.test(line))) return null;
  if (!Array.isArray(snapshot.all) || !snapshot.limited || typeof snapshot.limited !== "object" || Array.isArray(snapshot.limited)) return null;
  const keys = new Map();
  for (const key of snapshot.all) {
    if (typeof key !== "string" || !KEY.test(key)) return null;
    keys.set(key, Object.freeze([...snapshot.lines]));
  }
  for (const [key, held] of Object.entries(snapshot.limited)) {
    if (!KEY.test(key) || !Array.isArray(held) || !held.every((line) => snapshot.lines.includes(line))) return null;
    keys.set(key, Object.freeze([...held]));
  }
  const families = new Set();
  for (const key of keys.keys()) {
    const at = key.lastIndexOf(".");
    if (at > 0) families.add(key.slice(0, at));
  }
  return Object.freeze({ lines: Object.freeze([...snapshot.lines]), keys, families });
}

// The catalogue from bytes, only when they hash to the pin. null otherwise.
export function catalogueFromBytes(bytes, expected = KAFKA_CATALOGUE_PIN.snapshot_sha256) {
  try {
    if (sha256Of(bytes) !== expected) return null;
    return catalogueFrom(JSON.parse(Buffer.from(bytes).toString("utf8")));
  } catch {
    return null;
  }
}

let cached;

// The shipped catalogue, read once. null when the file is missing or drifted.
export function loadKafkaCatalogue() {
  if (cached !== undefined) return cached;
  try {
    cached = catalogueFromBytes(readFileSync(KAFKA_CATALOGUE_FILE));
  } catch {
    cached = null;
  }
  return cached;
}
