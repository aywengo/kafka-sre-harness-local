#!/usr/bin/env node
// Rebuilds src/kafka-catalogue.json from a local checkout of
// kafka-sre-verifier-mcp at the pinned commit. Offline: it reads two files from
// the folder it is given and refuses them unless their SHA-256 hashes are the
// ones KAFKA_CATALOGUE_PIN names. It prints the snapshot's own hash, which goes
// into KAFKA_CATALOGUE_PIN.snapshot_sha256 in the same pull request.
//
//   node scripts/sync-kafka-catalogue.mjs <verifier-checkout> [--check]
//
// --check writes nothing and exits 1 when the shipped file differs.

import { readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { deriveSnapshot, KAFKA_CATALOGUE_FILE, KAFKA_CATALOGUE_PIN, serializeSnapshot, sha256Of } from "../src/kafka-catalogue.mjs";

export async function buildFromCheckout(checkout, pin = KAFKA_CATALOGUE_PIN) {
  const data = path.join(path.resolve(checkout), "src", "ksre_verifier", "data");
  const read = async (relative) => {
    const bytes = await readFile(path.join(data, relative));
    const want = pin.source_files[relative];
    if (sha256Of(bytes) !== want) throw new Error(`${relative} does not hash to the pinned ${want}.`);
    return JSON.parse(bytes.toString("utf8"));
  };
  const config = await read("catalogues/kafka_config.json");
  const history = await read("catalogues/kafka_config_history.json");
  const text = serializeSnapshot(deriveSnapshot(config, history, pin));
  return { text, digest: sha256Of(Buffer.from(text, "utf8")) };
}

async function main(argv) {
  const [checkout, ...rest] = argv;
  if (!checkout) throw new Error("Usage: node scripts/sync-kafka-catalogue.mjs <verifier-checkout> [--check]");
  const { text, digest } = await buildFromCheckout(checkout);
  if (rest.includes("--check")) {
    const shipped = await readFile(KAFKA_CATALOGUE_FILE, "utf8");
    process.stdout.write(`${digest}\n`);
    return shipped === text ? 0 : 1;
  }
  await writeFile(KAFKA_CATALOGUE_FILE, text);
  process.stdout.write(`${digest}\n`);
  return 0;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  }, (error) => {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
  });
}
