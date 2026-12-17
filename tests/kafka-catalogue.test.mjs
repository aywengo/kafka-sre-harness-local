import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  catalogueFrom, catalogueFromBytes, deriveSnapshot, KAFKA_CATALOGUE_FILE, KAFKA_CATALOGUE_PIN, loadKafkaCatalogue, serializeSnapshot, sha256Of,
} from "../src/kafka-catalogue.mjs";
import { VERIFIER_COMMIT } from "../src/verifier.mjs";
import { buildFromCheckout } from "../scripts/sync-kafka-catalogue.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// ---- the pin, offline ----

test("the vendored snapshot hashes to the pinned SHA-256 and loads", async () => {
  const bytes = await readFile(KAFKA_CATALOGUE_FILE);
  assert.equal(sha256Of(bytes), KAFKA_CATALOGUE_PIN.snapshot_sha256);
  const catalogue = loadKafkaCatalogue();
  assert.ok(catalogue, "the shipped catalogue loads");
  assert.deepEqual([...catalogue.lines], ["4.1", "4.2", "4.3"]);
  assert.equal(catalogue.keys.size, 643);
  // A plain key on every line, and one that came in 4.2.
  assert.deepEqual([...catalogue.keys.get("min.insync.replicas")], ["4.1", "4.2", "4.3"]);
  assert.deepEqual([...catalogue.keys.get("share.acquire.mode")], ["4.2", "4.3"]);
  assert.deepEqual([...catalogue.keys.get("cordoned.log.dirs")], ["4.3"]);
});

test("the snapshot names the same pin as the code, and that pin is the harness's verifier commit", async () => {
  const snapshot = JSON.parse(await readFile(KAFKA_CATALOGUE_FILE, "utf8"));
  assert.equal(KAFKA_CATALOGUE_PIN.verifier_commit, VERIFIER_COMMIT);
  assert.equal(snapshot.source.verifier_commit, KAFKA_CATALOGUE_PIN.verifier_commit);
  assert.equal(snapshot.source.upstream_commit, KAFKA_CATALOGUE_PIN.upstream_commit);
  assert.equal(snapshot.source.apache_kafka_config_commit, KAFKA_CATALOGUE_PIN.apache_kafka_config_commit);
  assert.equal(snapshot.source.kafka, "4.3.2");
  assert.deepEqual(snapshot.source.source_files, { ...KAFKA_CATALOGUE_PIN.source_files });
  for (const value of [KAFKA_CATALOGUE_PIN.verifier_commit, KAFKA_CATALOGUE_PIN.upstream_commit, KAFKA_CATALOGUE_PIN.apache_kafka_config_commit]) {
    assert.match(value, /^[0-9a-f]{40}$/);
  }
  for (const hash of Object.values(KAFKA_CATALOGUE_PIN.source_files)) assert.match(hash, /^sha256:[0-9a-f]{64}$/);
  assert.equal(snapshot.license, "Apache-2.0");
  assert.match(snapshot.notice, /Apache Kafka/);
  // The file is its own canonical form: a rebuild of the parsed table gives the same bytes.
  assert.equal(serializeSnapshot(snapshot), await readFile(KAFKA_CATALOGUE_FILE, "utf8"));
});

test("drift: any one flipped byte of the snapshot makes it no catalogue", async () => {
  const bytes = await readFile(KAFKA_CATALOGUE_FILE);
  assert.ok(catalogueFromBytes(bytes));
  // Every 97th byte, and the first and the last, flipped one at a time.
  const positions = new Set([0, bytes.length - 1]);
  for (let at = 0; at < bytes.length; at += 97) positions.add(at);
  for (const at of positions) {
    const flipped = Buffer.from(bytes);
    flipped[at] ^= 0x01;
    assert.equal(catalogueFromBytes(flipped), null, `byte ${at}`);
  }
  // A digest that is not the pin refuses even the right bytes.
  assert.equal(catalogueFromBytes(bytes, `sha256:${"0".repeat(64)}`), null);
  assert.equal(catalogueFromBytes(Buffer.alloc(0)), null);
});

test("a table that parses but is not the snapshot shape is no catalogue", () => {
  assert.equal(catalogueFrom(null), null);
  assert.equal(catalogueFrom({ catalogue: "kafka-property-snapshot", format: 2, lines: [], all: [], limited: {} }), null);
  assert.equal(catalogueFrom({ catalogue: "kafka-property-snapshot", format: 1, lines: ["4.3"], all: ["Bad Key"], limited: {} }), null);
  assert.equal(catalogueFrom({ catalogue: "kafka-property-snapshot", format: 1, lines: ["4.3"], all: [], limited: { "a.b": ["9.9"] } }), null);
  const tiny = catalogueFrom({ catalogue: "kafka-property-snapshot", format: 1, lines: ["4.2", "4.3"], all: ["a.b.c"], limited: { "a.b.d": ["4.3"] } });
  assert.deepEqual([...tiny.keys.get("a.b.d")], ["4.3"]);
  assert.equal(tiny.families.has("a.b"), true);
});

// ---- deriving the table, from a synthetic checkout ----

function synthetic() {
  const config = {
    catalogue: "kafka_config", complete: true, versions: ["4.3"],
    entries: [
      { key: "log.retention.hours", scope: "broker" },
      { key: "share.acquire.mode", scope: "consumer" },
      { key: "config.providers", scope: "admin" },
      { key: "config.providers", scope: "broker" },
    ],
  };
  const history = {
    catalogue: "kafka_config_history", complete: true, versions: ["4.1", "4.2", "4.3"],
    entries: [
      { key: "share.acquire.mode", scope: "consumer", versions: { "4.1": null, "4.2": {}, "4.3": {} } },
      // Added to one scope in 4.2, while another scope had it all along.
      { key: "config.providers", scope: "admin", versions: { "4.1": null, "4.2": {}, "4.3": {} } },
    ],
  };
  return { config, history };
}

test("a key is on a line when any scope has it there; an unchanged scope entry is on every line", () => {
  const { config, history } = synthetic();
  const snapshot = deriveSnapshot(config, history);
  assert.deepEqual(snapshot.all, ["config.providers", "log.retention.hours"]);
  assert.deepEqual(snapshot.limited, { "share.acquire.mode": ["4.2", "4.3"] });
  assert.throws(() => deriveSnapshot({ ...config, complete: false }, history), /complete/);
  assert.throws(() => deriveSnapshot(config, { ...history, versions: ["4.2", "4.3"] }), /pinned lines/);
});

test("the sync script refuses source files that do not hash to the pin, and builds from ones that do", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-catalogue-"));
  try {
    const data = path.join(dir, "src", "ksre_verifier", "data", "catalogues");
    await mkdir(data, { recursive: true });
    const { config, history } = synthetic();
    const configText = JSON.stringify(config);
    const historyText = JSON.stringify(history);
    await writeFile(path.join(data, "kafka_config.json"), configText);
    await writeFile(path.join(data, "kafka_config_history.json"), historyText);
    await assert.rejects(buildFromCheckout(dir), /does not hash to the pinned/);
    const pin = {
      ...KAFKA_CATALOGUE_PIN,
      source_files: {
        "catalogues/kafka_config.json": sha256Of(Buffer.from(configText)),
        "catalogues/kafka_config_history.json": sha256Of(Buffer.from(historyText)),
      },
    };
    const built = await buildFromCheckout(dir, pin);
    assert.equal(built.digest, sha256Of(Buffer.from(built.text)));
    assert.deepEqual(JSON.parse(built.text).all, ["config.providers", "log.retention.hours"]);
    // A byte flipped in a source file is refused.
    await writeFile(path.join(data, "kafka_config.json"), configText.replace("broker", "brokeR"));
    await assert.rejects(buildFromCheckout(dir, pin), /does not hash/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("the catalogue module reads one file beside it and makes no network call", async () => {
  const source = await readFile(path.join(root, "src", "kafka-catalogue.mjs"), "utf8");
  const imports = [...source.matchAll(/^import .* from "([^"]+)";$/gm)].map((match) => match[1]);
  assert.deepEqual(imports.sort(), ["node:crypto", "node:fs"]);
  assert.equal(/\bfetch\s*\(|\bhttps?:\/\/(?!github\.com\/aywengo)/.test(source), false);
});
