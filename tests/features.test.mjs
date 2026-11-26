import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { FEATURE_NAMES, loadFeatures, normalizeFeatures } from "../src/features.mjs";

test("every feature is off unless the file says otherwise", () => {
  assert.deepEqual(FEATURE_NAMES, ["knowledge"]);
  assert.deepEqual(normalizeFeatures({}), { knowledge: false });
  assert.deepEqual(normalizeFeatures({ features: {} }), { knowledge: false });
  assert.deepEqual(normalizeFeatures({ features: { knowledge: true } }), { knowledge: true });
  assert.deepEqual(normalizeFeatures({ features: { knowledge: false } }), { knowledge: false });
});

test("a mistake in the file says what to fix", () => {
  assert.throws(() => normalizeFeatures([]), /must be an object/);
  assert.throws(() => normalizeFeatures(null), /must be an object/);
  assert.throws(() => normalizeFeatures({ features: [] }), /"features" must be an object/);
  assert.throws(() => normalizeFeatures({ features: { knowlege: true } }), /has no feature "knowlege". Known: knowledge/);
  assert.throws(() => normalizeFeatures({ features: { knowledge: "yes" } }), /feature "knowledge" must be true or false/);
  assert.throws(() => normalizeFeatures({ features: { knowledge: 1 } }), /must be true or false/);
});

test("loading never throws: no file is all off, and a wrong one is all off with its reason", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-features-"));
  const file = path.join(dir, "dashboard.json");
  assert.deepEqual(await loadFeatures(""), { features: { knowledge: false }, error: "" });
  assert.deepEqual(await loadFeatures(file), { features: { knowledge: false }, error: "" });
  await writeFile(file, JSON.stringify({ features: { knowledge: true } }), "utf8");
  assert.deepEqual(await loadFeatures(file), { features: { knowledge: true }, error: "" });
  await writeFile(file, "{ nope", "utf8");
  const broken = await loadFeatures(file);
  assert.equal(broken.features.knowledge, false);
  assert.match(broken.error, /is not valid JSON/);
  await writeFile(file, JSON.stringify({ features: { knowledge: "yes" } }), "utf8");
  assert.match((await loadFeatures(file)).error, /must be true or false/);
  assert.equal((await loadFeatures(file)).features.knowledge, false, "a wrong file turns everything off, even what it said true");
  await mkdir(path.join(dir, "folder.json"));
  assert.match((await loadFeatures(path.join(dir, "folder.json"))).error, /could not be read/);
});

test("the shipped config/dashboard.example.json is valid and has everything off", async () => {
  const value = JSON.parse(await readFile(new URL("../config/dashboard.example.json", import.meta.url), "utf8"));
  assert.deepEqual(normalizeFeatures(value), { knowledge: false });
  assert.deepEqual(Object.keys(value.features), FEATURE_NAMES, "it lists every feature there is");
  const { normalizeInterval } = await import("../src/auto-brief.mjs");
  assert.equal(normalizeInterval(value.autoBrief), "disabled", "and starts auto-brief off, with a value that is one of the choices");
});
