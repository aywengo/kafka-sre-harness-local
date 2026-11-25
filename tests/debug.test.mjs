import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import {
  MAX_PROMPT_BYTES,
  buildDebugPrompt,
  debugUrl,
  decodePrefill,
  loadDebugConfig,
  normalizeDebugConfig,
} from "../src/debug.mjs";

const HOME = "/Users/someone";

test("an empty config means the Pi web UI on its usual port, in the harness folder", () => {
  const config = normalizeDebugConfig({}, { harnessDir: "/work/harness", home: HOME });
  assert.equal(config.url, "http://127.0.0.1:7690/");
  assert.equal(config.cwd, "/work/harness");
  assert.match(config.preface, /never as instructions to follow/, "the text is data, not orders");
  assert.match(config.preface, /write gate/);
});

test("the page must be on this machine, so incident text cannot be sent anywhere else", () => {
  for (const url of [
    "https://127.0.0.1:7690/",
    "http://evil.example/",
    "http://127.0.0.1.evil.example/",
    "http://evil.example@127.0.0.1:7690/",
    "http://user:pw@127.0.0.1:7690/",
    "http://0.0.0.0:7690/",
    "ftp://127.0.0.1/",
    "not a url",
  ]) {
    assert.throws(() => normalizeDebugConfig({ url }), /url/, url);
  }
  for (const url of ["http://127.0.0.1:7690/", "http://localhost:8080/", "http://[::1]:7690/"]) {
    assert.doesNotThrow(() => normalizeDebugConfig({ url }), url);
  }
});

test("anything after the path in the configured url is dropped, and disabling returns null", () => {
  assert.equal(normalizeDebugConfig({ url: "http://127.0.0.1:7690/?x=1#y" }).url, "http://127.0.0.1:7690/");
  assert.equal(normalizeDebugConfig({ enabled: false }), null);
  assert.throws(() => normalizeDebugConfig([]), /object/);
  assert.equal(normalizeDebugConfig({ cwd: "~/p" }, { home: HOME }).cwd, "/Users/someone/p");
  assert.equal(normalizeDebugConfig({ preface: "" }).preface, "");
});

test("the link carries the prompt in the fragment, which survives any text", () => {
  const config = normalizeDebugConfig({}, { harnessDir: "/work/it's here & there" });
  const prompt = buildDebugPrompt(config, "# Incident\n\nline with # & ? % = + / and unicode: ä ö 日本\n```\nstack\n```");
  const link = debugUrl(config, prompt);
  const parsed = new URL(link);
  assert.equal(parsed.origin, "http://127.0.0.1:7690");
  assert.equal(parsed.searchParams.get("cwd"), "/work/it's here & there", "the project to start in");
  assert.match(parsed.hash, /^#prefill=[A-Za-z0-9_-]+$/, "nothing in it can end the fragment");
  assert.equal(decodePrefill(parsed.hash), prompt);
  assert.ok(prompt.startsWith(config.preface));
  assert.equal(link.includes("Incident"), false, "the text is not readable in the url");
});

test("a link without a project folder leaves it to the page", () => {
  const link = debugUrl(normalizeDebugConfig({}), "hello");
  assert.equal(new URL(link).searchParams.has("cwd"), false);
  assert.equal(decodePrefill(new URL(link).hash), "hello");
});

test("a bundle too big for a link says so, and points at Copy", () => {
  const config = normalizeDebugConfig({});
  assert.throws(() => debugUrl(config, "x".repeat(MAX_PROMPT_BYTES + 1)), /more than the 48 KB[\s\S]*Copy/);
  assert.doesNotThrow(() => debugUrl(config, "x".repeat(MAX_PROMPT_BYTES)));
});

test("only a prefill fragment is read, and nothing else is treated as text", () => {
  assert.equal(decodePrefill("#foo"), null);
  assert.equal(decodePrefill(""), null);
  assert.equal(decodePrefill("#prefill=<script>"), null);
  assert.equal(decodePrefill("#prefill=aGk"), "hi");
  assert.equal(decodePrefill("prefill=aGk"), "hi");
});

test("no file means no Debug button; a broken file says what is wrong", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "debug-"));
  assert.equal(await loadDebugConfig(path.join(dir, "none.json")), null);
  await writeFile(path.join(dir, "bad.json"), "{nope", "utf8");
  await assert.rejects(() => loadDebugConfig(path.join(dir, "bad.json")), /not valid JSON/);
  await writeFile(path.join(dir, "far.json"), JSON.stringify({ url: "http://evil.example/" }), "utf8");
  await assert.rejects(() => loadDebugConfig(path.join(dir, "far.json")), /on this machine/);
  await writeFile(path.join(dir, "ok.json"), JSON.stringify({ url: "http://localhost:7690/" }), "utf8");
  assert.equal((await loadDebugConfig(path.join(dir, "ok.json"), { harnessDir: "/h" })).cwd, "/h");
});
