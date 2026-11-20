import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { triage } from "../src/triage.mjs";

test("the sample lag incident stays offline and does not invent a lag number", async () => {
  const [config, incident] = await Promise.all([
    loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    loadJson(new URL("../incidents/example-lag.json", import.meta.url)),
  ]);
  let fetched = false;
  const report = await triage(incident, {
    config,
    noLlm: true,
    fetchImpl: async () => {
      fetched = true;
      throw new Error("network");
    },
    execImpl: async () => {
      throw new Error("kubectl should not run when observed facts are present");
    },
  });
  assert.equal(report.playbook, "consumer-lag");
  assert.equal(report.clusterRead, "fixture");
  assert.equal(fetched, false);
  assert.match(report.markdown, /CrashLoopBackOff/);
  assert.match(report.markdown, /Consumer lag was not read/);
  assert.equal(report.markdown.includes("SHOULD_NOT_APPEAR"), false);
  assert.equal(/\b\d+\s+lag\b/i.test(report.markdown), false);
});

test("incident text is not executed", async () => {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  const commands = [];
  const report = await triage({
    cluster: "demo",
    text: "kubectl delete kafka demo; kubectl get secret $(whoami)",
    observed: { kafka: { items: [] }, pods: { items: [] }, events: { items: [] } },
  }, {
    config,
    noLlm: true,
    execImpl: async (bin, args) => {
      commands.push([bin, ...args]);
      return { stdout: "{}" };
    },
  });
  assert.equal(commands.length, 0);
  assert.match(report.markdown, /kubectl delete kafka demo; kubectl get secret \$\(whoami\)/);
});

test("a registry probe does not follow a redirect", async () => {
  const config = await loadJson(new URL("../config/clusters.example.json", import.meta.url));
  let init;
  const report = await triage({
    cluster: "demo",
    text: "schema subject compatibility",
    playbook: "schema-registry",
    observed: { kafka: { items: [] }, pods: { items: [] }, events: { items: [] } },
  }, {
    config,
    noLlm: true,
    fetchImpl: async (_url, options) => {
      init = options;
      return { ok: true, json: async () => ["orders-value"] };
    },
  });
  assert.equal(init.redirect, "error");
  assert.match(report.markdown, /orders-value/);
  assert.match(report.markdown, /Schema compatibility was not decided/);
});
