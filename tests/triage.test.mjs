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

const CONNECT_CONFIG = {
  environments: [{
    name: "stg",
    kubeContext: "stg-ctx",
    namespace: "kafka",
    kafka: "demo",
    connect: { command: "/opt/activate.sh", args: ["-project", "stg"] },
  }],
};

test("triage reconnects a cluster that does not answer, then reads it and says so", async () => {
  const calls = [];
  let up = false;
  const report = await triage(
    { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" },
    {
      config: CONNECT_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        calls.push(args.includes("/version") ? "probe" : "read");
        if (args.includes("/version") && !up) throw new Error("refused");
        return { stdout: JSON.stringify({ items: [] }) };
      },
      connectExecImpl: async () => {
        calls.push("connect");
        up = true;
        return { stdout: "", stderr: "" };
      },
    },
  );
  assert.equal(report.clusterRead, "live");
  assert.deepEqual(calls.slice(0, 3), ["probe", "connect", "probe"]);
  assert.equal(calls.filter((call) => call === "read").length > 0, true);
  assert.match(report.observed[0], /stg did not answer, so its connect command ran before this read/);
});

test("triage does not read a cluster that is still unreachable after connect", async () => {
  const calls = [];
  const report = await triage(
    { source: "schedule", cluster: "stg", text: "check", playbook: "strimzi-health" },
    {
      config: CONNECT_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        calls.push(args.includes("/version") ? "probe" : "read");
        throw new Error("Error 403 (Forbidden)");
      },
      connectExecImpl: async () => ({ stdout: "", stderr: "" }),
    },
  );
  assert.equal(report.clusterRead, "unread");
  assert.equal(calls.includes("read"), false, "no resource read is attempted against an unreachable cluster");
  assert.match(report.gaps[0], /stg is unreachable: still unreachable after connect/);
});
