import { enforceTool } from "../src/environments.mjs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deliver } from "../src/channels.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { collectBrokerEvidence } from "../src/broker-mcp.mjs";
import { environmentScope, receiptHash, verifyCollectorReceipt } from "../src/diagnostic-plan.mjs";
import { triage } from "../src/triage.mjs";

const cluster = "demo";
const page = (...items) => ({ items, limit: 1000, total: items.length, offset: 0, truncated: false, next: null });
const partition = { cluster, topic: "orders", partition_id: 0, replicas: [1, 2], leader: -1,
  in_sync_replicas: [1], error: null, offline: true, under_replicated: true };
const offset = { topic: "orders", partition: 0, current_offset: 2, log_end_offset: 9, lag: 7, metadata: "password=canary" };
const group = { coordinator: { id: 1, host: "broker", port: 9092 }, group_id: "readers", total_lag: 7, offsets: page(offset) };
const results = {
  list_brokers: page({ cluster, broker_id: 1, host: "broker", port: 9092 }),
  find_under_replicated_partitions: page(partition),
  get_partitions: page({ ...partition }),
  list_consumer_groups: page({ cluster, group_id: "other" }),
  describe_consumer_group: group,
};

async function mock(t) {
  const calls = [];
  const replies = structuredClone(results);
  const wire = {};
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const { method, params, id } = JSON.parse(body);
    calls.push({ method, params });
    if (method === "notifications/initialized") return res.writeHead(202).end();
    const value = replies[params.name];
    if (value === "hang") return;
    if (value === "auth") return res.writeHead(403).end("password=canary");
    const result = method === "initialize" ? { protocolVersion: params.protocolVersion,
      serverInfo: { name: "Kafka Brokers MCP Server", version: wire.version ?? "1.1.0" } } : { structuredContent: value };
    if (wire.dual && value) {
      result.content = [{ type: "text", text: JSON.stringify(value) }];
      result.isError = false;
    }
    const message = JSON.stringify({ jsonrpc: "2.0", id, result });
    const output = wire.transform?.(message, params.name) ?? message;
    res.writeHead(200, { "content-type": "text/event-stream" }).end("event: message\ndata: " + output + "\n\n");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const binding = { server: "kafka-brokers-mcp", url: `http://127.0.0.1:${server.address().port}/mcp`, cluster,
    expectedBrokers: [[1, "broker", 9092]] };
  const env = { name: cluster, kubeContext: "isolated", namespace: "demo", kafka: "sample", brokerMcp: binding, monitoring: false };
  const config = { environments: [env] };
  return { wire, calls, replies, binding, env, config, run: params => collectBrokerEvidence(config, env, params) };
}

const unpack = item => JSON.parse(item.receipt.stdout);

test("triage verifies broker inventory, ISR, named partitions and lag via gated literal reads", async t => {
  const { config, calls, env } = await mock(t);
  const commands = [];
  const report = await triage({ cluster, text: "lag", group_id: "readers", topic: "orders" },
    { config, noLlm: true, cite: true, verifierFetch: async () => { throw new Error("offline"); }, execImpl: async (bin, args) => {
      commands.push([bin, ...args]);
      return { stdout: '{"items":[]}' };
    } });
  assert.ok(commands.every(c => c[0] === "kubectl" && c.includes("isolated") && !c.some(x => /secret|exec|delete|patch|apply/i.test(x))));
  assert.match(report.markdown, /total_lag=7/);
  assert.ok(report.observedCollectors.includes("ksre:collector/inspect-isr-status"));
  assert.ok(report.observedCollectors.includes("ksre:collector/inspect-consumer-group-state"));
  assert.doesNotMatch(JSON.stringify(report), /canary|Consumer lag was not read/);
  assert.deepEqual(calls.map(c => c.method), ["initialize", "notifications/initialized", ...Array(4).fill("tools/call")]);
  assert.deepEqual(calls.slice(2).map(c => c.params), [
    ["list_brokers", { cluster }], ["find_under_replicated_partitions", { cluster_name: cluster }],
    ["get_partitions", { cluster, topic: "orders" }], ["describe_consumer_group", { cluster, group_id: "readers" }],
  ].map(([name, args]) => ({ name, arguments: { ...args, limit: 1000, offset: 0 } })));
  const items = report.brokerReceipts;
  const outbox = await mkdtemp(join(tmpdir(), "broker-test-"));
  t.after(() => rm(outbox, { recursive: true, force: true }));
  const [delivery] = await deliver(report, { outbox });
  assert.deepEqual(JSON.parse(await readFile(delivery.receiptsFile, "utf8")).receipts, items);
  assert.doesNotMatch(report.markdown, /current_offset|expectedBrokers/);
  for (const [i, item] of items.entries()) {
    assert.equal(item.receiptHash, receiptHash(item.receipt));
    assert.equal(item.predecessor_receipt_hash, items[i - 1]?.receiptHash ?? null);
    assert.ok(Buffer.byteLength(JSON.stringify(item)) <= 16384);
  }
  assert.equal(unpack(items[0]).broker_count, 1);
  assert.equal(unpack(items[0]).time_source, "request_start");
  assert.equal(unpack(items[1]).urp_count, 1);
  assert.equal(unpack(items[2]).offline_partitions, 1);
  const lag = items[3].receipt;
  const verify = data => verifyCollectorReceipt("ksre:collector/inspect-consumer-group-state",
    { ...lag, stdout: JSON.stringify(data) }, environmentScope(env, report.brokerRunId), { group_id: "readers" });
  assert.ok(verify(unpack(items[3])));
  for (const patch of [{ identity: null }, { collected_at: "2000-01-01" }, { environment: "other" }, { total_lag: 0 }]) {
    assert.equal(verify({ ...unpack(items[3]), ...patch }), false);
  }
});

test("no group or topic means discovery only and unknown lag", async t => {
  const { replies, calls, run } = await mock(t);
  replies.find_under_replicated_partitions = page();
  const result = await run();
  assert.equal(unpack(result.receipts[1]).urp_count, 0);
  assert.deepEqual(calls.slice(2).map(c => c.params.name), ["list_brokers", "find_under_replicated_partitions", "list_consumer_groups"]);
  assert.match(result.gaps.join(), /lag unknown/);
});

for (const [name, change] of Object.entries({
  missing: m => delete m.env.brokerMcp,
  gate: m => m.binding.cluster = "secret",
  remote: m => m.binding.url = "http://example.invalid/mcp",
  authSource: m => m.binding.tokenEnv = "SLACK_TOKEN",
  badTarget: m => m.binding.cluster = "$(cmd)",
  unbound: m => delete m.binding.expectedBrokers,
  ambiguous: m => m.config.environments.push({ ...m.env, name: "second" }),
})) test("no dispatch for " + name, async t => {
  const m = await mock(t);
  change(m);
  const result = await m.run();
  assert.equal(m.calls.length, 0);
  assert.ok(result.receipts.every(item => unpack(item).status === "unknown"));
  if (name === "gate") assert.match(result.gaps[0], /gate refused/);
});

for (const [name, change] of Object.entries({
  mismatch: m => m.replies.list_brokers.items[0].host = "foreign",
  empty: m => m.replies.list_brokers = page(),
  wrongCluster: m => m.replies.list_brokers.items[0].cluster = "other",
  auth: m => m.replies.list_brokers = "auth",
  timeout: m => { m.binding.timeoutMs = 50; m.replies.list_brokers = "hang"; },
  transport: m => m.binding.url = "http://127.0.0.1:65536/mcp",
  stale: m => m.replies.list_brokers.collected_at = "2001-01-01",
  partial: m => m.replies.list_brokers.truncated = true,
  malformed: m => m.replies.list_brokers.total = 0,
})) test("unknown and no subsequent tools for " + name, async t => {
  const m = await mock(t);
  change(m);
  const result = await m.run();
  assert.ok(m.calls.length <= 3);
  assert.equal(result.observed.length, 0);
  assert.ok(result.receipts.every(item => unpack(item).status === "unknown"));
  assert.doesNotMatch(JSON.stringify(result), /canary|broker_count|urp_count|total_lag/);
});

test("lag requires complete, consistent, bounded offsets", async t => {
  const { replies, run } = await mock(t);
  const many = Array.from({ length: 200 }, (_, partition) => ({ ...offset, partition }));
  for (const patch of [{ total_lag: 0 }, { offsets: page() }, { offsets: page({ ...offset, lag: null }) },
    { offsets: { ...page(offset), next: 1 } }, { offsets: page(...many), total_lag: 1400 }]) {
    replies.describe_consumer_group = { ...group, ...patch };
    const result = await run({ group_id: "readers" });
    assert.equal(unpack(result.receipts.at(-1)).status, "unknown");
    assert.doesNotMatch(JSON.stringify(result), /total_lag|canary/);
  }
});

test("failed URP and invalid incident targets never substitute a zero or another tool", async t => {
  const { replies, calls, run } = await mock(t);
  replies.find_under_replicated_partitions.items[0].offline = false;
  const bad = await run({ topic: "orders" });
  assert.equal(unpack(bad.receipts[1]).status, "unknown");
  assert.deepEqual(bad.checks, []);
  assert.equal(calls.length, 6);
  replies.find_under_replicated_partitions = page();
  for (const params of [{ group_id: "" }, { group_id: "secret" }, { group_id: "x;delete" }, { topic: null }, { topic: "a b" }]) {
    calls.length = 0;
    const result = await run(params);
    const expected = ["list_brokers", "find_under_replicated_partitions"];
    if ("topic" in params) expected.push("list_consumer_groups");
    assert.deepEqual(calls.slice(2).map(c => c.params.name), expected);
    assert.equal(unpack(result.receipts[2]).status, "unknown");
  }
});

test("zero lag requires an actual committed offset and equal log end", async t => {
  const { replies, run } = await mock(t);
  replies.describe_consumer_group = { ...group, total_lag: 0, offsets: page({ ...offset, current_offset: 9, lag: 0 }) };
  const result = await run({ group_id: "readers" });
  assert.equal(unpack(result.receipts.at(-1)).total_lag, 0);
});

test("two of three pinned brokers keep identity and independent reads, never pod health", async t => {
  const { binding, replies, run, env } = await mock(t);
  binding.expectedBrokers = [[3, "third", 9092], [1, "broker", 9092], [2, "second", 9092]];
  replies.list_brokers = page({ cluster, broker_id: 3, host: "third", port: 9092 }, ...replies.list_brokers.items);
  const { receipts, runId } = await run({ topic: "orders", group_id: "readers" });
  const [inventory, urp, topic, lag] = receipts.map(unpack);
  assert.equal(inventory.broker_count, 2);
  assert.equal(inventory.expected_broker_count, 3);
  assert.deepEqual(inventory.missing_broker_ids, [2]);
  assert.equal(inventory.identity, createHash("sha256").update('[[1,"broker",9092],[2,"second",9092],[3,"third",9092]]').digest("hex"));
  assert.equal(urp.urp_count, 1);
  assert.equal(topic.offline_partitions, 1);
  assert.equal(lag.total_lag, 7);
  assert.equal(verifyCollectorReceipt("ksre:collector/inspect-broker-health", receipts[0].receipt, environmentScope(env, runId)), false);
});

test("one unexpected tuple among pinned brokers stops dispatch", async t => {
  const { replies, calls, run } = await mock(t);
  replies.list_brokers = page(...replies.list_brokers.items, { cluster, broker_id: 3, host: "other", port: 9092 });
  const result = await run({ group_id: "readers" });
  assert.equal(calls.length, 3);
  assert.ok(result.receipts.every(item => unpack(item).status === "unknown"));
});

test("different aliases and IDs cannot share a pinned endpoint", async t => {
  const { config, env, binding, calls, run } = await mock(t);
  config.environments.push({ ...env, name: "second", brokerMcp: { ...binding, cluster: "other",
    expectedBrokers: [[5, "BROKER.", 9092]] } });
  assert.equal((await run()).observed.length, 0);
  assert.equal(calls.length, 0);
});

test("partial cluster ISR page does not suppress independent topic and lag reads", async t => {
  const { replies, run } = await mock(t);
  replies.find_under_replicated_partitions.truncated = true;
  const result = await run({ group_id: "readers", topic: "orders" });
  const [, urp, topic, lag] = result.receipts.map(unpack);
  assert.equal(urp.status, "unknown");
  assert.equal(topic.urp_count, 1);
  assert.equal(lag.total_lag, 7);
  assert.deepEqual(result.checks, ["ksre:collector/inspect-consumer-group-state"]);
});

test("offset errors and conflicting metadata invalidate lag", async t => {
  const { replies, run } = await mock(t);
  for (const offsets of [page({ ...offset, error: "password=canary" }), page({ ...offset, cluster: "other" }),
    { ...page(offset), cluster: "other" }, { ...page(offset), cluster_name: "other" }]) {
    replies.describe_consumer_group = { ...group, offsets };
    const result = await run({ group_id: "readers" });
    assert.equal(unpack(result.receipts.at(-1)).status, "unknown");
    assert.doesNotMatch(JSON.stringify(result), /canary|total_lag/);
  }
});

test("a 55 second old group read has only five seconds left on replay", async t => {
  const { replies, run, env } = await mock(t);
  const now = Date.now();
  const stamp = new Date(now - 55000).toISOString();
  replies.describe_consumer_group.collected_at = stamp;
  const { receipts, runId } = await run({ group_id: "readers" });
  const item = receipts.at(-1);
  assert.equal(unpack(item).collected_at, stamp);
  assert.equal(unpack(item).time_source, "server");
  const held = () => verifyCollectorReceipt("ksre:collector/inspect-consumer-group-state",
    item.receipt, environmentScope(env, runId), { group_id: "readers" });
  assert.ok(held());
  t.mock.method(Date, "now", () => now + 6000);
  assert.equal(held(), false);
});

test("offset page and row group IDs must agree with the requested group", async t => {
  const { replies, run } = await mock(t);
  for (const offsets of [{ ...page(offset), group_id: "other" }, page({ ...offset, group_id: "other" })]) {
    replies.describe_consumer_group = { ...group, offsets };
    const result = await run({ group_id: "readers" });
    assert.equal(unpack(result.receipts.at(-1)).status, "unknown");
    assert.doesNotMatch(JSON.stringify(result), /total_lag|inspect-consumer-group-state/);
  }
  replies.describe_consumer_group.offsets = { ...page({ ...offset, group_id: "readers" }), group_id: "readers" };
  assert.equal(unpack((await run({ group_id: "readers" })).receipts.at(-1)).total_lag, 7);
});

test("explicit replication cluster conflicts stop every later read, even on incomplete pages", async t => {
  const { calls, replies, run } = await mock(t);
  for (const response of [{ ...page(), cluster: "other" }, page({ ...partition, cluster: "other" }),
    { ...page({ ...partition, cluster_name: "other" }), truncated: true }]) {
    calls.length = 0;
    replies.find_under_replicated_partitions = response;
    const result = await run({ group_id: "readers", topic: "orders" });
    assert.deepEqual(calls.slice(2).map(c => c.params.name), ["list_brokers", "find_under_replicated_partitions"]);
    assert.ok(result.receipts.slice(1).every(item => unpack(item).status === "unknown" && unpack(item).identity === null));
    assert.deepEqual(result.checks, []);
  }
});

test("the broker server alone restricts the gate to five exact reads with literal parameters", () => {
  const gate = (leaf, args, server = "kafka-brokers-mcp") =>
    enforceTool(`mcp__${server}__${leaf}`, [], { arguments: args }).action;
  const args = { cluster, limit: 1000, offset: 0 };
  for (const [tool, valid] of Object.entries({
    list_brokers: args, list_consumer_groups: args, get_partitions: { ...args, topic: "orders" },
    describe_consumer_group: { ...args, group_id: "readers" },
    find_under_replicated_partitions: { cluster_name: cluster, limit: 1000, offset: 0 },
  })) {
    assert.equal(gate(tool, valid), "allow");
    for (const invalid of [{}, { ...valid, action: "reset_offsets" }, { ...valid, limit: "1000" }, { ...valid, offset: -1 }]) {
      assert.notEqual(gate(tool, invalid), "allow");
    }
  }
  for (const leaf of ["get_unlisted", "list_topics", "get_partitions", "reset_offsets", "delete_topic", "produce"]) {
    assert.notEqual(gate(leaf, args), "allow");
  }
  assert.equal(gate("list_topics", args, "another"), "allow");
});

test("v1.1.0 dual content, group coordinator and metadata match a pinned session", async t => {
  const { wire, replies, run } = await mock(t);
  wire.dual = true;
  wire.version = "v1.1.0";
  replies.list_brokers.items[0].rack = null;
  Object.assign(replies.find_under_replicated_partitions.items[0], { missing_replicas: 1, replication_factor: 2 });
  delete replies.get_partitions.items[0].offline;
  delete replies.get_partitions.items[0].under_replicated;
  Object.assign(replies.describe_consumer_group, { state: "STABLE", type: "CLASSIC", partition_assignor: "range",
    members: [{ member_id: "a", client_id: "b", client_host: "c", assignments: [{ topic: "orders", partition: 0 }] }],
    member_count: 1 });
  const result = await run({ topic: "orders", group_id: "readers" });
  assert.deepEqual(result.gaps, []);
  assert.equal(result.checks.length, 2);
  assert.equal(unpack(result.receipts.at(-1)).total_lag, 7);
  Object.assign(replies.list_consumer_groups.items[0], { state: "STABLE", is_simple_consumer_group: false });
  assert.equal(unpack((await run()).receipts.at(-1)).group_count, 1);
});

test("unlabelled group data needs an exact pinned coordinator", async t => {
  const { replies, run } = await mock(t);
  for (const coordinator of [undefined, null, { id: 2, host: "broker", port: 9092 },
    { id: 1, host: "foreign", port: 9092 }, { id: 1, host: "broker", port: 9093 }]) {
    replies.describe_consumer_group.coordinator = coordinator;
    const result = await run({ group_id: "readers" });
    assert.equal(unpack(result.receipts.at(-1)).identity, null);
    assert.doesNotMatch(JSON.stringify(result), /total_lag|inspect-consumer-group-state/);
  }
});

test("malformed wire data never establishes a broker identity", async t => {
  const { wire, replies, run } = await mock(t);
  for (const transform of [
    message => message.replace('"truncated":false', '"truncated":true,"truncated":false'),
    message => message.replace('"truncated":false', '"extra":true,"truncated":false'),
    message => message.replace('"version":"1.1.0"', '"version":["1.1.0"]'),
    message => message.replace('"broker_id":1', '"broker_id":[1]'),
    message => message.replace('"broker_id":1', '"rack":42,"broker_id":1'),
  ]) {
    wire.transform = transform;
    assert.equal((await run()).observed.length, 0);
  }
  wire.transform = null;
  replies.list_brokers.items[0].unexpected = true;
  assert.equal((await run()).observed.length, 0);
});

test("conflicting identity metadata wins over partial replication pages", async t => {
  const { calls, replies, run } = await mock(t);
  for (const key of ["identity", "kafka_cluster", "cluster_id", "clusterName", "namespace", "kubeContext"]) {
    for (const row of [true, false]) {
      calls.length = 0;
      const data = page({ ...partition });
      data.truncated = true;
      (row ? data.items[0] : data)[key] = "foreign";
      replies.find_under_replicated_partitions = data;
      const result = await run({ topic: "orders", group_id: "readers" });
      assert.equal(calls.length, 4);
      assert.equal(unpack(result.receipts[1]).identity, null);
    }
  }
});

test("contradictory partition error is unknown, real offline remains measurable", async t => {
  const { replies, run } = await mock(t);
  replies.get_partitions.items[0] = { ...partition, leader: 1, offline: false, error: "request failed" };
  const failed = await run({ topic: "orders" });
  assert.equal(unpack(failed.receipts[2]).status, "unknown");
  assert.doesNotMatch(failed.receipts[2].receipt.stdout, /offline_partitions|request failed/);
  replies.get_partitions.items[0] = { ...partition, error: "offline" };
  assert.equal(unpack((await run({ topic: "orders" })).receipts[2]).offline_partitions, 1);
  replies.get_partitions.items[0].leader = 1;
  assert.equal(unpack((await run({ topic: "orders" })).receipts[2]).offline_partitions, 1);
});

test("receipts require independent current run, context, namespace, cluster, and inventory", async t => {
  const { run, env } = await mock(t);
  const first = await run({ group_id: "readers" });
  const second = await run({ group_id: "readers" });
  for (const [i, collector, params] of [[1, "inspect-isr-status", {}], [2, "inspect-consumer-group-state", { group_id: "readers" }]]) {
    const held = (target, id) => verifyCollectorReceipt("ksre:collector/" + collector,
      first.receipts[i].receipt, environmentScope(target, id), params);
    assert.ok(held(env, first.runId));
    assert.equal(held(env), false);
    assert.equal(held(env, second.runId), false);
    for (const patch of [{ name: "other" }, { namespace: "other" }, { kafka: "other" }, { kubeContext: "other" },
      { brokerMcp: { ...env.brokerMcp, cluster: "other" } },
      { brokerMcp: { ...env.brokerMcp, expectedBrokers: [[1, "other", 9092]] } }]) {
      assert.equal(held({ ...env, ...patch }, first.runId), false);
    }
  }
});

test("a previous session's exact replies cannot be replayed as fresh evidence", async t => {
  const { wire, run } = await mock(t);
  const bodies = [];
  wire.transform = message => { bodies.push(message); return message; };
  assert.equal((await run({ group_id: "readers" })).checks.length, 2);
  wire.transform = () => bodies.shift();
  const result = await run({ group_id: "readers" });
  assert.deepEqual(result.observed, []);
  assert.deepEqual(result.checks, []);
});

test("foreign group or inventory fields stop dispatch on either replication tool before pagination checks", async t => {
  const { calls, replies, run } = await mock(t);
  for (const tool of ["find_under_replicated_partitions", "get_partitions"]) {
    for (const key of ["group_id", "groupId", "expected_inventory", "brokerSha256", "broker_sha256"]) {
      for (const shape of ["page", "row", "truncated"]) {
        calls.length = 0;
        const data = page({ ...partition });
        data.truncated = shape === "truncated";
        (shape === "row" ? data.items[0] : data)[key] = key.startsWith("group") ? "foreign" : "0".repeat(64);
        replies[tool] = data;
        const result = await run({ topic: "orders", group_id: "readers" });
        assert.equal(calls.at(-1).params.name, tool);
        assert.equal(unpack(result.receipts.at(-1)).identity, null);
        assert.doesNotMatch(JSON.stringify(result), /total_lag|inspect-consumer-group-state/);
      }
    }
    replies[tool] = structuredClone(results[tool]);
  }
});
