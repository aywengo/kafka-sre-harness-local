import { isDeepStrictEqual } from "node:util";
import { createHash } from "node:crypto";
import { request } from "node:http";
import { enforceTool, listEnvironments } from "./environments.mjs";
import { environmentScope, receiptHash, validateCollectorParams, verifyCollectorReceipt } from "./diagnostic-plan.mjs";
import { scrubText } from "./scrub.mjs";
import { AGE, LIMIT, SOURCE, collectors, literal, natural, validLag } from "./broker-receipt.mjs";

class ReadFailure extends Error {}

function requireRead(ok, reason = "invalid response") {
  if (!ok) throw new ReadFailure(reason);
}

// Direct HTTP avoids ambient proxies, redirects, cookies and auth defaults.
function session(url, signal, token) {
  let id = 0;
  let sessionId;
  const protocolVersion = "2025-06-18";
  async function rpc(method, params, notify = false) {
    signal.throwIfAborted();
    const body = JSON.stringify({ jsonrpc: "2.0", ...(!notify && { id: ++id }), method, params });
    const headers = {
      "Content-Type": "application/json", Accept: "application/json, text/event-stream",
      ...(token && { Authorization: `Bearer ${token}` }),
      ...(sessionId && { "Mcp-Session-Id": sessionId }),
      ...(method !== "initialize" && { "MCP-Protocol-Version": protocolVersion }),
    };
    const response = await new Promise((resolve, reject) => {
      request(url, { method: "POST", headers, signal, agent: false }, resolve).on("error", reject).end(body);
    });
    try {
      requireRead(response.statusCode === (notify ? 202 : 200), "HTTP request refused");
      if (notify) return;
      const sid = response.headers["mcp-session-id"];
      if (method === "initialize") sessionId = sid;
      else requireRead(!sid || sid === sessionId);
      const chunks = [];
      let size = 0;
      for await (const chunk of response) {
        size += chunk.length;
        requireRead(size <= 1024 * 1024);
        chunks.push(chunk);
      }
      const text = Buffer.concat(chunks).toString();
      const type = response.headers["content-type"]?.split(";")[0];
      requireRead(type === "application/json" || type === "text/event-stream");
      const messages = type === "application/json" ? [text] : text.split(/\r?\n/).filter(s => /^data:\s*\S/.test(s)).map(s => s.slice(5));
      requireRead(messages.length === 1);
      const msg = JSON.parse(messages[0]);
      requireRead(msg.jsonrpc === "2.0" && msg.id === id && !msg.error && msg.result && !msg.result.isError);
      return msg.result;
    } finally { response.destroy(); }
  }
  return async (name, args) => {
    if (!id) {
      const init = await rpc("initialize", { protocolVersion, capabilities: {}, clientInfo: { name: "kafka-sre", version: "1" } });
      requireRead(init.protocolVersion === protocolVersion && init.serverInfo?.name === "Kafka Brokers MCP Server"
        && /^v?1\.1\.0$/.test(init.serverInfo.version), "server identity mismatch");
      await rpc("notifications/initialized", {}, true);
    }
    const result = await rpc("tools/call", { name, arguments: args });
    if (result.structuredContent) return result.structuredContent;
    requireRead(result.content?.length === 1 && result.content[0].type === "text");
    return JSON.parse(result.content[0].text);
  };
}

function pageItems(page, cluster) {
  requireRead(page && !page.error && Array.isArray(page.items) && page.limit === 1000 && page.offset === 0
    && page.truncated === false && page.next === null && page.total === page.items.length && page.total <= page.limit,
  "incomplete page");
  for (const row of page.items) requireRead(row && row.cluster === cluster, "cluster mismatch");
  return page.items;
}

function unique(values) {
  return new Set(values).size === values.length;
}

function normalize(tool, data, binding, params) {
  const { cluster } = binding;
  requireRead(data && !data.error && !data.errors && (data.cluster === undefined || data.cluster === cluster));
  if (data.collected_at !== undefined) {
    const age = typeof data.collected_at === "string" ? Date.now() - Date.parse(data.collected_at) : NaN;
    requireRead(age >= 0 && age <= AGE, "stale evidence");
  }
  if (tool === "describe_consumer_group") {
    requireRead(data.group_id === params.group_id && !data.truncated);
    const offsets = pageItems(data.offsets, undefined).map(({ topic, partition, current_offset, log_end_offset, lag }) =>
      ({ topic, partition, current_offset, log_end_offset, lag }));
    const lag = { ...params, total_lag: data.total_lag, offsets };
    requireRead(validLag(lag));
    return lag;
  }
  const rows = pageItems(data, cluster);
  if (tool !== "get_partitions" && tool !== "find_under_replicated_partitions") requireRead(rows.every(row => !row.error));
  if (tool === "list_brokers") {
    requireRead(rows.length && unique(rows.map(r => r.broker_id)));
    const brokers = rows.map(({ broker_id, host, port }) => {
      requireRead(natural(broker_id) && literal(host) && natural(port) && port > 0 && port <= 65535);
      return [broker_id, host, port];
    }).sort((a, b) => a[0] - b[0]);
    const identity = createHash("sha256").update(JSON.stringify(brokers)).digest("hex");
    requireRead(identity === binding.brokerSha256, "broker identity mismatch");
    return { broker_count: rows.length };
  }
  if (tool === "list_consumer_groups") {
    requireRead(rows.every(r => literal(r.group_id)) && unique(rows.map(r => r.group_id)));
    return { group_count: rows.length };
  }
  const named = tool === "get_partitions";
  requireRead(!named || rows.length);
  requireRead(unique(rows.map(r => JSON.stringify([r.topic, r.partition_id]))));
  let urp_count = 0;
  let offline_partitions = 0;
  for (const row of rows) {
    const { replicas, in_sync_replicas: isr, leader, error } = row;
    requireRead(literal(row.topic) && (!named || (row.topic === params.topic && row.partition_id < rows.length)) && natural(row.partition_id)
      && Array.isArray(replicas) && replicas.length && replicas.every(natural) && unique(replicas)
      && Array.isArray(isr) && unique(isr) && isr.every(n => replicas.includes(n))
      && (leader === -1 || replicas.includes(leader)) && (error === null || typeof error === "string" && error.length));
    const under = isr.length < replicas.length;
    const offline = leader === -1 || error !== null;
    requireRead(named || ((under || offline) && row.under_replicated === under && row.offline === offline));
    if (under) urp_count++;
    if (offline) offline_partitions++;
  }
  return { ...params, urp_count, offline_partitions };
}

function pack(data, previous) {
  const receipt = { return_code: data.status === "observed" ? 0 : 1, stdout: JSON.stringify(data), stderr: "" };
  const item = { receipt, receiptHash: receiptHash(receipt), predecessor_receipt_hash: previous?.receiptHash ?? null };
  requireRead(Buffer.byteLength(JSON.stringify(item)) <= LIMIT && scrubText(receipt.stdout) === receipt.stdout, "unsafe or oversized receipt");
  return item;
}

export async function collectBrokerEvidence(config, environment, { group_id, topic } = {}) {
  const environments = listEnvironments(config);
  const scope = environmentScope(environment);
  const configured = environments.find(e => e.name === environment.name);
  const binding = configured?.brokerMcp;
  const receipts = [];
  const observed = [];
  const gaps = [];
  const checks = [];
  const reads = [
    ["list_brokers", {}],
    ["find_under_replicated_partitions", {}],
    ...(topic !== undefined ? [["get_partitions", { topic }]] : []),
    group_id === undefined ? ["list_consumer_groups", {}] : ["describe_consumer_group", { group_id }],
  ];
  let identity = null;
  let call;
  let signal;
  let blocked;
  for (const [tool, params] of reads) {
    const base = { source: SOURCE, tool, environment: literal(environment.name) ? environment.name : "unknown" };
    try {
      requireRead(!blocked, blocked);
      if (!call) {
        requireRead(scope.ok && isDeepStrictEqual(scope, environmentScope(configured)) && literal(environment.name) && literal(scope.kafka) && binding?.server === SOURCE
          && literal(binding.cluster) && typeof binding.brokerSha256 === "string" && /^[a-f0-9]{64}$/.test(binding.brokerSha256)
          && typeof binding.url === "string" && /^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}\/mcp$/.test(binding.url)
          && Object.keys(binding).every(k => ["server", "cluster", "brokerSha256", "url", "timeoutMs", "tokenEnv"].includes(k))
          && environments.filter(e => e.brokerMcp?.url === binding.url && e.brokerMcp.cluster === binding.cluster).length === 1,
        "missing or ambiguous binding");
        const timeout = binding.timeoutMs ?? 10000;
        requireRead(natural(timeout) && timeout > 0 && timeout <= 10000, "invalid timeout");
        let token;
        if (binding.tokenEnv !== undefined) {
          requireRead(typeof binding.tokenEnv === "string" && /^KAFKA_BROKERS_READONLY_[A-Z0-9_]+_TOKEN$/.test(binding.tokenEnv)
            && !/SLACK|WEBHOOK|ADMIN/.test(binding.tokenEnv), "invalid credential reference");
          token = process.env[binding.tokenEnv];
          requireRead(token && /^[A-Za-z0-9._~+\/-]+=*$/.test(token), "missing credential");
        }
        signal = AbortSignal.timeout(timeout);
        call = session(binding.url, signal, token);
      }
      requireRead(validateCollectorParams(params).ok && Object.values(params).every(literal), "invalid target");
      const args = { [tool === "find_under_replicated_partitions" ? "cluster_name" : "cluster"]: binding.cluster,
        ...params, limit: 1000, offset: 0 };
      const gate = enforceTool(`mcp__${SOURCE}__${tool}`, environments, { arguments: args });
      requireRead(gate.kind === "read" && gate.action === "allow" && gate.allow, "gate refused");
      const raw = await call(tool, args);
      const values = normalize(tool, raw, binding, params);
      signal.throwIfAborted();
      const data = { ...base, namespace: scope.namespace, kafka_cluster: scope.kafka, cluster: binding.cluster,
        identity: binding.brokerSha256, collected_at: new Date().toISOString(), status: "observed", ...values };
      const item = pack(data, receipts.at(-1));
      const collector = collectors[tool];
      if (collector) requireRead(verifyCollectorReceipt(collector, item.receipt, scope, params));
      receipts.push(item);
      identity = data.identity;
      // Neither inventory nor a single topic establishes overall broker health or ISR.
      if (tool === "describe_consumer_group" || tool === "find_under_replicated_partitions") checks.push(collector);
      const summary = Object.entries(values).filter(([key]) => key !== "offsets").map(([k, v]) => `${k}=${v}`).join(", ");
      observed.push(`${SOURCE} ${tool} ${summary}`);
      if (tool === "list_consumer_groups") gaps.push("Consumer lag unknown. Supply group_id to measure lag.");
    } catch (error) {
      const reason = signal?.aborted ? "timeout" : error instanceof ReadFailure ? error.message : "transport or response failed";
      blocked = "previous read failed";
      gaps.push(`${SOURCE} ${tool} unknown (${reason}).`);
      receipts.push(pack({ ...base, identity, status: "unknown", collected_at: new Date().toISOString(), reason }, receipts.at(-1)));
    }
  }
  return { receipts, observed, checks, gaps };
}
