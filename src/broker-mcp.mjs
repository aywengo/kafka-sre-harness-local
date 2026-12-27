import { isDeepStrictEqual } from "node:util";
import { request } from "node:http";
import { enforceTool, listEnvironments } from "./environments.mjs";
import { environmentScope, receiptHash, validateCollectorParams, verifyCollectorReceipt } from "./diagnostic-plan.mjs";
import { scrubText } from "./scrub.mjs";
import { AGE, LIMIT, SOURCE, collectors, inventory, literal, natural, validLag } from "./broker-receipt.mjs";

class ReadFailure extends Error {}
class IdentityFailure extends ReadFailure {}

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

// Keep the oldest timestamp that contributed to a measurement. A group
// response has a second envelope around the page of offsets.
function measurement(raw, cluster, tool, params, started) {
  const page = tool === "describe_consumer_group" ? raw?.offsets : raw;
  // Check identity first, even on a truncated or malformed page. A different
  // cluster invalidates the session, while a bad reading only loses one tool.
  const entries = [raw, page, ...(Array.isArray(page?.items) ? page.items : [])];
  for (const entry of entries) {
    if (!entry || typeof entry !== "object") continue;
    for (const key of ["cluster", "cluster_name"]) {
      if (key in entry && entry[key] !== cluster) throw new IdentityFailure("cluster mismatch");
    }
  }
  requireRead(page && Array.isArray(page.items) && page.limit === 1000 && page.offset === 0
    && page.truncated === false && page.next === null && page.total === page.items.length && page.total <= page.limit,
  "incomplete page");
  let time = Infinity;
  for (const entry of entries) {
    requireRead(entry && typeof entry === "object" && !Array.isArray(entry));
    if (tool === "describe_consumer_group" && "group_id" in entry) {
      requireRead(entry.group_id === params.group_id, "group mismatch");
    }
    if ("collected_at" in entry) {
      const stamp = typeof entry.collected_at === "string" ? Date.parse(entry.collected_at) : NaN;
      requireRead(stamp <= Date.now() && Date.now() - stamp <= AGE, "stale evidence");
      time = Math.min(time, stamp);
    }
    requireRead(entry.errors == null);
    if (entry === raw || entry === page || !["find_under_replicated_partitions", "get_partitions"].includes(tool)) {
      requireRead(entry.error == null);
    }
  }
  if (tool !== "describe_consumer_group") requireRead(page.items.every(r => r.cluster === cluster), "cluster mismatch");
  return { rows: page.items, collected_at: new Date(Number.isFinite(time) ? time : started).toISOString() };
}

function unique(values) {
  return new Set(values).size === values.length;
}

function normalize(tool, data, rows, pins, params) {
  if (tool === "describe_consumer_group") {
    requireRead(data.group_id === params.group_id && !data.truncated);
    const offsets = rows.map(({ topic, partition, current_offset, log_end_offset, lag }) =>
      ({ topic, partition, current_offset, log_end_offset, lag }));
    const lag = { ...params, total_lag: data.total_lag, offsets };
    requireRead(validLag(lag));
    return lag;
  }
  if (tool === "list_brokers") {
    const live = new Set();
    requireRead(rows.length > 0, "empty broker inventory");
    for (const { broker_id, host, port } of rows) {
      const expected = pins.byId.get(broker_id);
      requireRead(expected && expected[1] === host && expected[2] === port && !live.has(broker_id), "broker identity mismatch");
      live.add(broker_id);
    }
    return {
      broker_count: live.size,
      expected_broker_count: pins.byId.size,
      missing_broker_ids: [...pins.byId.keys()].filter(id => !live.has(id)).sort((a, b) => a - b),
    };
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
  const pins = inventory(binding?.expectedBrokers);
  let identity = null;
  let identityTime;
  let call;
  let signal;
  let blocked;
  for (const [tool, params] of reads) {
    const base = { source: SOURCE, tool, environment: literal(environment.name) ? environment.name : "unknown" };
    try {
      requireRead(!blocked, blocked);
      if (!call) {
        requireRead(scope.ok && isDeepStrictEqual(scope, environmentScope(configured)) && literal(environment.name) && literal(scope.kafka) && binding?.server === SOURCE
          && literal(binding.cluster) && pins
          && typeof binding.url === "string" && /^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}\/mcp$/.test(binding.url)
          && Object.keys(binding).every(k => ["server", "cluster", "expectedBrokers", "url", "timeoutMs", "tokenEnv"].includes(k))
          && environments.filter(e => e.brokerMcp?.url === binding.url && e.brokerMcp.cluster === binding.cluster).length === 1,
        "missing or ambiguous binding");
        for (const other of environments) {
          if (other === configured || !other.brokerMcp) continue;
          const peers = inventory(other.brokerMcp.expectedBrokers);
          requireRead(peers && ![...peers.endpoints].some(endpoint => pins.endpoints.has(endpoint)), "ambiguous broker inventory");
        }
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
      const started = Date.now();
      if (identity) requireRead(started - Date.parse(identityTime) <= AGE, "stale identity");
      const raw = await call(tool, args);
      const { rows, collected_at } = measurement(raw, binding.cluster, tool, params, started);
      const values = normalize(tool, raw, rows, pins, params);
      signal.throwIfAborted();
      if (identity) requireRead(Date.now() - Date.parse(identityTime) <= AGE, "stale identity");
      const data = { ...base, namespace: scope.namespace, kafka_cluster: scope.kafka, cluster: binding.cluster,
        identity: pins.digest, identity_collected_at: identityTime ?? collected_at, collected_at, status: "observed", ...values };
      const item = pack(data, receipts.at(-1));
      const collector = collectors[tool];
      if (collector) requireRead(verifyCollectorReceipt(collector, item.receipt, scope, params));
      receipts.push(item);
      if (tool === "list_brokers") {
        identity = data.identity;
        identityTime = collected_at;
      }
      // Neither inventory nor a single topic establishes overall broker health or ISR.
      if (tool === "describe_consumer_group" || tool === "find_under_replicated_partitions") checks.push(collector);
      const summary = Object.entries(values).filter(([key]) => key !== "offsets").map(([k, v]) => `${k}=${Array.isArray(v) ? JSON.stringify(v) : v}`).join(", ");
      observed.push(`${SOURCE} ${tool} ${summary}`);
      if (tool === "list_consumer_groups") gaps.push("Consumer lag unknown. Supply group_id to measure lag.");
    } catch (error) {
      const reason = signal?.aborted ? "timeout" : error instanceof ReadFailure ? error.message : "transport or response failed";
      if (error instanceof IdentityFailure) identity = null;
      if (!identity) blocked = "broker identity unknown";
      gaps.push(`${SOURCE} ${tool} unknown (${reason}).`);
      receipts.push(pack({ ...base, identity, status: "unknown", collected_at: new Date().toISOString(), reason }, receipts.at(-1)));
    }
  }
  return { receipts, observed, checks, gaps };
}
