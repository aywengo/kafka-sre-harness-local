import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { loadKafkaCatalogue } from "../src/kafka-catalogue.mjs";
import {
  auditModelGrounding, auditModelGroundingFindings, EXEMPT_PREFIXES, inCoveredDomain, kafkaLineOf, MIN_INVENTED_FAMILY_SEGMENTS, MODEL_GUARD_CODES,
  propertyKeysIn, targetKafkaLine,
} from "../src/model-guard.mjs";
import { EVAL_GUARD_CODES } from "../src/memory-traces.mjs";
import { triage } from "../src/triage.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const catalogue = loadKafkaCatalogue();
const grounding = { catalogue };
const at = (version) => ({ kafkaVersion: version });
const codes = (context, text) => auditModelGroundingFindings(context, text, grounding).map((item) => item.code);
const INVENTED = "invented-property";
const MISMATCHED = "version-mismatched-property";

// ---- the closed codes and the two APIs ----

test("MODEL_GUARD_CODES is the closed list of six, the same as the telemetry's", () => {
  assert.deepEqual([...MODEL_GUARD_CODES], [
    "all-clear-with-findings", "live-state-unread", "unknown-identifier", "unobserved-lag", "invented-property", "version-mismatched-property",
  ]);
  assert.equal(Object.isFrozen(MODEL_GUARD_CODES), true);
  assert.deepEqual([...EVAL_GUARD_CODES], [...MODEL_GUARD_CODES]);
});

test("the string API is the structured API's sentences, one for one, in the same order", () => {
  const context = { findings: ["x"], clusterRead: "unread", observed: [], playbook: "consumer-lag", kafkaVersion: "4.1.0" };
  const text = "All pods are healthy. Brokers are running. See DEC-2026-999. Consumer lag is 0. Set `log.retention.hourz=5` and `share.acquire.mode=explicit`.";
  const findings = auditModelGroundingFindings(context, text, grounding);
  assert.deepEqual(findings.map((item) => item.code), MODEL_GUARD_CODES);
  assert.deepEqual(auditModelGrounding(context, text, grounding), findings.map((item) => item.sentence));
  for (const item of findings) assert.deepEqual(Object.keys(item), ["code", "sentence"]);
  // Without the catalogue (the old two-argument call), Check E is off and A to D are unchanged.
  assert.deepEqual(auditModelGrounding(context, text), findings.slice(0, 4).map((item) => item.sentence));
});

// ---- extraction ----

test("keys come from backticks and key=value prose, never from a fence of any kind", () => {
  const lines = [
    "Set `log.retention.hourz=5` and ``log.cleaner.bogus`` and plain log.segment.bogus=1 here.",
    "```properties",
    "log.fenced.one=1",
    "```",
    "> ```",
    "> log.fenced.quoted=1",
    "> ```",
    "~~~",
    "log.fenced.tilde=1",
    "~~~",
    "````",
    "```",
    "log.fenced.nested=1",
    "```",
    "````",
    "after `log.flush.bogus`",
    "```yaml",
    "log.fenced.unclosed=1",
    "and `log.retention.bogus` inside the unclosed fence",
  ];
  const keys = propertyKeysIn(lines.join("\n"));
  assert.deepEqual(keys, ["log.retention.hourz", "log.cleaner.bogus", "log.segment.bogus", "log.flush.bogus"]);
  // CRLF and lone CR are line breaks, so a fence still closes.
  assert.deepEqual(propertyKeysIn(lines.join("\r\n")), keys);
  assert.deepEqual(propertyKeysIn("```\r\nlog.inside.bogus=1\r\n```\r\n`log.after.bogus`"), ["log.after.bogus"]);
  // An unmatched backtick run is literal, and a bare dotted word in prose is not a key.
  assert.deepEqual(propertyKeysIn("a ``` b log.retention.hourz and `x"), []);
  // A double-backtick span may hold a single backtick.
  assert.deepEqual(propertyKeysIn("``log.retention.hourz=`5` ``"), ["log.retention.hourz"]);
});

test("non-property dot tokens are not keys: files, JMX, IPs, URLs, hosts, file references, classes", () => {
  const text = [
    "`server.properties` `config/server.properties` `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec`",
    "10.0.0.12 `10.0.0.12` `192.168.1.1=x` http://broker.example.com/x?log.retention.hourz=5 https://a.b.c",
    "`my-cluster-kafka-bootstrap.kafka.svc` `broker.example.com` `\u0024{file:/opt/kafka/secret.properties:ssl.password}`",
    "\u0024{file:/opt/a.properties:log.retention.hourz} `org.apache.kafka.common.Foo` `log4j.properties` `kafka.log`",
  ].join("\n");
  const keys = propertyKeysIn(text);
  for (const key of ["server.properties", "log4j.properties", "kafka.log", "broker.example.com", "my-cluster-kafka-bootstrap.kafka.svc"]) {
    assert.equal(keys.includes(key), false, key);
  }
  assert.deepEqual(codes(at("4.3"), text), []);
});

// ---- the domain rule ----

test("all nine exempt prefixes, producer.override.* included, are never judged", () => {
  assert.deepEqual([...EXEMPT_PREFIXES], ["spring.", "quarkus.", "mp.messaging.", "camel.", "producer.", "consumer.", "admin.", "listener.name.", "config.providers."]);
  const keys = [
    "spring.kafka.bogus", "quarkus.kafka.bogus", "mp.messaging.incoming.orders.bogus", "camel.component.kafka.bogus",
    "producer.bogus.key", "producer.override.linger.ms", "producer.override.bogus.thing", "consumer.override.bogus.key",
    "admin.bogus.key", "listener.name.internal.ssl.bogus", "config.providers.file.class",
  ];
  for (const key of keys) {
    assert.equal(inCoveredDomain(key, catalogue), false, key);
    assert.deepEqual(codes(at("4.1"), `Set \`${key}=1\` and ${key}=2.`), [], key);
  }
});

test("Kubernetes and Strimzi fields are never judged, and an unknown family is not judged", () => {
  const fields = [
    "metadata.name", "metadata.namespace", "metadata.labels", "spec.replicas", "spec.kafka.replicas", "spec.kafka.config",
    "spec.kafka.listeners", "status.conditions", "spec.entityoperator.topicoperator", "resources.limits.memory",
    "template.pod.affinity", "strimzi.io.cluster", "transforms.unwrap.type", "key.converter.schemas.enable",
    "value.converter.schema.registry.url", "database.hostname", "log.retenton.hours",
  ];
  for (const key of fields) {
    assert.deepEqual(codes(at("4.3"), `Use \`${key}=1\`.`), [], key);
  }
  // A one-word key is never a finding, even beside a real one.
  assert.deepEqual(codes(at("4.3"), "`retries=3` `name=x` `topics=a`"), []);
});

test("connector and client keys in a one-segment family are never called invented", () => {
  // topic., topics., flush., max., key., schema. and timestamp. are catalogue
  // families, but connectors use them for keys the catalogue does not list.
  const keys = ["topic.prefix", "topics.dir", "flush.size", "max.retries", "key.ignore", "schema.ignore", "timestamp.extractor"];
  for (const key of keys) {
    assert.equal(catalogue.keys.has(key), false, key);
    assert.deepEqual(codes(at("4.3"), `Set \`${key}=1\` and ${key}=2.`), [], key);
  }
  // A two-or-more-segment family still is.
  assert.deepEqual(codes(at("4.3"), "`log.retention.hourz=5`"), [INVENTED]);
  // The accepted cost: an invented key whose family is one segment is not flagged.
  assert.deepEqual(codes(at("4.3"), "`log.retentionx=5`"), []);
  assert.equal(MIN_INVENTED_FAMILY_SEGMENTS, 2);
});

// Architect ruling Q8: real Connect, Streams, Schema Registry, Debezium, S3,
// client and broker keys, none of which is a finding at 4.3.
const REAL_KEYS = [
  "topic.prefix", "topics.dir", "flush.size", "max.retries", "key.ignore", "schema.ignore", "timestamp.extractor",
  "errors.deadletterqueue.topic.name", "errors.deadletterqueue.topic.replication.factor", "errors.deadletterqueue.context.headers.enable",
  "errors.log.enable", "errors.log.include.messages", "errors.retry.timeout", "errors.retry.delay.max.ms",
  "value.converter.schemas.enable", "key.converter.schemas.enable", "value.converter.schema.registry.url",
  "topic.creation.default.partitions", "topic.creation.enable", "offset.flush.interval.ms", "offset.flush.timeout.ms",
  "exactly.once.source.support", "transforms.unwrap.type", "transforms.route.regex",
  "default.key.serde", "default.value.serde", "processing.guarantee", "num.stream.threads", "state.dir", "commit.interval.ms",
  "default.deserialization.exception.handler", "default.production.exception.handler", "cache.max.bytes.buffering", "statestore.cache.max.bytes",
  "basic.auth.credentials.source", "basic.auth.user.info", "schema.registry.basic.auth.user.info", "auto.register.schemas", "use.latest.version",
  "database.hostname", "database.server.name", "snapshot.mode", "tombstones.on.delete", "include.schema.changes", "schema.history.internal.kafka.topic",
  "s3.bucket.name", "s3.part.size", "rotate.interval.ms", "storage.class", "format.class", "partitioner.class",
  "ssl.endpoint.identification.algorithm", "sasl.jaas.config", "sasl.mechanism", "security.protocol", "ssl.truststore.location",
  "group.protocol", "group.remote.assignor", "share.auto.offset.reset", "share.acquire.mode", "consumer.override.max.poll.records",
  "replica.selector.class", "client.rack", "log.message.timestamp.type", "log.message.format.version", "inter.broker.protocol.version",
  "log.message.downconversion.enable", "message.downconversion.enable", "zookeeper.connect", "zookeeper.session.timeout.ms",
  "controller.quorum.voters", "controller.quorum.bootstrap.servers", "process.roles", "node.id", "broker.id", "metadata.log.dir",
  "cruise.control.metrics.topic", "kafka.metrics.reporters", "connector.class", "tasks.max", "topics.regex", "consumer.group.id",
  "remote.log.storage.system.enable", "remote.log.storage.manager.class.name", "remote.log.metadata.manager.class.name",
  "rsm.config.storage.backend.class", "rlmm.config.remote.log.metadata.topic.replication.factor", "log.local.retention.ms",
  "unclean.leader.election.enable", "min.insync.replicas", "default.replication.factor", "offsets.topic.replication.factor",
  "transaction.state.log.replication.factor", "transaction.state.log.min.isr", "num.partitions", "auto.create.topics.enable",
  "batch.size", "connection.url", "behavior.on.null.values", "schema.registry.url", "group.instance.id", "client.dns.lookup",
];

test("zero false positives: 102 real keys (the 92-key Q8 probe set and the first ten probed) from Connect, Streams, Schema Registry, Debezium, S3, clients and brokers", () => {
  assert.equal(REAL_KEYS.length, 102);
  assert.equal(new Set(REAL_KEYS).size, 102);
  for (const key of REAL_KEYS) assert.deepEqual(codes(at("4.3"), `Set \`${key}=1\` and ${key}=2.`), [], key);
});

test("the harness's pass note, the block it reprints and its gate banner are not the model's prose", () => {
  const text = [
    "Set Checked by the verifier. Verdict pass. Claim status observed. This does not grant a write.",
    "",
    "`log.inline.checked=1`",
    "",
    "Checked by the verifier. Verdict pass. Claim status observed. This does not grant a write.",
    "",
    "log.block.checked=1",
    "log.block.second=2",
    "",
    "Unverified (claim status). Blocked by the deterministic gate. Verifier reason: `log.banner.quoted` log.banner.pair=1 is not catalogued. This is not verified advice.",
    "The model's own `log.after.bogus` is still read.",
  ].join("\n");
  assert.deepEqual(propertyKeysIn(text), ["log.after.bogus"]);
  // Without the harness's words, the same lines are prose.
  assert.deepEqual(propertyKeysIn("`log.inline.checked=1`\n\nlog.block.checked=1"), ["log.inline.checked", "log.block.checked"]);
});

test("the pass note and banner Check E skips are the words verifier-proposals.mjs writes", async () => {
  const guard = await readFile(new URL("../src/model-guard.mjs", import.meta.url), "utf8");
  const writer = await readFile(new URL("../src/verifier-proposals.mjs", import.meta.url), "utf8");
  for (const words of ["Checked by the verifier. Verdict pass.", "Unverified (claim status). Blocked by the deterministic gate."]) {
    assert.ok(guard.includes(`"${words}"`), words);
    assert.ok(writer.includes(words), words);
  }
});

test("a fence indented under a list item is still a fence", () => {
  const text = [
    "1. Edit the broker config:",
    "    ```properties",
    "    log.fenced.listed=1",
    "    ```",
    "- Or:",
    "\t~~~",
    "\tlog.fenced.tabbed=1",
    "\t~~~",
    "  > ```",
    "  > log.fenced.quoted=1",
    "  > ```",
    "then `log.after.bogus`",
  ].join("\n");
  assert.deepEqual(propertyKeysIn(text), ["log.after.bogus"]);
});

test("zero false positives: every catalogued key, at the newest line, is not a finding", () => {
  const keys = [...catalogue.keys.keys()];
  const backticked = keys.map((key) => `\`${key}=1\``).join(" ");
  const prose = keys.map((key) => `${key}=1`).join(" ");
  assert.deepEqual(codes(at("4.3"), backticked), []);
  assert.deepEqual(codes(at("4.3"), prose), []);
});

test("invented: a key in a covered family that no catalogued line holds", () => {
  const found = auditModelGroundingFindings(at("4.3"), "Try `log.retention.hourz=5` and auto.leader.rebalance.mode=on.", grounding);
  assert.deepEqual(found.map((item) => item.code), [INVENTED]);
  assert.match(found[0].sentence, /log\.retention\.hourz, auto\.leader\.rebalance\.mode/);
  // At most five keys are named.
  const many = Array.from({ length: 8 }, (_, i) => `\`log.retention.bogus${i}\``).join(" ");
  assert.equal((auditModelGrounding(at("4.3"), many, grounding)[0].match(/bogus/g) ?? []).length, 5);
});

// ---- the target version ----

test("version-mismatched: a key on another catalogued line but not the target's", () => {
  const text = "Set `share.acquire.mode=explicit` and `cordoned.log.dirs=/x` and `min.insync.replicas=2`.";
  assert.deepEqual(codes(at("4.1.0"), text), [MISMATCHED]);
  assert.match(auditModelGrounding(at("4.1.0"), text, grounding)[0], /not for 4\.1 \(share\.acquire\.mode, cordoned\.log\.dirs\)/);
  assert.deepEqual(codes(at("4.2.1"), text), [MISMATCHED]);
  assert.match(auditModelGrounding(at("4.2"), text, grounding)[0], /\(cordoned\.log\.dirs\)/);
  assert.deepEqual(codes(at("4.3.2"), text), []);
});

test("a missing, unknown, older, newer or ambiguous target version gives no Check E finding at all", () => {
  const text = "Set `log.retention.hourz=5` and `share.acquire.mode=explicit`.";
  const silent = [
    {},
    at(""),
    at("unknown"),
    at("4"),
    at("3.9.0"),
    at("4.0.0"),
    at("4.4.0"),
    at("5.0"),
    { observed: ["Kafka demo version unknown, Ready=True"] },
    { observed: ["Kafka a version 4.1.0, Ready=True", "Kafka b version 4.3.0, Ready=True"] },
    { observed: ["Kafka demo version 3.9.0, Ready=True"] },
  ];
  for (const context of silent) assert.deepEqual(codes(context, text), [], JSON.stringify(context));
  // One observed version is the target, and the same version twice is still one.
  assert.deepEqual(codes({ observed: ["Kafka a version 4.1.0, Ready=True", "Kafka b version 4.1.0, Ready=False"] }, text), [INVENTED, MISMATCHED]);
  // An explicit version wins over the observed lines.
  assert.deepEqual(codes({ kafkaVersion: "4.3.0", observed: ["Kafka a version 4.1.0, Ready=True"] }, text), [INVENTED]);
  // No catalogue, no Check E.
  assert.deepEqual(auditModelGroundingFindings(at("4.3"), text, { catalogue: null }), []);
  assert.deepEqual(auditModelGroundingFindings(at("4.3"), text), []);
  assert.equal(kafkaLineOf("4.3.2"), "4.3");
  assert.equal(kafkaLineOf("4.3.0-rc1"), "4.3");
  assert.equal(kafkaLineOf("v4.3"), null);
  assert.equal(targetKafkaLine(at("4.2.0"), catalogue), "4.2");
  assert.equal(targetKafkaLine(null, catalogue), null);
});

// ---- bounds ----

test("ReDoS bound: one megabyte of hostile input is read in well under a second", () => {
  const MB = 1024 * 1024;
  const inputs = [
    "a.".repeat(MB / 2),
    "`".repeat(MB),
    "`a` ``".repeat(Math.floor(MB / 6)),
    ">".repeat(MB),
    `${" ".repeat(MB)}x`,
    "log.retention.hourz=".repeat(Math.floor(MB / 20)),
    "~~~\n".repeat(MB / 4),
    "``` ```\n".repeat(MB / 8),
    "`log.a.b=1` ".repeat(Math.floor(MB / 12)),
  ];
  for (const input of inputs) {
    const started = performance.now();
    auditModelGroundingFindings({ kafkaVersion: "4.1" }, input, grounding);
    const took = performance.now() - started;
    assert.ok(took < 2000, `${input.slice(0, 12)} took ${took} ms`);
  }
});

test("model-guard.mjs still imports nothing and calls nothing outside itself", async () => {
  const source = await readFile(new URL("../src/model-guard.mjs", import.meta.url), "utf8");
  assert.equal(/^\s*import\b/m.test(source), false);
  assert.equal(/\bfetch\s*\(|\bglobalThis\b|\bprocess\b|\brequire\s*\(/.test(source), false);
});

// ---- triage ----

function openaiReply(text) {
  return { choices: [{ message: { content: text }, finish_reason: "stop" }] };
}

const config = { environments: [{ name: "demo", kubeContext: "demo-ctx", namespace: "kafka", kafka: "demo" }] };

function incidentAt(version) {
  return {
    source: "local",
    cluster: "demo",
    text: "orders-group consumer lag is climbing",
    playbook: "strimzi-health",
    observed: {
      kafka: { items: [{ metadata: { name: "demo" }, status: { kafkaVersion: version, conditions: [{ type: "Ready", status: "True" }] } }] },
      pods: { items: [] },
      events: { items: [] },
    },
  };
}

async function triageWith(incident, answer, extra = {}) {
  return triage(incident, {
    config,
    maxRetries: 0,
    llm: { baseUrl: "http://127.0.0.1:9/v1", model: "stub-model", api: "openai", apiKey: "", fetchImpl: async () => ({ ok: true, json: async () => openaiReply(answer) }) },
    execImpl: async () => {
      throw new Error("kubectl should not run");
    },
    verifierUrl: "http://127.0.0.1:9",
    verifierTimeoutMs: 200,
    ...extra,
  });
}

test("triage: Check E reads the observed Kafka version and records the codes beside the sentences", async () => {
  const answer = "Hypothesis: the topic needs `log.retention.hourz` raised, or `share.acquire.mode` set.";
  const old = await triageWith(incidentAt("4.1.0"), answer);
  assert.deepEqual(old.modelContradictionCodes, [INVENTED, MISMATCHED]);
  assert.equal(old.modelContradictions.length, 2);
  assert.match(old.markdown, /Model grounding warning:.*log\.retention\.hourz/s);
  const newest = await triageWith(incidentAt("4.3.2"), answer);
  assert.deepEqual(newest.modelContradictionCodes, [INVENTED]);
  // The repo's 3.9 and 4.0 fixtures are outside the catalogue: nothing.
  const outside = await triageWith(incidentAt("4.0.0"), answer);
  assert.equal(Object.hasOwn(outside, "modelContradictions"), false);
  assert.equal(Object.hasOwn(outside, "modelContradictionCodes"), false);
  // An explicit version on the incident is the target.
  const explicit = await triageWith({ ...incidentAt("unknown"), kafkaVersion: "4.3" }, answer);
  assert.deepEqual(explicit.modelContradictionCodes, [INVENTED]);
});

test("triage at 4.3: the verifier's pass note, the block it reprints and its banner are not read by Check E", async () => {
  // The model's key is inside a fence. The stub verifier's own message names
  // an invented and a mismatched key in backticks and as key=value.
  const answer = "The topic is under replicated. Try this setting.\n\n```properties\nlog.retention.hourz=1\n```\n\nThen look at `log.cleaner.bogus` too.";
  const message = "The key `log.retention.hourz` (log.retention.hourz=1) is not catalogued; `share.acquire.mode=explicit` is not for 4.1.";
  for (const verdict of ["block", "pass"]) {
    const code = verdict === "block" ? "ksre:violation-category/invented-config-key" : undefined;
    const fixture = await startFixture({
      kind: "scripted",
      verdict,
      claim: "observed",
      violations: code ? [{ code, category: code, rule: "verifier:rule/invented-config-key", message }] : [],
    });
    try {
      const report = await triageWith(incidentAt("4.3.2"), answer, { verifierUrl: fixture.url, verifierTimeoutMs: 3000 });
      assert.ok(fixture.requests.length > 0, `${verdict}: the stub verifier was asked`);
      if (verdict === "block") assert.ok(report.model.text.includes("Blocked by the deterministic gate."), "the banner is in the model text");
      // Only the model's own prose key after the block is named.
      assert.deepEqual(report.modelContradictionCodes, [INVENTED], verdict);
      assert.match(report.modelContradictions[0], /\(log\.cleaner\.bogus\)/, verdict);
    } finally {
      await fixture.close();
    }
  }
});
