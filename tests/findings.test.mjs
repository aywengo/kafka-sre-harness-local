import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { triage } from "../src/triage.mjs";
import { causeKey, diffFindings, extractFindings, findingCause, findingKey, findingsLines, groupFindings, normalizeCause, resourceLabel, resourceNameFrom, resourceQualifier, causeFamily, groupFamilies, CLUSTER_UNREAD_LINE, INCOMPLETE_READ_LINE, NO_FINDINGS_LINE } from "../src/findings.mjs";

// Shaped like real staging and dev findings.
const lines = (connector, field, tasks = "task-0, task-1, task-2") => `KafkaConnector ${connector} Ready condition missing, connector state RUNNING, tasks not ready: ${tasks} FAILED: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is '${field}' and datatypes are 'RECORD' and 'STRING'.`;
const BQ = (connector, dataset) => `KafkaConnector ${connector} Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: com.wepay.kafka.connect.bigquery.exception.BigQueryConnectException: Failed to write rows after BQ table creation or schema update within 30 attempts for: GenericData{classInfo=[datasetId, projectId, tableId], {datasetId=${dataset}, tableId…`;
const AVRO = (uuid) => `KafkaConnector vt25-millilotto-events Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: org.apache.avro.SchemaParseException: Illegal character in: operator-${uuid}`;

test("findingCause reads why a finding is a finding, for each kind", () => {
  assert.match(findingCause(lines("a", "lines")), /^java\.lang\.IllegalStateException: Cannot perform union/);
  assert.equal(findingCause("KafkaConnector s Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED"), "FAILED with no error reported");
  assert.equal(
    findingCause("KafkaConnector s Ready=False (Failed), connector state RUNNING, tasks not ready: task-3 FAILED: one; task-0, task-1 FAILED: two"),
    "two",
    "the entry covering the most tasks wins",
  );
  assert.equal(findingCause("KafkaConnector s Ready=False (ConnectRestException), connector state FAILED, tasks 2/2 running"), "Ready=False (ConnectRestException), connector FAILED");
  assert.equal(findingCause("Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4"), "not ready: CrashLoopBackOff");
  assert.equal(findingCause("Pod p phase Running, not ready: a CrashLoopBackOff restarts 1; b CrashLoopBackOff restarts 9"), "not ready: CrashLoopBackOff");
  assert.equal(findingCause("Kafka demo version 4.0.0, Ready=False (NotReady): Under-replicated partitions"), "Ready=False (NotReady): Under-replicated partitions");
  assert.equal(findingCause("KafkaConnect c replicas 1/2, Ready=False (NotReady)"), "Ready=False (NotReady)");
  assert.equal(findingCause("Warning Unhealthy on demo-broker-0: Readiness probe failed"), "Unhealthy: Readiness probe failed");
  assert.equal(findingCause("something else"), "something else");
});

test("normalizeCause blanks ids, object dumps and package names, but keeps what tells causes apart", () => {
  assert.equal(normalizeCause(findingCause(AVRO("019d9ab9-03aa-7986-8faa-f1561feb26fc"))), "SchemaParseException: Illegal character in: operator-<id>");
  assert.equal(
    normalizeCause(findingCause(BQ("x", "kafka_vt02"))),
    "BigQueryConnectException: Failed to write rows after BQ table creation or schema update within 30 attempts for: GenericData{…}",
  );
  assert.equal(normalizeCause("Closed {a {nested} b} then {x}"), "Closed {…} then {…}");
  assert.equal(normalizeCause("offset 1234567 missing"), "offset <n> missing");
  assert.equal(normalizeCause("within 30 attempts"), "within 30 attempts", "small numbers are part of the message");
  assert.equal(normalizeCause("dial tcp 10.0.0.5:9092: refused"), "dial tcp 10.0.0.5:9092: refused", "an address is not a package name");
  assert.notEqual(normalizeCause(findingCause(lines("a", "lines"))), normalizeCause(findingCause(lines("a", "flags"))), "a different field is a different cause");
});

test("groupFindings puts findings that fail the same way together, largest first", () => {
  const all = [
    lines("vt02-a", "lines"), lines("vt02-b", "lines"), lines("vt25-c", "lines"),
    lines("vt02-d", "flags"),
    BQ("vt02-e", "kafka_vt02"), BQ("vt25-f", "kafka_vt25"),
    AVRO("019d9ab9-03aa-7986-8faa-f1561feb26fc"),
    "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4",
  ];
  const groups = groupFindings(all);
  assert.deepEqual(groups.map((g) => g.lines.length), [3, 2, 1, 1, 1, 1].slice(0, groups.length));
  assert.equal(groups.length, 5);
  assert.match(groups[0].label, /Field name is 'lines'/);
  assert.equal(groups[0].kind, "KafkaConnector");
  assert.match(groups[1].label, /^BigQueryConnectException/, "the two datasets fail the same way and group together");
  assert.ok(groups.some((g) => g.kind === "Pod"));
  assert.deepEqual(groupFindings([]), []);
  assert.deepEqual(groupFindings(undefined), []);
});

test("causeKey is stable across ids, so an acknowledgement keeps matching", () => {
  assert.equal(
    causeKey(AVRO("019d9ab9-03aa-7986-8faa-f1561feb26fc")),
    causeKey(AVRO("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")),
  );
  assert.equal(causeKey(lines("x", "lines")), causeKey(lines("y", "lines", "task-0")));
  assert.match(causeKey(lines("x", "lines")), /^KafkaConnector\|/);
});

test("diffFindings reports new and resolved findings, ignoring a task id that changed", () => {
  const before = [lines("vt02-a", "lines"), lines("vt02-b", "lines"), lines("vt02-c", "flags")];
  const after = [
    lines("vt02-a", "lines", "task-0"), // still failing the same way, different tasks
    lines("vt02-b", "flags"), // same connector, now a different cause: new
    lines("vt02-d", "lines"), // new connector
  ];
  const diff = diffFindings(after, before);
  assert.deepEqual(diff.added.map(resourceNameFrom), ["vt02-b", "vt02-d"]);
  assert.deepEqual(diff.resolved.map(resourceNameFrom), ["vt02-b", "vt02-c"]);
  assert.deepEqual(diffFindings(before, before), { added: [], resolved: [] });
  assert.equal(findingKey(lines("vt02-a", "lines")), findingKey(lines("vt02-a", "lines", "task-9")));
});

// The same connector name in two Connect clusters: two different connectors.
const IN = (connect, connector = "orders-sink", cause = "Cannot read topic") => `KafkaConnector ${connector} (${connect}) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: ${cause}`;

test("resourceQualifier and resourceLabel name the Connect cluster when there is one", () => {
  assert.equal(resourceQualifier(IN("east-connect")), "east-connect");
  assert.equal(resourceQualifier(lines("vt02-a", "lines")), "", "a line written before connectors carried it");
  assert.equal(resourceQualifier("Pod demo-0 phase Running, not ready: kafka CrashLoopBackOff restarts 1"), "");
  assert.equal(resourceLabel(IN("east-connect")), "orders-sink (east-connect)");
  assert.equal(resourceLabel(lines("vt02-a", "lines")), "vt02-a");
  assert.equal(resourceLabel("Pod demo-0 phase Running, not ready: kafka X restarts 1"), "demo-0");
  assert.equal(resourceNameFrom(IN("east-connect")), "orders-sink", "the name is still the first token");
  // The cause is unaffected by the qualifier, so acknowledgements keep matching.
  assert.equal(causeKey(IN("east-connect")), causeKey(IN("west-connect")));
  assert.match(findingCause(IN("east-connect")), /^java\.lang\.IllegalStateException: Cannot read topic$/);
});

test("same-named connectors in different Connect clusters are different findings", () => {
  assert.notEqual(findingKey(IN("east-connect")), findingKey(IN("west-connect")));
  assert.equal(findingKey(IN("east-connect")), findingKey(IN("east-connect")));
});

test("diff sees one of two same-named connectors recover, and a second one start failing", () => {
  const both = [IN("east-connect"), IN("west-connect")];

  // bic recovers, llb still fails: one resolved. Keyed on the name alone this read "no change".
  const recovered = diffFindings([IN("west-connect")], both);
  assert.deepEqual(recovered.added, []);
  assert.deepEqual(recovered.resolved.map(resourceLabel), ["orders-sink (east-connect)"]);

  // llb starts failing the same way while bic already was: one new. Keyed on the name alone it was invisible.
  const spread = diffFindings(both, [IN("east-connect")]);
  assert.deepEqual(spread.added.map(resourceLabel), ["orders-sink (west-connect)"]);
  assert.deepEqual(spread.resolved, []);

  assert.deepEqual(diffFindings(both, both), { added: [], resolved: [] });
});

test("groupFindings keeps same-named connectors as separate lines in one cause", () => {
  const groups = groupFindings([IN("east-connect"), IN("west-connect"), IN("core-connect")]);
  assert.equal(groups.length, 1);
  assert.equal(groups[0].lines.length, 3);
  assert.deepEqual(groups[0].lines.map(resourceQualifier), ["east-connect", "west-connect", "core-connect"]);
});

const LOW = (broker, pct, min = 20) => `Disk kraft-cluster-stg-kraft-broker-${broker} (data-0) ${pct}% free, ${(pct * 7.864).toFixed(1)} of 786.4 GiB, below the ${min}% minimum`;

test("every low-disk broker is one cause, whatever its percentage, and the kind is Disk", () => {
  assert.equal(resourceNameFrom(LOW(1, "14.2")), "kraft-cluster-stg-kraft-broker-1");
  assert.equal(findingCause(LOW(1, "14.2")), "free space below the 20% minimum");
  assert.equal(causeKey(LOW(1, "14.2")), causeKey(LOW(2, "17.9")));
  assert.equal(causeKey(LOW(1, "14.2")), "Disk|free space below the 20% minimum");
  const groups = groupFindings([LOW(1, "14.2"), LOW(2, "17.9"), LOW(3, "9.0")]);
  assert.equal(groups.length, 1);
  assert.equal(groups[0].kind, "Disk");
  assert.equal(groups[0].lines.length, 3);
  // A different minimum is a different problem to acknowledge.
  assert.notEqual(causeKey(LOW(1, "14.2", 20)), causeKey(LOW(1, "14.2", 30)));
});

test("a broker's disk finding is a new finding while it is low, and resolved once it recovers", () => {
  const before = [LOW(1, "14.2"), LOW(2, "17.9")];
  assert.deepEqual(diffFindings([LOW(1, "13.0"), LOW(2, "17.0")], before), { added: [], resolved: [] }, "the percentage drifting is not a change");
  const worse = diffFindings([LOW(1, "13.0"), LOW(2, "17.0"), LOW(3, "19.0")], before);
  assert.deepEqual(worse.added.map(resourceNameFrom), ["kraft-cluster-stg-kraft-broker-3"]);
  const better = diffFindings([LOW(1, "13.0")], before);
  assert.deepEqual(better.resolved.map(resourceNameFrom), ["kraft-cluster-stg-kraft-broker-2"]);
});

const PROJ = (broker, hours, rate = "100.8") => `Disk kraft-cluster-stg-kraft-broker-${broker} (data-0) 32.2% free, 253.5 of 786.4 GiB, growing ${rate} GiB/h, projected below the 20% minimum in ${hours}`;

test("a projected broker is its own cause, the same for every broker and every hour count", () => {
  assert.equal(resourceNameFrom(PROJ(1, "about 1 hour")), "kraft-cluster-stg-kraft-broker-1");
  assert.equal(findingCause(PROJ(1, "about 1 hour")), "projected to fall below the 20% minimum");
  assert.equal(causeKey(PROJ(1, "about 1 hour")), causeKey(PROJ(4, "less than an hour", "108.1")), "the hours and rate are not part of the cause");
  assert.notEqual(causeKey(PROJ(1, "about 1 hour")), causeKey(LOW(1, "14.2")), "projected and already-low are different problems to acknowledge");
  const groups = groupFindings([PROJ(0, "less than an hour"), PROJ(1, "about 1 hour"), PROJ(2, "about 2 hours"), LOW(3, "12.0")]);
  assert.deepEqual(groups.map((g) => [g.kind, g.lines.length, g.label]), [
    ["Disk", 3, "projected to fall below the 20% minimum"],
    ["Disk", 1, "free space below the 20% minimum"],
  ]);
});

test("a broker's projection counts down without becoming a new finding every check", () => {
  // The estimate moves from "about 3 hours" to "about 2 hours" to "less than an hour": the same finding.
  assert.deepEqual(diffFindings([PROJ(1, "about 2 hours", "101.5")], [PROJ(1, "about 3 hours", "99.0")]), { added: [], resolved: [] });
  // A broker that starts filling is new; one that stops is resolved; one that tips into low is both.
  const next = diffFindings([PROJ(1, "about 2 hours"), PROJ(2, "about 5 hours")], [PROJ(1, "about 3 hours")]);
  assert.deepEqual(next.added.map(resourceNameFrom), ["kraft-cluster-stg-kraft-broker-2"]);
  const tipped = diffFindings([LOW(1, "19.9")], [PROJ(1, "less than an hour")]);
  assert.deepEqual(tipped.added.map(resourceNameFrom), ["kraft-cluster-stg-kraft-broker-1"]);
  assert.deepEqual(tipped.resolved.map(resourceNameFrom), ["kraft-cluster-stg-kraft-broker-1"]);
});

const union = (field, a = "RECORD", b = "STRING") => `KafkaConnector c-${field} (core) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: java.lang.IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is '${field}' and datatypes are '${a}' and '${b}'.`;

test("causeFamily blanks what is quoted, so causes that differ only in a field are one error", () => {
  const a = "IllegalStateException: Cannot perform union operation. Field name is 'flags' and datatypes are 'RECORD' and 'STRING'.";
  const b = "IllegalStateException: Cannot perform union operation. Field name is 'banId' and datatypes are 'RECORD' and 'INTEGER'.";
  assert.equal(causeFamily(a), causeFamily(b));
  assert.equal(causeFamily(a), "IllegalStateException: Cannot perform union operation. Field name is '…' and datatypes are '…' and '…'.");
  assert.equal(causeFamily('column "x" is missing'), "column '…' is missing", "double quotes too");
  assert.equal(causeFamily("PAUSED with no error reported"), "PAUSED with no error reported", "nothing quoted, nothing changes");
  assert.notEqual(causeFamily("failed to read 'a'"), causeFamily("failed to write 'a'"), "different words are different errors");
  assert.equal(causeFamily(undefined), "");
});

test("groupFamilies joins causes that differ only in a quoted field, and lists the fields", () => {
  const groups = groupFindings([
    union("flags"), union("flags"), union("flags"), union("banId", "RECORD", "INTEGER"), union("lines"),
    "KafkaConnector other (core) Ready condition missing, connector state RUNNING, tasks not ready: task-0 FAILED: PAUSED with no error reported",
    "Disk b-1 (data-0) 21.0% free, 200.0 of 900.0 GiB, projected below the 20% minimum in about 3 hours",
  ]);
  assert.equal(groups.length, 5, "four causes of the union error, one paused, one disk: 6 would be wrong, the three flags merge");
  const families = groupFamilies(groups);
  assert.equal(families.length, 3, "the union error is one family; the others stand alone");
  const [union_, ...rest] = families;
  assert.equal(union_.lines, 5, "all five lines");
  assert.equal(union_.groups.length, 3, "three causes: flags, banId, lines");
  assert.deepEqual(union_.fields, [{ name: "flags", lines: 3 }, { name: "banId", lines: 1 }, { name: "lines", lines: 1 }], "what differs, largest first, with how many lines each");
  assert.equal(union_.label, "IllegalStateException: Cannot perform union operation on two fields having different datatypes. Field name is '…' and datatypes are '…' and '…'.");
  assert.equal(union_.kind, "KafkaConnector");
  assert.deepEqual(rest.map((f) => [f.groups.length, f.fields.map((x) => x.name)]), [[1, [""]], [1, [""]]], "a cause with nothing quoted has no field to list");
  // Each cause is kept whole inside, so what is done to one cause is done to that one.
  assert.deepEqual(union_.groups.map((g) => g.lines.length), [3, 1, 1]);
});

test("causes of a different kind are never one family, and an empty list is none", () => {
  const same = "failed on 'x'";
  const groups = [
    { key: "a", kind: "KafkaConnector", label: same, lines: ["l1"] },
    { key: "b", kind: "Pod", label: "failed on 'y'", lines: ["l2"] },
    { key: "c", kind: "KafkaConnector", label: "failed on 'z'", lines: ["l3", "l4"] },
  ];
  const families = groupFamilies(groups);
  assert.equal(families.length, 2);
  assert.deepEqual(families.map((f) => [f.kind, f.groups.length, f.lines]), [["KafkaConnector", 2, 3], ["Pod", 1, 1]]);
  assert.deepEqual(groupFamilies([]), []);
  assert.deepEqual(groupFamilies(undefined), []);
});

function findingsSection(markdown) {
  const lines = markdown.split("\n");
  const start = lines.indexOf("## Findings");
  const out = [];
  for (let i = start + 1; i < lines.length; i += 1) {
    if (lines[i].startsWith("## ")) break;
    if (lines[i].startsWith("- ")) out.push(lines[i].slice(2));
  }
  return out;
}

const READ_CONFIG = {
  environments: [{ name: "demo", kubeContext: "kind-strimzi", namespace: "kafka", kafka: "demo" }],
};

const HEALTHY_KAFKA = {
  items: [{ metadata: { name: "demo" }, status: { kafkaVersion: "4.0.0", conditions: [{ type: "Ready", status: "True" }] } }],
};

const NOT_READY_PODS = {
  items: [{
    metadata: { name: "demo-broker-0" },
    status: { phase: "Pending", containerStatuses: [{ name: "kafka", ready: false, restartCount: 0, state: { waiting: { reason: "ImagePullBackOff" } } }] },
  }],
};

function killed(signal) {
  return Object.assign(new Error("Command failed: kubectl get kafka -o json\n"), { signal, killed: signal === "" });
}

function resourceOf(args) {
  return args[args.indexOf("get") + 1];
}

test("a failed cluster read is not reported as a healthy cluster", async () => {
  const quiet = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") throw killed("SIGTERM");
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.deepEqual(quiet.reads, { succeeded: 2, failed: 1 });
  assert.deepEqual(findingsSection(quiet.markdown), [INCOMPLETE_READ_LINE]);
  assert.equal(quiet.markdown.includes(NO_FINDINGS_LINE), false);
  assert.match(quiet.gaps.join("\n"), /kubectl get kafka -o json failed: the read was killed by SIGTERM \[NEEDS_HUMAN\]/);
  assert.deepEqual(extractFindings(quiet.markdown), []);

  const partial = await triage(
    { cluster: "demo", text: "broker not ready", playbook: "pod-not-ready" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        const resource = resourceOf(args);
        if (resource === "events") throw killed("");
        if (resource === "pods") return { stdout: JSON.stringify(NOT_READY_PODS) };
        return { stdout: JSON.stringify(HEALTHY_KAFKA) };
      },
    },
  );
  assert.equal(partial.reads.failed, 1);
  assert.equal(partial.reads.succeeded, 2);
  const partialLines = findingsSection(partial.markdown);
  assert.equal(partialLines.at(-1), INCOMPLETE_READ_LINE);
  assert.match(partialLines[0], /ImagePullBackOff/);
  assert.match(partial.gaps.join("\n"), /the read was killed \[TEMPORARY\]/);
  assert.deepEqual(extractFindings(partial.markdown), partialLines.slice(0, -1));

  const refused = new Error("The connection to the server 127.0.0.1:6443 was refused - did you specify the right host or port?");
  const none = await triage(
    { cluster: "demo", text: "api down", playbook: "strimzi-health" },
    { config: READ_CONFIG, noLlm: true, execImpl: async () => { throw refused; } },
  );
  assert.deepEqual(none.reads, { succeeded: 0, failed: 3 });
  assert.equal(none.clusterRead, "unread");
  assert.deepEqual(findingsSection(none.markdown), [CLUSTER_UNREAD_LINE]);
  assert.equal(none.markdown.includes(NO_FINDINGS_LINE), false);
  assert.deepEqual(extractFindings(none.markdown), []);

  const unreachable = await triage(
    { source: "schedule", cluster: "prod", text: "check", playbook: "strimzi-health" },
    {
      config: await loadJson(new URL("../config/clusters.example.json", import.meta.url)),
      noLlm: true,
      execImpl: async () => { throw new Error("Error 403 (Forbidden)"); },
      connectExecImpl: async () => ({ stdout: "", stderr: "" }),
    },
  );
  assert.equal(unreachable.clusterRead, "unread");
  assert.deepEqual(unreachable.reads, { succeeded: 0, failed: 1 });
  assert.deepEqual(findingsSection(unreachable.markdown), [CLUSTER_UNREAD_LINE]);

  const healthy = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") return { stdout: JSON.stringify(HEALTHY_KAFKA) };
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.deepEqual(healthy.reads, { succeeded: 3, failed: 0 });
  assert.deepEqual(findingsSection(healthy.markdown), [NO_FINDINGS_LINE]);
  assert.equal(healthy.markdown.includes(CLUSTER_UNREAD_LINE), false);
  assert.equal(healthy.markdown.includes(INCOMPLETE_READ_LINE), false);
  assert.deepEqual(findingsLines({ findings: [], reads: { succeeded: 3, failed: 0 } }), [NO_FINDINGS_LINE]);
});

test("a disk finding stays beside three failed cluster reads, and a failed disk check is not healthy", () => {
  const low = "Disk demo-broker-0 (data-0) 12.0% free, 96.0 of 800.0 GiB, below the 20% minimum";
  const lines = findingsLines({
    findings: [low],
    reads: { succeeded: 0, failed: 3 },
    diskReads: { succeeded: 1, failed: 0 },
  });
  assert.equal(lines[0], low);
  assert.equal(lines.at(-1), INCOMPLETE_READ_LINE);
  const markdown = ["## Findings", "", ...lines.map((line) => `- ${line}`), ""].join("\n");
  assert.deepEqual(extractFindings(markdown), [low]);
  assert.deepEqual(findingsLines({
    findings: [],
    reads: { succeeded: 0, failed: 0 },
    diskReads: { succeeded: 0, failed: 1 },
  }), [CLUSTER_UNREAD_LINE]);
  assert.deepEqual(extractFindings(["## Findings", "", `- ${CLUSTER_UNREAD_LINE}`, ""].join("\n")), []);
  const forecast = "Disk demo-broker-0 (data-0) 40.0% free, projected below the 20% minimum in 3 days";
  assert.deepEqual(findingsLines({
    findings: [forecast],
    reads: { succeeded: 0, failed: 3 },
    diskReads: { succeeded: 1, failed: 0 },
    clusterRead: "unread",
  }), [forecast, INCOMPLETE_READ_LINE]);
  assert.deepEqual(findingsLines({
    findings: [],
    reads: { succeeded: 3, failed: 0 },
    diskReads: { succeeded: 0, failed: 1 },
  }), [INCOMPLETE_READ_LINE]);
  assert.deepEqual(findingsLines({
    findings: [],
    reads: { succeeded: 0, failed: 0, partial: 2 },
    coverage: { requested: 2, usable: 0 },
    clusterRead: "live",
  }), [INCOMPLETE_READ_LINE]);
  assert.deepEqual(findingsLines({
    findings: [low],
    reads: { succeeded: 3, failed: 0 },
    diskReads: { succeeded: 0, failed: 0, partial: 1 },
  }), [low, INCOMPLETE_READ_LINE]);
  assert.deepEqual(findingsLines({
    findings: [],
    reads: { succeeded: 0, failed: 3 },
    diskReads: { succeeded: 1, failed: 0 },
    coverage: { requested: 3, usable: 0 },
    clusterRead: "unread",
  }), [INCOMPLETE_READ_LINE]);
});

test("an unread or unusable collector is not reported as a healthy cluster", async () => {
  const connectors = await triage(
    { cluster: "demo", text: "connectors", playbook: "strimzi-health", check: "connectors" },
    { config: READ_CONFIG, noLlm: true, execImpl: async () => { throw new Error("kubectl must not be called"); } },
  );
  assert.equal(connectors.clusterRead, "unread");
  assert.deepEqual(connectors.reads, { succeeded: 0, failed: 0 });
  assert.deepEqual(connectors.coverage, { requested: 1, usable: 0 });
  assert.deepEqual(findingsSection(connectors.markdown), [CLUSTER_UNREAD_LINE]);
  assert.equal(connectors.markdown.includes(NO_FINDINGS_LINE), false);

  const emptyKafka = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async () => ({ stdout: JSON.stringify({ items: [] }) }),
    },
  );
  assert.equal(emptyKafka.clusterRead, "live");
  assert.deepEqual(emptyKafka.reads, { succeeded: 2, failed: 0 });
  assert.deepEqual(emptyKafka.coverage, { requested: 3, usable: 2 });
  assert.deepEqual(findingsSection(emptyKafka.markdown), [INCOMPLETE_READ_LINE]);

  const malformed = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async () => ({ stdout: JSON.stringify({ items: "no" }) }),
    },
  );
  assert.equal(malformed.clusterRead, "unread");
  assert.equal(malformed.reads.succeeded, 0);
  assert.equal(malformed.reads.failed, 0);
  assert.deepEqual(malformed.coverage, { requested: 3, usable: 0 });
  assert.deepEqual(findingsSection(malformed.markdown), [CLUSTER_UNREAD_LINE]);

  const blank = Object.assign(new Error(""), { stderr: "the apiserver said no", killed: true, signal: "SIGKILL" });
  const fromStderr = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") throw blank;
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.match(fromStderr.gaps.join("\n"), /the apiserver said no/);
  assert.equal(fromStderr.gaps.join("\n").includes("the read was killed"), false);

  const multiline = Object.assign(new Error("Command failed: kubectl get kafka -o json\nthe apiserver said no"), { killed: true, signal: "SIGTERM" });
  const kept = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") throw multiline;
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.match(kept.gaps.join("\n"), /the apiserver said no/);
  assert.equal(kept.gaps.join("\n").includes("the read was killed by SIGTERM"), false);
});

test("a paginated list is incomplete coverage, and a finding on that page is kept", async () => {
  const empty = await triage(
    { cluster: "demo", text: "pods", playbook: "strimzi-health", check: "pods" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async () => ({ stdout: JSON.stringify({ items: [], metadata: { continue: "page-2" } }) }),
    },
  );
  assert.deepEqual(empty.coverage, { requested: 2, usable: 0 });
  assert.equal(empty.reads.succeeded, 0);
  assert.equal(empty.reads.failed, 0);
  assert.equal(empty.reads.partial, 2);
  assert.equal(empty.clusterRead, "live");
  assert.deepEqual(findingsSection(empty.markdown), [INCOMPLETE_READ_LINE]);
  assert.equal(empty.markdown.includes(NO_FINDINGS_LINE), false);
  assert.equal(empty.markdown.includes("page-2"), false);
  assert.match(empty.gaps.join("\n"), /pagination-continue/);

  const page = await triage(
    { cluster: "demo", text: "broker not ready", playbook: "pod-not-ready", check: "pods" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "pods") {
          return { stdout: JSON.stringify({ ...NOT_READY_PODS, metadata: { continue: "page-2" } }) };
        }
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.equal(page.reads.succeeded, 1);
  assert.equal(page.reads.failed, 0);
  assert.equal(page.reads.partial, 1);
  assert.deepEqual(page.coverage, { requested: 2, usable: 1 });
  const pageLines = findingsSection(page.markdown);
  assert.match(pageLines[0], /ImagePullBackOff/);
  assert.equal(pageLines.at(-1), INCOMPLETE_READ_LINE);
  assert.equal(page.markdown.includes(NO_FINDINGS_LINE), false);
  assert.equal(page.markdown.includes("page-2"), false);
  assert.deepEqual(extractFindings(page.markdown), pageLines.slice(0, -1));
});

test("a non-truncated list with a missing status field is partial coverage, and a finding on it is kept", async () => {
  const missingPhase = await triage(
    { cluster: "demo", text: "pods", playbook: "strimzi-health", check: "pods" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "pods") {
          return {
            stdout: JSON.stringify({
              items: [{
                metadata: { name: "demo-broker-0" },
                status: { containerStatuses: [{ name: "kafka", ready: true, restartCount: 0 }] },
              }],
            }),
          };
        }
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.equal(missingPhase.reads.succeeded, 1);
  assert.equal(missingPhase.reads.failed, 0);
  assert.equal(missingPhase.reads.partial, 1);
  assert.deepEqual(missingPhase.coverage, { requested: 2, usable: 1 });
  assert.deepEqual(findingsSection(missingPhase.markdown), [INCOMPLETE_READ_LINE]);
  assert.equal(missingPhase.markdown.includes(NO_FINDINGS_LINE), false);
  assert.equal(missingPhase.markdown.includes(CLUSTER_UNREAD_LINE), false);
  assert.match(missingPhase.gaps.join("\n"), /missing-status-field/);
  assert.match(missingPhase.gaps.join("\n"), /status\.phase/);

  const broken = await triage(
    { cluster: "demo", text: "broker not ready", playbook: "pod-not-ready", check: "pods" },
    {
      config: READ_CONFIG,
      noLlm: true,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "pods") {
          return {
            stdout: JSON.stringify({
              items: [{
                metadata: { name: "demo-broker-0" },
                status: {
                  containerStatuses: [{
                    name: "kafka",
                    ready: false,
                    restartCount: 4,
                    state: { waiting: { reason: "CrashLoopBackOff" } },
                  }],
                },
              }],
            }),
          };
        }
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.equal(broken.reads.succeeded, 1);
  assert.equal(broken.reads.failed, 0);
  assert.equal(broken.reads.partial, 1);
  assert.deepEqual(broken.coverage, { requested: 2, usable: 1 });
  const brokenLines = findingsSection(broken.markdown);
  assert.match(brokenLines[0], /CrashLoopBackOff/);
  assert.equal(brokenLines.at(-1), INCOMPLETE_READ_LINE);
  assert.equal(broken.markdown.includes(NO_FINDINGS_LINE), false);
  assert.deepEqual(extractFindings(broken.markdown), brokenLines.slice(0, -1));
});

test("a registry fetch that throws is unread on its own and incomplete beside a health read", async () => {
  const registryConfig = {
    environments: [{
      name: "demo",
      kubeContext: "kind-strimzi",
      namespace: "kafka",
      kafka: "demo",
      schemaRegistryUrl: "http://registry.test",
    }],
  };
  const fetchImpl = async () => {
    throw new Error("boom");
  };
  const registryOnly = await triage(
    { cluster: "demo", text: "registry", playbook: "schema-registry", check: "registry" },
    { config: registryConfig, noLlm: true, fetchImpl, retryCap: 0 },
  );
  assert.equal(registryOnly.collectors.length, 0);
  assert.equal(registryOnly.clusterRead, "unread");
  assert.deepEqual(registryOnly.registryReads, { succeeded: 0, failed: 1 });
  assert.deepEqual(findingsSection(registryOnly.markdown), [CLUSTER_UNREAD_LINE]);
  assert.equal(registryOnly.markdown.includes(NO_FINDINGS_LINE), false);

  const health = await triage(
    { cluster: "demo", text: "morning check", playbook: "strimzi-health", check: "health" },
    {
      config: registryConfig,
      noLlm: true,
      fetchImpl,
      retryCap: 0,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") return { stdout: JSON.stringify(HEALTHY_KAFKA) };
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  assert.deepEqual(health.reads, { succeeded: 3, failed: 0 });
  assert.deepEqual(health.registryReads, { succeeded: 0, failed: 1 });
  assert.deepEqual(findingsSection(health.markdown), [INCOMPLETE_READ_LINE]);
  assert.equal(health.markdown.includes(NO_FINDINGS_LINE), false);
  assert.equal(health.markdown.includes(CLUSTER_UNREAD_LINE), false);
  const unchecked = health.markdown.split("## Not checked")[1] ?? "";
  assert.match(unchecked, /Schema Registry http:\/\/registry\.test was not reached/);
  assert.equal(health.observed.some((line) => /was not reached/.test(line)), false);
});

test("an HTTP 503 or a malformed subject list is a failed registry read, and an empty list is not", async () => {
  const registryConfig = {
    environments: [{
      name: "demo",
      kubeContext: "kind-strimzi",
      namespace: "kafka",
      kafka: "demo",
      schemaRegistryUrl: "http://registry.test",
    }],
  };
  const read = (fetchImpl, health) => triage(
    health
      ? { cluster: "demo", text: "morning check", playbook: "strimzi-health", check: "health" }
      : { cluster: "demo", text: "registry", playbook: "schema-registry", check: "registry" },
    {
      config: registryConfig,
      noLlm: true,
      fetchImpl,
      retryCap: 0,
      execImpl: async (_bin, args) => {
        if (resourceOf(args) === "kafka") return { stdout: JSON.stringify(HEALTHY_KAFKA) };
        return { stdout: JSON.stringify({ items: [] }) };
      },
    },
  );
  const http503 = async () => ({ ok: false, status: 503 });
  const notAList = async () => ({ ok: true, status: 200, json: async () => ({ subjects: "orders-value" }) });
  const notJson = async () => ({
    ok: true,
    status: 200,
    json: async () => { throw new SyntaxError("Unexpected token"); },
  });
  const emptyList = async () => ({ ok: true, status: 200, json: async () => [] });
  const httpLine = "Schema Registry http://registry.test returned HTTP 503 for /subjects.";
  const listLine = "Schema Registry http://registry.test is reachable, response was not a subject list.";

  const assertFailed = (report, line, health) => {
    assert.equal(report.observed.includes(line), false);
    const unchecked = report.markdown.split("## Not checked")[1] ?? "";
    assert.equal(unchecked.includes(line), true, report.markdown);
    assert.deepEqual(report.registryReads, { succeeded: 0, failed: 1 });
    assert.equal(report.markdown.includes(NO_FINDINGS_LINE), false);
    if (health) {
      assert.deepEqual(report.reads, { succeeded: 3, failed: 0 });
      assert.equal(report.clusterRead, "live");
      assert.deepEqual(findingsSection(report.markdown), [INCOMPLETE_READ_LINE]);
      assert.equal(report.markdown.includes(CLUSTER_UNREAD_LINE), false);
    } else {
      assert.equal(report.collectors.length, 0);
      assert.equal(report.clusterRead, "unread");
      assert.deepEqual(findingsSection(report.markdown), [CLUSTER_UNREAD_LINE]);
    }
  };

  assertFailed(await read(http503, false), httpLine, false);
  assertFailed(await read(http503, true), httpLine, true);
  assertFailed(await read(notAList, false), listLine, false);
  assertFailed(await read(notAList, true), listLine, true);
  assertFailed(await read(notJson, false), listLine, false);
  assertFailed(await read(notJson, true), listLine, true);

  const empty = await read(emptyList, false);
  assert.deepEqual(empty.registryReads, { succeeded: 1, failed: 0 });
  assert.equal(empty.clusterRead, "live");
  assert.equal(empty.observed.some((line) => /0 subjects/.test(line)), true);
  assert.deepEqual(findingsSection(empty.markdown), [NO_FINDINGS_LINE]);
  assert.equal(empty.markdown.includes(CLUSTER_UNREAD_LINE), false);
  assert.equal(empty.markdown.includes(INCOMPLETE_READ_LINE), false);

  const emptyHealth = await read(emptyList, true);
  assert.deepEqual(emptyHealth.reads, { succeeded: 3, failed: 0 });
  assert.deepEqual(emptyHealth.registryReads, { succeeded: 1, failed: 0 });
  assert.equal(emptyHealth.observed.some((line) => /0 subjects/.test(line)), true);
  assert.deepEqual(findingsSection(emptyHealth.markdown), [NO_FINDINGS_LINE]);
  assert.equal(emptyHealth.markdown.includes(CLUSTER_UNREAD_LINE), false);
  assert.equal(emptyHealth.markdown.includes(INCOMPLETE_READ_LINE), false);
});
