import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { lstat, mkdir, readFile, readdir, stat, symlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { PassThrough } from "node:stream";
import test from "node:test";
import { diagnoseArgs } from "../src/diagnose.mjs";
import { listEnvironments } from "../src/environments.mjs";
import {
  DRIFT_RECHECK,
  GIT_SUBCOMMANDS,
  UNLIMITED_RETENTION,
  MAX_CHARS,
  MAX_DOCUMENTS,
  apiGroup,
  auditFields,
  branchNameOk,
  bundleDirectory,
  bundleFree,
  createBundle,
  decideProposal,
  inspectRepo,
  ownedKind,
  proposalPathOk,
  proposeArgs,
  quantityMillibytes,
  renderJson,
  renderPreview,
  repoHeadOf,
  retentionValue,
  runGit,
  runProposal,
  scanDocuments,
  screenedYamlDocs,
  strictProposalPass,
  summaryOk,
  terminalConfirm,
  verifierReason,
} from "../src/gitops.mjs";
import { astHasSecret, parseStrictYamlDocs } from "../src/option-change.mjs";
import { scrubText } from "../src/scrub.mjs";
import { ownershipRedirect } from "../src/policy.mjs";
import { unifiedDiff } from "../src/unified-diff.mjs";
import { passEnvelope } from "../src/verifier.mjs";
import { reviewVisibleText } from "../src/verifier-proposals.mjs";
import {
  COMMAND_LINE,
  COVERAGE_LINE,
  FRESH,
  NOW,
  PATH_IN_REPO,
  POST_CHECK_COMMAND,
  POST_CHECK_LINE,
  STATEFULSET,
  TODAY,
  application,
  argvOf,
  auditRecords,
  connect,
  counting,
  environments,
  ephemeralStorage,
  jbodStorage,
  kafka,
  kafkaUser,
  keep,
  nodePool,
  persistentStorage,
  postCheckLinesOf,
  replying,
  repoRoot,
  runBounded,
  runCli,
  temp,
  topic,
  treeText,
  withoutPatch,
  withoutPostCheck,
  workspace,
} from "./gitops-fixture.mjs";
import { git, gitEnv, gitText, makeGitHome, makeRepo } from "./git-fixture.mjs";
import { RISK_CHECKLIST, lookupDetails, lookupRecord, planScript, riskEnvelope, startFixture } from "./verifier-fixture.mjs";

const ENVS = listEnvironments({ environments: environments() });
const MARKED = topic(6, { note: "UNIQUE-MANIFEST-7731" });
const MARKED_BASE = topic(3, { note: "UNIQUE-BASE-4410" });
const VIOLATION = (rule = "verifier:rule/invalid-manifest-field", category = "ksre:violation-category/unsatisfiable-config") => ({
  code: category,
  category,
  rule,
  message: "The manifest field is not valid for the pinned schema.",
});

// Every outcome the tests produce is kept here, so the last tests can scan them all.
const outputs = [];
function capture(label, stdout, json = false) {
  outputs.push({ label, stdout, json });
}

let gitHome;
async function isolatedGit() {
  gitHome ??= await makeGitHome("gitops");
  keep(gitHome);
  return gitEnv(gitHome);
}

async function withFixture(script, body) {
  const fixture = await startFixture(script);
  try {
    return await body(fixture, { baseUrl: fixture.url, timeoutMs: 2000 });
  } finally {
    await fixture.close();
  }
}

function decide(overrides = {}, verifier = undefined) {
  return decideProposal({
    cluster: "demo",
    proposed: topic(6),
    base: topic(3),
    path: PATH_IN_REPO,
    environments: ENVS,
    judgeConfig: { enabled: false },
    ...overrides,
  }, { now: NOW, verifier });
}

function preview(decision) {
  return renderPreview({ decision, word: decision.word, reason: decision.reason });
}

function jsonOf(decision, created) {
  return renderJson({ decision, word: decision.word, reason: decision.reason, created });
}

// Neither the proposed text nor the base nor a diff of them reaches what a person reads.
function assertNotShown(decision, secrets, label = "") {
  assert.equal(decision.patch, null, `${label} patch`);
  const shown = [preview(decision), JSON.stringify(jsonOf(decision))];
  for (const text of shown) {
    for (const secret of secrets) assert.equal(text.includes(secret), false, `${label} shows ${secret}`);
    assert.equal(/^@@ |\n@@ |--- a\/|--- \/dev\/null/.test(text), false, `${label} shows a diff`);
    assert.equal(text.includes("Manifest ("), false, `${label} shows a manifest label`);
  }
  assert.equal(jsonOf(decision).patch, null, `${label} json patch`);
}

// ---- the decision, step by step (a scripted verifier answers)

test("a proposal that passes every step is allow, and the verifier gets the exact text on the proposal gate", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const proposed = topic(6);
    const decision = await decide({ proposed }, verifier);
    assert.equal(decision.word, "allow");
    assert.equal(decision.stage, "verified");
    assert.equal(decision.verified, true);
    assert.match(decision.id, /^sha256:[0-9a-f]{64}$/);
    assert.equal(fixture.requests.length, 1);
    const [request] = fixture.requests;
    assert.equal(request.url, "/v1/check-manifest");
    assert.equal(request.body.manifest_yaml, proposed);
    assert.equal(request.body.mutation, "gitops-commit");
    assert.equal(request.body.gate_context, "proposal");
    assert.equal(decision.patch.manifest_yaml, proposed);
    assert.equal(decision.patch.diff, unifiedDiff(topic(3), proposed, { path: PATH_IN_REPO }));
    assert.deepEqual(decision.targets, [{ api_version: "kafka.strimzi.io/v1", kind: "KafkaTopic", name: "events", namespace: "kafka" }]);
    assert.equal(decision.environment.gitopsController, "argocd");
    assert.equal(decision.environment.ownership, "fresh");
    assert.equal(decision.judge.enabled, false);
    // A new file has /dev/null for its old name.
    const created = await decide({ base: null }, verifier);
    assert.equal(created.word, "allow");
    assert.match(created.patch.diff, /^--- \/dev\/null\n\+\+\+ b\/clusters\/demo\/events\.yaml\n/);
    capture("allow", preview(decision));
  });
});

test("the id is the hash of the environment, the path, the proposed text and the base text", async () => {
  const one = await decide({}, { fetchImpl: replying(passEnvelope("check_manifest", "proposal")) });
  const same = await decide({}, { fetchImpl: replying(passEnvelope("check_manifest", "proposal")) });
  assert.equal(one.id, same.id);
  const ids = new Set([one.id]);
  for (const change of [{ cluster: "plain" }, { path: "other/events.yaml" }, { proposed: topic(7) }, { base: topic(2) }, { base: null }]) {
    ids.add((await decide(change, { fetchImpl: replying(passEnvelope("check_manifest", "proposal")) })).id);
  }
  assert.equal(ids.size, 6);
});

test("a credential or a Secret in the proposed text or the base is block, with no request and nothing shown", async () => {
  const cases = {
    "a password pair": `${topic(6)}# password: hunter2\n`,
    "a Bearer value": topic(6).replace("replicas: 3", "replicas: 3\n  note: Bearer abcdefghijklmnopqrstuvwxyz0123456789"),
    "a PEM header": `${topic(6)}# -----BEGIN PRIVATE KEY-----\n`,
    "a Secret with no data": "apiVersion: v1\nkind: Secret\nmetadata:\n  name: demo\n",
    "a Secret with data": "apiVersion: v1\nkind: Secret\nmetadata:\n  name: demo\ndata:\n  a: Yg==\n",
    "a quoted Secret kind": "apiVersion: v1\nkind: \"Secret\"\nmetadata:\n  name: demo\n",
    "a Secret kind in flow style": '{"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "demo"}}\n',
    "a credential key": topic(6).replace("replicas: 3", "replicas: 3\n  apiKey: abc"),
  };
  for (const [label, text] of Object.entries(cases)) {
    for (const where of ["proposed", "base"]) {
      await withFixture({ kind: "pass" }, async (fixture, verifier) => {
        const decision = await decide(where === "proposed" ? { proposed: text, base: MARKED_BASE } : { proposed: MARKED, base: text }, verifier);
        assert.equal(decision.word, "block", `${label} in ${where}`);
        assert.equal(decision.stage, "credential", `${label} in ${where}`);
        assert.equal(fixture.requests.length, 0, `${label} in ${where} sent a request`);
        assertNotShown(decision, ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410", "hunter2", "abcdefghijklmnopqrstuvwxyz0123456789", "Yg=="], `${label} in ${where}`);
        assert.match(decision.requiredCheck, /Remove the credential/);
        capture(`credential ${label} ${where}`, preview(decision));
      });
    }
  }
});

test("a document that cannot be identified is block, and so is an empty file or more than 20 documents", async () => {
  const manyDocuments = Array.from({ length: MAX_DOCUMENTS + 1 }, (_, index) => topic(3, { name: `topic-${index}` })).join("---\n");
  const cases = {
    "no kind": topic(6).replace("kind: KafkaTopic\n", ""),
    "no apiVersion": topic(6).replace("apiVersion: kafka.strimzi.io/v1\n", ""),
    "no metadata": "apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nspec:\n  partitions: 3\n",
    "no name": topic(6).replace("  name: events\n", ""),
    "a generated name": topic(6).replace("  name: events\n", "  generateName: events-\n"),
    "a flow mapping": '{"apiVersion": "kafka.strimzi.io/v1", "kind": "KafkaTopic", "metadata": {"name": "events"}}\n',
    "metadata in flow style": topic(6).replace(/metadata:\n(?: {2}.*\n)+?(?=spec:)/, "metadata: {name: events}\n"),
    "a repeated kind": `${topic(6)}kind: Kafka\n`,
    "a repeated metadata": `${topic(6)}metadata:\n  name: other\n`,
    "a quoted key": topic(6).replace("kind: KafkaTopic", '"kind": KafkaTopic'),
    "an anchor": topic(6).replace("kind: KafkaTopic", "kind: &a KafkaTopic"),
    "a tag": topic(6).replace("kind: KafkaTopic", "kind: !!str KafkaTopic"),
    "a block scalar kind": topic(6).replace("kind: KafkaTopic", "kind: |\n  KafkaTopic"),
    "a name with a space": topic(6).replace("name: events\n  namespace", "name: two words\n  namespace"),
    "a tab in metadata": topic(6).replace("  name: events\n", "\tname: events\n"),
    "a list at the top": "- apiVersion: kafka.strimzi.io/v1\n  kind: KafkaTopic\n",
    "a directive": `%YAML 1.2\n${topic(6)}`,
    "an end marker": `${topic(6)}...\n`,
    "text after a separator": `--- text\n${topic(6)}`,
    "an empty file": "",
    "only blank lines": "\n\n  \n",
    "only comments": "# nothing here\n",
    "only separators": "---\n---\n",
    "too many documents": manyDocuments,
    "one bad document of two": `${topic(6)}---\napiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\n`,
  };
  for (const [label, text] of Object.entries(cases)) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ proposed: text }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "unreadable", label);
      assert.equal(fixture.requests.length, 0, `${label} sent a request`);
      assert.match(decision.reason, /cannot be identified|holds no document|more than 20/, label);
      assertNotShown(decision, [text.length > 20 ? "retention.ms" : "no-such-text"], label);
      capture(`unreadable ${label}`, preview(decision));
    });
  }
});

test("what the Strimzi operator owns is redirect with the write gate's invariants, and nothing is sent", async () => {
  const doc = (apiVersion, kind) => `apiVersion: ${apiVersion}\nkind: ${kind}\nmetadata:\n  name: demo-owned\n  namespace: kafka\n`;
  const cases = {
    statefulset: [STATEFULSET, "ksre:ownership-invariant/R4"],
    "a StatefulSet in short form": [doc("apps/v1", "statefulset"), "ksre:ownership-invariant/R4"],
    "a StrimziPodSet": [doc("core.strimzi.io/v1beta2", "StrimziPodSet"), "ksre:ownership-invariant/R5"],
    "a StrimziPodSet before a StatefulSet": [`${doc("core.strimzi.io/v1beta2", "StrimziPodSet")}---\n${doc("apps/v1", "StatefulSet")}`, "ksre:ownership-invariant/R5"],
    "a Pod": [doc("v1", "Pod"), "harness:operator-managed-workload"],
    "a PersistentVolumeClaim": [doc("v1", "PersistentVolumeClaim"), "ksre:ownership-invariant/R2"],
    "an owned kind after a good one": [`${topic(6)}---\n${doc("v1", "PersistentVolumeClaim")}`, "ksre:ownership-invariant/R2"],
    "an owned kind before another group": [`${doc("v1", "Pod")}---\n${doc("apps/v1", "Deployment")}`, "harness:operator-managed-workload"],
  };
  for (const [label, [text, invariant]] of Object.entries(cases)) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ proposed: text, cluster: "unknown-env" }, verifier);
      assert.equal(decision.word, "redirect", label);
      assert.equal(decision.redirect.invariant, invariant, label);
      assert.ok(decision.reason.includes(`(${invariant})`), label);
      assert.match(decision.reason, /Do not propose it here/, label);
      assert.equal(fixture.requests.length, 0, `${label} sent a request`);
      assertNotShown(decision, ["image: example"], label);
      capture(`redirect ${label}`, preview(decision));
    });
  }
});

test("the owner wording is the one the write gate uses for the same kinds", () => {
  const pvc = ownershipRedirect("kubectl delete pvc data-demo-0", { gitopsManaged: false });
  const workload = ownershipRedirect("kubectl scale statefulset demo-kafka --replicas=0", { gitopsManaged: false });
  assert.equal(ownedKind("PersistentVolumeClaim").invariant, pvc.invariant);
  assert.equal(ownedKind("PersistentVolumeClaim").target, pvc.target);
  assert.equal(workload.invariant, "ksre:ownership-invariant/R4");
  assert.equal(ownedKind("StatefulSet").invariant, workload.invariant);
  assert.equal(ownedKind("StatefulSet").target, workload.target);
  assert.equal(ownedKind("StatefulSet").reason, workload.reason);
  // A StrimziPodSet is its own invariant, R5, with the wording the write gate uses for it.
  const podSet = ownershipRedirect("kubectl delete strimzipodset demo-broker", { gitopsManaged: false });
  assert.equal(podSet.invariant, "ksre:ownership-invariant/R5");
  for (const kind of ["StrimziPodSet", "strimzipodsets", "sps"]) {
    assert.equal(ownedKind(kind).invariant, podSet.invariant, kind);
    assert.equal(ownedKind(kind).target, podSet.target, kind);
  }
  for (const kind of ["statefulset", "statefulsets", "sts"]) assert.equal(ownedKind(kind).invariant, workload.invariant, kind);
  // A Pod has no ownership invariant in the pinned ontology, so its rule stays the harness's own.
  assert.equal(ownedKind("Pod").invariant, "harness:operator-managed-workload");
  for (const kind of ["KafkaTopic", "Kafka", "KafkaNodePool", "Application", "ConfigMap", "Deployment"]) assert.equal(ownedKind(kind), null, kind);
});

test("a document outside the Strimzi and Argo CD groups is block, and nothing is sent", async () => {
  const doc = (apiVersion, kind) => `apiVersion: ${apiVersion}\nkind: ${kind}\nmetadata:\n  name: demo-other\n  namespace: kafka\n`;
  const cases = {
    "a core ConfigMap": doc("v1", "ConfigMap"),
    "a Deployment": doc("apps/v1", "Deployment"),
    "a look-alike group": doc("kafka.strimzi.io.example.com/v1", "KafkaTopic"),
    "a prefixed group": doc("evil-kafka.strimzi.io/v1", "KafkaTopic"),
    "another project's group": doc("argoproj.io.example/v1", "Application"),
    "one document of two": `${topic(6)}---\n${doc("v1", "ConfigMap")}`,
  };
  for (const [label, text] of Object.entries(cases)) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ proposed: text, cluster: "unknown-env" }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "group", label);
      assert.match(decision.reason, /Strimzi and Argo CD manifests only/, label);
      assert.equal(fixture.requests.length, 0, `${label} sent a request`);
      assertNotShown(decision, ["apiVersion: v1", "kind: ConfigMap"], label);
      capture(`group ${label}`, preview(decision));
    });
  }
  assert.equal(apiGroup("kafka.strimzi.io/v1"), "kafka.strimzi.io");
  assert.equal(apiGroup("v1"), "");
  // The supported groups reach the verifier.
  for (const text of [topic(6), application(), "apiVersion: core.strimzi.io/v1beta2\nkind: Anything\nmetadata:\n  name: a\n"]) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      await decide({ proposed: text }, verifier);
      assert.equal(fixture.requests.length, 1);
    });
  }
});

test("an environment that is unknown, unrecorded, stale or not GitOps managed is deny, and nothing is sent", async () => {
  const cases = {
    "not in the config": ["nowhere", /is not in the config/, null],
    unrecorded: ["unrecorded", /Ownership evidence for unrecorded is missing\. The proposal is refused until it is recorded or renewed\./, "missing"],
    stale: ["old", /Ownership evidence for old is stale\. The proposal is refused until it is recorded or renewed\./, "stale"],
    "not GitOps managed": ["plain", /does not say gitopsManaged: true in its ownership block/, "fresh"],
  };
  for (const [label, [cluster, pattern, state]] of Object.entries(cases)) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ cluster, proposed: MARKED, base: MARKED_BASE }, verifier);
      assert.equal(decision.word, "deny", label);
      assert.match(decision.reason, pattern, label);
      assert.equal(decision.environment.ownership, state, label);
      assert.equal(fixture.requests.length, 0, `${label} sent a request`);
      assertNotShown(decision, ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410"], label);
      capture(`deny ${label}`, preview(decision));
    });
  }
  // The evidence is judged at the clock it is given, so the same environment is stale later.
  const later = await decideProposal({ cluster: "demo", proposed: topic(6), base: topic(3), path: PATH_IN_REPO, environments: ENVS }, { now: new Date("2027-03-01T00:00:00Z"), verifier: { fetchImpl: replying(passEnvelope("check_manifest", "proposal")) } });
  assert.equal(later.word, "deny");
  assert.equal(later.environment.ownership, "stale");
});

test("the steps run in the brief's order: the first match wins", async () => {
  const doc = (apiVersion, kind) => `apiVersion: ${apiVersion}\nkind: ${kind}\nmetadata:\n  name: demo-order\n`;
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const secretAndUnreadable = await decide({ proposed: "kind: Secret\n" }, verifier);
    assert.equal(secretAndUnreadable.stage, "credential");
    const unreadableAndOwned = await decide({ proposed: `${doc("v1", "Pod")}---\nkind: Pod\n` }, verifier);
    assert.equal(unreadableAndOwned.stage, "unreadable");
    const ownedAndForeign = await decide({ proposed: `${doc("apps/v1", "Deployment")}---\n${doc("apps/v1", "StatefulSet")}` }, verifier);
    assert.equal(ownedAndForeign.word, "redirect");
    const foreignAndUnknownEnvironment = await decide({ proposed: doc("v1", "ConfigMap"), cluster: "nowhere" }, verifier);
    assert.equal(foreignAndUnknownEnvironment.stage, "group");
    const staleAndPlain = await decide({ cluster: "old" }, verifier);
    assert.equal(staleAndPlain.stage, "ownership");
    assert.equal(fixture.requests.length, 0);
  });
});

test("an unverified patch is block, whatever the verifier or the connection says, and it is never shown", async () => {
  const scripts = {
    repair: { kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] },
    block: { kind: "scripted", verdict: "block", claim: "observed", violations: [VIOLATION("verifier:rule/strimzi-forbidden-key", "ksre:violation-category/dangerous-default")] },
    escalate: { kind: "scripted", verdict: "escalate", claim: "cited", violations: [VIOLATION("ksre:config-invariant/availability-risk", "ksre:violation-category/unsatisfiable-config")] },
    "a pass with claim status unverified": { kind: "scripted", verdict: "pass", claim: "unverified", violations: [] },
    "a pass with a violation": { kind: "scripted", verdict: "pass", claim: "cited", violations: [VIOLATION()] },
    "a no-match repair": { kind: "nohit" },
    "the wrong ontology": { kind: "version" },
    "the wrong digest": { kind: "digest" },
    "write authority granted": { kind: "authority" },
    "a reply that is not an envelope": { kind: "malformed" },
  };
  for (const [label, script] of Object.entries(scripts)) {
    await withFixture(script, async (fixture, verifier) => {
      const decision = await decide({ proposed: MARKED, base: MARKED_BASE }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "verifier", label);
      assert.equal(decision.verified, false, label);
      assert.equal(fixture.requests.length, 1, label);
      assert.match(decision.reason, /^The verifier did not pass the proposed manifest\. /, label);
      assert.equal(typeof decision.requiredCheck, "string", label);
      assertNotShown(decision, ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410"], label);
      capture(`verifier ${label}`, preview(decision));
    });
  }
  // The verifier is down, slow, or answers with a bad status.
  const down = await startFixture({ kind: "pass" });
  const closedUrl = down.url;
  await down.close();
  const wrongStatus = replying(passEnvelope("check_manifest", "proposal"), 500);
  const notJson = replying("<html>nope</html>");
  const marker = replying({ ...passEnvelope("check_manifest", "proposal"), note: "SYNTHETIC-SECRET-MARKER-down1" });
  const ways = {
    unreachable: { baseUrl: closedUrl, timeoutMs: 500 },
    "a bad status": { baseUrl: "http://127.0.0.1:9", timeoutMs: 500, fetchImpl: wrongStatus },
    "not JSON": { baseUrl: "http://127.0.0.1:9", timeoutMs: 500, fetchImpl: notJson },
    "a secret marker in the reply": { baseUrl: "http://127.0.0.1:9", timeoutMs: 500, fetchImpl: marker },
    "a bad timeout setting": { baseUrl: "http://127.0.0.1:9", timeoutMs: 1 },
    "a bad url": { baseUrl: "https://example.invalid", timeoutMs: 500 },
  };
  for (const [label, verifier] of Object.entries(ways)) {
    const decision = await decide({ proposed: MARKED, base: MARKED_BASE }, verifier);
    assert.equal(decision.word, "block", label);
    assert.equal(decision.verified, false, label);
    assertNotShown(decision, ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410", "SYNTHETIC-SECRET-MARKER"], label);
    capture(`verifier ${label}`, preview(decision));
  }
  const unreachable = await decide({}, ways.unreachable);
  assert.equal(unreachable.verification.failureMode, "timeout");
  assert.ok(unreachable.verification.rules.includes("verifier:rule/verifier-unreachable"));
  assert.match(unreachable.reason, /The verifier could not be reached\./);
  assert.equal(/Failure mode timeout/.test(unreachable.reason), false);
  assert.match(unreachable.requiredCheck, /Confirm the verifier answers on loopback/);
  // A verifier that never answers.
  await withFixture({ hang: true }, async (fixture) => {
    const decision = await decide({ proposed: MARKED }, { baseUrl: fixture.url, timeoutMs: 100 });
    assert.equal(decision.word, "block");
    assert.equal(decision.verification.failureMode, "timeout");
    assert.ok(decision.verification.rules.includes("verifier:rule/evaluation-timeout"));
    assert.match(decision.reason, /Failure mode timeout/);
    assert.equal(decision.reason.includes("The verifier could not be reached."), false);
    assert.equal(decision.requiredCheck, "Confirm the verifier answers on loopback, then check this block again.");
    assertNotShown(decision, ["UNIQUE-MANIFEST-7731"]);
  });
  // A verifier that throws, whatever the reason.
  const thrown = await decide({ proposed: MARKED }, { fetchImpl: async () => { throw new Error("boom"); } });
  assert.equal(thrown.word, "block");
  assertNotShown(thrown, ["UNIQUE-MANIFEST-7731", "boom"]);
});

function schemaEnvelope(rule) {
  const envelope = passEnvelope("check_manifest", "proposal");
  envelope.result.verdict = "repair";
  envelope.result.deterministic_verdict = "repair";
  envelope.result.claim_status = "unverified";
  envelope.result.quarantined = false;
  envelope.result.failure_mode = "unknown-schema-or-version";
  envelope.result.violations = [{
    code: "ksre:violation-category/unknown-schema-or-version",
    category: "ksre:violation-category/unknown-schema-or-version",
    rule,
    message: "The API version is not in the pinned schemas.",
  }];
  return envelope;
}

test("an unsupported api version is a schema check, and a pin mismatch is not a loopback failure", async () => {
  const loopback = "Confirm the verifier answers on loopback, then check this block again.";
  const pinned = "Confirm the running verifier matches the pinned ontology version and bundle digest, then check this block again.";
  const schema = "Compare the API version and schema of this block with the reference pinned in the verifier before this block is used.";
  const proposed = topic(6).replace("apiVersion: kafka.strimzi.io/v1\n", "apiVersion: kafka.strimzi.io/v1beta2\n");
  const seen = counting(replying(schemaEnvelope("verifier:rule/unknown-manifest-schema")));
  const unknown = await decide({ proposed }, { baseUrl: "http://127.0.0.1:9", timeoutMs: 500, fetchImpl: seen.fetchImpl });
  assert.equal(unknown.word, "block");
  assert.equal(unknown.verification.failureMode, "unknown-schema-or-version");
  assert.deepEqual(unknown.verification.rules, ["verifier:rule/unknown-manifest-schema"]);
  assert.equal(seen.calls[0].body.manifest_yaml.includes("kafka.strimzi.io/v1beta2"), true);
  assert.equal(unknown.requiredCheck, schema);
  assert.equal(unknown.requiredCheck.includes("loopback"), false);
  assert.match(unknown.reason, /Failure mode unknown-schema-or-version/);
  assert.equal(preview(unknown).includes(loopback), false);
  assertNotShown(unknown, ["retention.ms"]);

  await withFixture({ kind: "version" }, async (_fixture, verifier) => {
    const decision = await decide({}, verifier);
    assert.equal(decision.verification.failureMode, "unknown-schema-or-version");
    assert.ok(decision.verification.rules.includes("verifier:rule/ontology-version-mismatch"));
    assert.equal(decision.requiredCheck, pinned);
    assert.equal(decision.requiredCheck.includes("loopback"), false);
  });
  await withFixture({ kind: "digest" }, async (_fixture, verifier) => {
    const decision = await decide({}, verifier);
    assert.equal(decision.verification.failureMode, "unknown-schema-or-version");
    assert.ok(decision.verification.rules.includes("verifier:rule/bundle-digest-mismatch"));
    assert.equal(decision.requiredCheck, pinned);
  });
  await withFixture({ kind: "malformed" }, async (_fixture, verifier) => {
    const decision = await decide({}, verifier);
    assert.equal(decision.verification.failureMode, "malformed-reply");
    assert.equal(decision.requiredCheck, loopback);
    assert.match(decision.reason, /Failure mode malformed-reply/);
  });
});

test("strictProposalPass is true for one shape only", () => {
  const good = () => ({ envelope: passEnvelope("check_manifest", "proposal"), sent: true });
  assert.equal(strictProposalPass(good()), true);
  const change = (mutate) => {
    const reply = good();
    mutate(reply);
    return strictProposalPass(reply);
  };
  const cases = {
    "not sent": (reply) => { reply.sent = false; },
    "sent missing": (reply) => { delete reply.sent; },
    "no envelope": (reply) => { delete reply.envelope; },
    "another tool": (reply) => { reply.envelope.tool = "check_config"; },
    "the evaluate_risk tool": (reply) => { reply.envelope.tool = "evaluate_risk"; },
    "write authority": (reply) => { reply.envelope.grants_write_authority = true; },
    "write authority missing": (reply) => { delete reply.envelope.grants_write_authority; },
    "the tool-execution gate": (reply) => { reply.envelope.result.gate_context = "tool-execution"; },
    "no gate": (reply) => { delete reply.envelope.result.gate_context; },
    repair: (reply) => { reply.envelope.result.verdict = "repair"; reply.envelope.result.deterministic_verdict = "repair"; },
    block: (reply) => { reply.envelope.result.verdict = "block"; reply.envelope.result.deterministic_verdict = "block"; },
    escalate: (reply) => { reply.envelope.result.verdict = "escalate"; reply.envelope.result.deterministic_verdict = "escalate"; },
    "verdicts disagree": (reply) => { reply.envelope.result.deterministic_verdict = "repair"; },
    unverified: (reply) => { reply.envelope.result.claim_status = "unverified"; },
    "no claim status": (reply) => { delete reply.envelope.result.claim_status; },
    "an unknown claim status": (reply) => { reply.envelope.result.claim_status = "trusted"; },
    quarantined: (reply) => { reply.envelope.result.quarantined = true; },
    "quarantine missing": (reply) => { delete reply.envelope.result.quarantined; },
    "a violation": (reply) => { reply.envelope.result.violations = [VIOLATION()]; },
    "violations missing": (reply) => { delete reply.envelope.result.violations; },
    "a failure mode": (reply) => { reply.envelope.result.failure_mode = "timeout"; },
    "a judge member": (reply) => { reply.envelope.result.judge = { action: "annotate", note: "advisory" }; },
  };
  for (const [label, mutate] of Object.entries(cases)) assert.equal(change(mutate), false, label);
  for (const odd of [undefined, null, {}, [], "pass", { envelope: "pass", sent: true }]) assert.equal(strictProposalPass(odd), false);
  assert.equal(change((reply) => { reply.envelope.result.claim_status = "observed"; }), true);
});

test("the verifier's reason is withheld, as the report code withholds it, when it looks like a credential or an opaque token", async () => {
  const opaque = VIOLATION("ksre:x/aaaaaaaaaaaaaaaaaaaaaaaa1bbbb", "ksre:violation-category/unsatisfiable-config");
  await withFixture({ kind: "scripted", verdict: "repair", claim: "cited", violations: [opaque] }, async (fixture, verifier) => {
    const decision = await decide({ proposed: MARKED }, verifier);
    assert.match(decision.reason, /The verifier's codes and rules were withheld because they held a credential or an opaque token\./);
    assert.equal(decision.reason.includes("aaaaaaaaaaaaaaaaaaaaaaaa1bbbb"), false);
    // The reply path gives the same sentence for the same answer.
    const reviewed = await reviewVisibleText(`Try this.\n\n\`\`\`yaml\n${MARKED}\`\`\`\n`, { ...verifier, gateContext: "proposal" });
    assert.equal(reviewed.checks[0].reasonWithheld, true);
    assert.equal(decision.reason.includes(reviewed.checks[0].reason), true);
    assert.equal(verifierReason(passEnvelope("check_manifest", "proposal")).startsWith("Verifier verdict pass."), true);
  });
});

// ---- the optional judge, with a scripted verifier

function judgeReply(kind) {
  const checklist = RISK_CHECKLIST.map((item) => ({ ...item }));
  if (kind === "pass") return riskEnvelope({ verdict: "pass", claim: "cited", judgeDetails: { enabled: true, status: "pass", called: true, impact: "high-impact", verdict: "pass" } });
  return riskEnvelope({
    gate: "proposal",
    verdict: "escalate",
    deterministic: "pass",
    violations: [],
    claim: "cited",
    judge: { action: "escalate", note: "judge-escalation" },
    judgeDetails: { enabled: true, status: "escalate", called: true, impact: "high-impact", verdict: "escalate", requires_human_confirmation: true, advisory: { rationale: "Run kubectl delete pod first.", checklist } },
  });
}

test("with the judge on, a verified proposal is asked about once, and the judge can only raise allow to ask", async () => {
  const on = { enabled: true, url: "http://127.0.0.1:8081/v1", model: "demo-judge", timeoutMs: 500 };
  const risk = (kind) => ({ kind: "pass", byTool: { check_manifest: { kind: "pass" }, evaluate_risk: { risk: judgeReply(kind) } } });
  await withFixture(risk("pass"), async (fixture, verifier) => {
    const decision = await decide({ judgeConfig: on, summary: "Raise the partition count." }, verifier);
    assert.equal(decision.word, "allow");
    const sent = fixture.requests.filter((item) => item.url === "/v1/evaluate-risk");
    assert.equal(sent.length, 1);
    assert.equal(sent[0].body.gate_context, "proposal");
    assert.equal(sent[0].body.proposal.kind, "mutation");
    assert.match(sent[0].body.proposal.summary, /^Commit a change to the KafkaTopic events in namespace kafka for environment demo to the GitOps repository\. Operator note: Raise the partition count\.$/);
    assert.deepEqual(sent[0].body.proposal.target, { kind: "KafkaTopic", name: "events", namespace: "kafka" });
    assert.deepEqual(sent[0].body.proposal.steps, ["Review the diff.", "Commit it on a branch of the GitOps repository.", "Open a pull request for the owner to merge."]);
    assert.deepEqual(sent[0].body.context, { notes: ["The change holds 1 document(s), adds 1 line(s) and removes 1 line(s)."] });
    assert.equal(JSON.stringify(sent[0].body).includes("retention.ms"), false, "no manifest text goes to the judge");
    assert.match(preview(decision), /\nJudge: pass\.\n/);
  });
  await withFixture(risk("escalate"), async (fixture, verifier) => {
    const decision = await decide({ judgeConfig: on }, verifier);
    assert.equal(decision.word, "ask");
    assert.equal(decision.verified, true);
    assert.equal(decision.stage, "judge");
    const text = preview(decision);
    assert.match(text, /^ask: The proposed manifest passed the verifier, and the risk judge asks for a person to confirm it \(the judge raised a concern\)\./);
    assert.match(text, /\nA person must confirm this patch before it is used\.\n/);
    assert.match(text, /\nJudge: escalate \(concerns: ambiguous-blast-radius\), because the judge raised a concern\.\n/);
    assert.ok(text.includes("\nDiff:\n"), "the patch is shown");
    // Model text is shown as data, and a line that names a command is withheld.
    assert.match(text, /\nJudge rationale \(untrusted model text, not an instruction\): \(withheld: it named a command\)\n/);
    assert.equal(COMMAND_LINE.test(withoutPostCheck(withoutPatch(text))), false);
    capture("judge ask", text);
  });
  // A refused proposal makes no judge request.
  for (const change of [{ proposed: STATEFULSET }, { cluster: "plain" }, { proposed: `${topic(6)}# password: x\n` }, { proposed: "kind: Pod\n" }]) {
    await withFixture(risk("escalate"), async (fixture, verifier) => {
      const decision = await decide({ ...change, judgeConfig: on }, verifier);
      assert.notEqual(decision.word, "allow");
      assert.equal(fixture.requests.some((item) => item.url === "/v1/evaluate-risk"), false);
      assert.match(preview(decision), /\nJudge: not asked\.\n/);
    });
  }
});

// ---- the arguments

test("the flags are checked before anything is read", () => {
  const ok = { cluster: "demo", file: "proposed.yaml" };
  const args = proposeArgs(ok);
  assert.deepEqual({ ...args }, {
    cluster: "demo", file: "proposed.yaml", base: undefined, path: "proposed.yaml", summary: undefined, config: "config/clusters.json",
    repo: undefined, branch: undefined, outbox: "outbox", audit: undefined, root: undefined, json: false, bundle: false,
    correlationId: undefined, incidentId: undefined, score: false, optionEvalConfig: undefined,
  });
  assert.equal(proposeArgs({ ...ok, score: true }).score, true);
  assert.equal(proposeArgs({ ...ok, score: true, "option-eval-config": "eval.json" }).optionEvalConfig, "eval.json");
  assert.equal(proposeArgs({ ...ok, file: "some/dir/topic.yaml" }).path, "topic.yaml");
  assert.equal(proposeArgs({ ...ok, json: true, bundle: true }).json, true);
  const bad = {
    "no cluster": [{ file: "a.yaml" }, /needs --cluster/],
    "no file": [{ cluster: "demo" }, /needs --file/],
    "a cluster flag with no value": [{ ...ok, cluster: true }, /--cluster needs a value/],
    "an empty file value": [{ ...ok, file: "" }, /--file needs a value/],
    "a bad cluster name": [{ ...ok, cluster: "a;b" }, /not a valid environment name/],
    "a json value": [{ ...ok, json: "x" }, /--json takes no value/],
    "a bundle value": [{ ...ok, bundle: "x" }, /--bundle takes no value/],
    "repo without branch": [{ ...ok, repo: "clone" }, /--repo and --branch go together/],
    "branch without repo": [{ ...ok, branch: "b" }, /--repo and --branch go together/],
    "base with repo": [{ ...ok, repo: "clone", branch: "b", base: "old.yaml" }, /--base cannot be used with --repo/],
    "a path with a space": [{ ...ok, path: "my topic.yaml" }, /--path must be a relative path/],
    "a default path that does not fit": [{ ...ok, file: "my topic.yaml" }, /--path must be a relative path/],
    "a summary with a credential": [{ ...ok, summary: "password=hunter2" }, /--summary must be one plain line/],
    "a score value": [{ ...ok, score: "x" }, /--score takes no value/],
    "a scorer config without --score": [{ ...ok, "option-eval-config": "eval.json" }, /--option-eval-config goes with --score/],
  };
  for (const [label, [flags, pattern]] of Object.entries(bad)) assert.throws(() => proposeArgs(flags), pattern, label);
  for (const flag of ["yes", "y", "approve", "approved", "auto-approve", "force", "confirm", "assume-yes"]) {
    assert.throws(() => proposeArgs({ ...ok, [flag]: true }), /takes no .* flag\. Only a person at a terminal can approve a write/, flag);
    assert.throws(() => proposeArgs({ ...ok, [flag]: "yes" }), /takes no .* flag/, flag);
  }
});

test("a path, a branch and a summary are held to their rules", () => {
  for (const good of ["a.yaml", "clusters/demo/events.yaml", "a/b/c-d_e.f+g@h.yaml", "deep/.hidden.yaml"]) assert.equal(proposalPathOk(good), true, good);
  for (const bad of ["", "/abs.yaml", "../x.yaml", "a/../x.yaml", "a//b.yaml", "./a.yaml", "a/./b", "~/x", "C:/x", "https://x/y", "a\\b", "a\nb", "a b", "a;b", "a$b", ".git/config", "a/.GIT/x", "a/.git", "a".repeat(201), "password=x.yaml", "é.yaml"]) assert.equal(proposalPathOk(bad), false, JSON.stringify(bad));
  for (const good of ["propose/events", "a", "a.b-c_d/e", "fix-1.2", "A".repeat(100)]) assert.equal(branchNameOk(good), true, good);
  for (const bad of ["", "-a", ".a", "/a", "a/", "a//b", "a..b", "a.lock", "a/b.lock", "a/.b", "a.", "HEAD", "a b", "a~1", "a^", "a:b", "a?", "a*", "a[b", "a\\b", "a@{1}", "A".repeat(101), null, undefined, 7]) assert.equal(branchNameOk(bad), false, String(bad));
  for (const good of ["Raise the partition count for the events topic.", "a", "word ".repeat(40).trim()]) assert.equal(summaryOk(good), true, good.slice(0, 30));
  const bad = ["", "  ", "x".repeat(201), "a;b", "a&b", "a|b", "a`b`", "a<b", "a>b", "a$b", "a\nb", "a\rb", "a\u0007b", "password: hunter2", "token=abc", "Bearer abcdefghijklmnopqrstuvwxyz0123456789", "abcdefghij0123456789abcdefghij", "-----BEGIN PRIVATE KEY-----", 5, null];
  for (const value of bad) assert.equal(summaryOk(value), false, JSON.stringify(value)?.slice(0, 30));
});

// ---- the scanner

test("the scanner reads the top level of each document and nothing else", () => {
  const events = { apiVersion: "kafka.strimzi.io/v1", kind: "KafkaTopic", name: "events", namespace: "kafka" };
  assert.deepEqual(scanDocuments(topic(6)).documents, [events]);
  assert.deepEqual(scanDocuments(topic(6).replaceAll("\n", "\r\n")).documents, [events]);
  assert.deepEqual(scanDocuments(`---\n${topic(6)}`).documents, [events]);
  assert.deepEqual(scanDocuments(`# top comment\n${topic(6)}---\n`).documents, [events]);
  assert.deepEqual(scanDocuments(topic(6).replace("kind: KafkaTopic", 'kind: "KafkaTopic" # the kind')).documents, [events]);
  assert.deepEqual(scanDocuments(topic(6).replace("name: events\n  namespace: kafka\n", "name: 'events'\n")).documents, [{ ...events, namespace: null }]);
  assert.deepEqual(scanDocuments("apiVersion: v1\nkind: ConfigMap\nmetadata: # comment\n  name: a\n  labels:\n    name: not-this-one\n").documents, [
    { apiVersion: "v1", kind: "ConfigMap", name: "a", namespace: null },
  ]);
  const two = scanDocuments(`${topic(6)}---\n${topic(3, { name: "orders" })}`);
  assert.deepEqual(two.documents.map((item) => item.name), ["events", "orders"]);
  const exact = Array.from({ length: MAX_DOCUMENTS }, (_, index) => topic(3, { name: `t-${index}` })).join("---\n");
  assert.equal(scanDocuments(exact).documents.length, MAX_DOCUMENTS);
  assert.deepEqual(scanDocuments(application()).documents, [{ apiVersion: "argoproj.io/v1alpha1", kind: "Application", name: "demo-kafka", namespace: "argocd" }]);
  // A name lower down is not the name.
  const nested = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  labels:\n    name: wrong\n  name: right\n";
  assert.equal(scanDocuments(nested).documents[0].name, "right");
  const onlyNested = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  labels:\n    name: wrong\n";
  assert.ok(scanDocuments(onlyNested).problem);
});

// ---- what a YAML parser would read differently

const BOM = String.fromCharCode(0xfeff);
const HEAD = "apiVersion: kafka.strimzi.io/v1beta2\n";
const TAIL = "metadata:\n  name: t1\n";
const SHOWN_AS_TOPIC = `${HEAD}note: "x\nkind: KafkaTopic\nend: y"\n${TAIL}x: y\u0085kind: PersistentVolumeClaim\n`;

test("the scanner refuses text a YAML parser would break or join differently", () => {
  const refused = {
    "the reviewer's example (U+0085 and a quote that runs over)": SHOWN_AS_TOPIC,
    "a lone carriage return": `${HEAD}${TAIL}kind: KafkaTopic\rkind: PersistentVolumeClaim\n`,
    "a lone carriage return at the end": `${topic(6).trimEnd()}\r`,
    "U+0085": `${topic(6)}x: y\u0085z: 1\n`,
    "U+2028": `${topic(6)}x: y${String.fromCharCode(0x2028)}z: 1\n`,
    "U+2029": `${topic(6)}x: y${String.fromCharCode(0x2029)}z: 1\n`,
    "a byte order mark inside the text": `${topic(6)}x: ${BOM}y\n`,
    "a second byte order mark at the start": `${BOM}${BOM}${topic(6)}`,
    "a byte order mark at the start of a later document": `${topic(6)}---\n${BOM}${topic(3, { name: "b" })}`,
    "a quote that opens on an indented line": `${HEAD}note:\n  "x\nkind: KafkaTopic\n${TAIL}end: y"\n`,
    "a quote opened deeper": `${HEAD}${TAIL}spec:\n  a: "x\nkind: KafkaTopic\nend: y"\n`,
    "a quote in a sequence item": `${HEAD}${TAIL}spec:\n  - "x\nkind: KafkaTopic\nend: y"\n`,
    "a quote in a nested sequence item": `${HEAD}${TAIL}spec:\n  - - "x\nkind: KafkaTopic\nend: y"\n`,
    "a quote after a sequence marker and a key": `${HEAD}${TAIL}spec:\n  - name: "x\nkind: KafkaTopic\nend: y"\n`,
    "a single quote on a bare value line": `${HEAD}${TAIL}spec:\n  'x\nkind: KafkaTopic\nend: y'\n`,
    "a flow sequence opened on an indented line": `${HEAD}${TAIL}spec:\n  a: [x\nkind: KafkaTopic\nend: y]\n`,
    "a flow mapping opened on an indented line": `${HEAD}${TAIL}spec:\n  a: {x: 1\nkind: KafkaTopic\nend: y}\n`,
    "a flow sequence in a sequence item": `${HEAD}${TAIL}spec:\n  - [x\nkind: KafkaTopic\nend: y]\n`,
    "a quoted key whose value does not close": `${HEAD}${TAIL}spec:\n  "a b": "x\nkind: KafkaTopic\nend: y"\n`,
    "a tagged value that does not close": `${HEAD}${TAIL}spec:\n  note: !!str "x\nkind: KafkaTopic\nend: y"\n`,
    "a quote that does not close inside a block scalar (fails closed)": `${HEAD}${TAIL}description: |\n  "unclosed\n  text\n`,
    "a tab-indented line": `${HEAD}${TAIL}spec:\n\ta: b\n`,
    "a tab after spaces": `${HEAD}${TAIL}spec:\n  \ta: b\n`,
    "a NUL": `${topic(6)}x: y\u0000\n`,
    "a vertical tab": `${topic(6)}x: y\u000b\n`,
    "an escape character": `${topic(6)}x: y\u001b\n`,
    "a form feed": `${topic(6)}x: y\u000c\n`,
    "a C1 control": `${topic(6)}x: y\u0090\n`,
    "a double quote that does not close": `${HEAD}${TAIL}note: "abc\nkind: KafkaTopic"\n`,
    "a single quote that does not close": `${HEAD}${TAIL}note: 'abc\nkind: KafkaTopic'\n`,
    "a flow sequence that does not close": `${HEAD}${TAIL}note: [a, b\nkind: KafkaTopic]\n`,
    "a flow mapping that does not close": `${HEAD}${TAIL}note: {a: b\nkind: KafkaTopic}\n`,
    "a flow collection with a comment before its closer": `${HEAD}${TAIL}note: [a, # b]\n`,
    "a quote that does not close in metadata": `${HEAD}metadata:\n  name: t1\n  note: "abc\n  kind: x"\n`,
    "a flow collection that does not close in metadata": `${HEAD}metadata:\n  name: t1\n  labels: {a: b\n  c: d}\n`,
    "a quoted name that does not close": `${HEAD}metadata:\n  name: "t1\nkind: KafkaTopic"\n`,
    "a block scalar for the kind": `${HEAD}kind: |\n  KafkaTopic\n${TAIL}`,
    "a block scalar for the api version": `apiVersion: >\n  kafka.strimzi.io/v1\nkind: KafkaTopic\n${TAIL}`,
    "a block scalar for metadata": `${HEAD}kind: KafkaTopic\nmetadata: |\n  name: t1\n`,
    "a block scalar for the name": `${HEAD}kind: KafkaTopic\nmetadata:\n  name: |\n    t1\n`,
    "a block scalar for the namespace": `${HEAD}kind: KafkaTopic\nmetadata:\n  name: t1\n  namespace: >\n    kafka\n`,
  };
  for (const [label, text] of Object.entries(refused)) {
    const scanned = scanDocuments(text);
    assert.ok(scanned.problem, label);
    assert.equal(scanned.documents, undefined, label);
  }
});

test("the scanner still reads ordinary manifests: flow values, quotes, comments, block scalars, CRLF and a leading BOM", () => {
  const events = { apiVersion: "kafka.strimzi.io/v1", kind: "KafkaTopic", name: "events", namespace: "kafka" };
  const base = "apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: events\n  namespace: kafka\n";
  const reads = {
    "an empty flow mapping": `${base}spec: {}\n`,
    "an empty flow sequence": `${base}spec: []\n`,
    "a flow mapping with a comment": `${base}spec: {a: b, c: [d, e]} # note\n`,
    "a flow sequence with a quoted bracket": `${base}args: [a, "b]", 'c}']\n`,
    "a one-line double quote with a comment": `${base}note: "a b" # c\n`,
    "a one-line double quote with an escaped quote": `${base}note: "a \\" b"\n`,
    "a one-line single quote with a doubled quote": `${base}note: 'it''s'\n`,
    "a block scalar on another top-level key": `${base}description: |\n  first line\n  it's ordinary text\n  second\nspec: {}\n`,
    "one-line quoted values at any depth": `${base}spec:\n  a: "x"\n  b:\n    c: 'y' # z\n    d:\n      "e": "f"\n`,
    "a one-line quoted sequence item": `${base}spec:\n  - "a"\n  - 'b'\n  - - "c"\n`,
    "a flow sequence of quoted values": `${base}spec:\n  args: ["a", "b"]\n`,
    "an apostrophe inside a plain scalar": `${base}note: it's fine\n`,
    "a URL value": `${base}spec:\n  repoURL: https://git.example.com/demo/gitops.git\n`,
    "a key with dots and a slash": `${base}spec:\n  strimzi.io/cluster: my-cluster\n`,
    "a tagged one-line value": `${base}note: !!str "x"\n`,
    "a folded block scalar on another top-level key": `${base}description: >-\n  first\n  second\n`,
    "a quoted value and a flow value in metadata": `${base}  labels: {a: b}\n  note: "x y" # z\n`,
    "comments and blank lines": `# top\n\n${base}# end\n`,
    "CRLF line endings": base.replaceAll("\n", "\r\n"),
    "a leading byte order mark": `${BOM}${base}`,
    "a tab in a value": `${base}note: a\tb\n`,
  };
  for (const [label, text] of Object.entries(reads)) {
    const scanned = scanDocuments(text);
    assert.equal(scanned.problem, undefined, `${label}: ${scanned.problem}`);
    assert.deepEqual(scanned.documents, [events], label);
  }
});

// The reviewer's file: an indented root mapping whose quoted complex key swallows column-0 lines.
const INDENTED_ROOT = [
  "  apiVersion: v1", "  kind: PersistentVolumeClaim", "  metadata:", "    name: data-my-cluster-kafka-0", "    namespace: kafka",
  "    annotations:", '      ? &a "k: y', "apiVersion: kafka.strimzi.io/v1beta2", "kind: KafkaTopic", "metadata:", "  name: orders", '  labels: x"',
  "      : v", "  spec:", "    accessModes:", "      - ReadWriteOnce", "",
].join("\n");

test("a document starts at the first column, and a first-column line is a plain key that does not repeat", () => {
  const body = `${HEAD}kind: KafkaTopic\n${TAIL}`;
  const startFirst = "The top level of a document must start at the first column.";
  for (const [label, text] of Object.entries({
    "the reviewer's file": INDENTED_ROOT,
    "an indented root": `  ${HEAD}  kind: KafkaTopic\n  metadata:\n    name: t1\n`,
    "a tab-indented root": `\t${HEAD}\tkind: KafkaTopic\n\tmetadata:\n\t\tname: t1\n`,
    "an indented first line after comments": `# c\n\n  ${body}`,
    "an indented first line of a later document": `${body}---\n # c\n  ${body}`,
  })) {
    const scanned = scanDocuments(text);
    assert.equal(scanned.problem, startFirst, label);
    assert.equal(scanned.documents, undefined, label);
  }
  // Every first-column line must be a plain key, so each of these is refused, and a repeated key is too.
  for (const [label, line] of Object.entries({
    "a quoted key": '"kind": KafkaTopic',
    "a single-quoted key": "'kind': KafkaTopic",
    "a complex key": "? kind",
    "a merge key": "<<: *base",
    "an anchored key": "&a kind: KafkaTopic",
    "a tagged key": "!!str kind: KafkaTopic",
    "a sequence item": "- kind",
    "a flow opener": "[kind]: KafkaTopic",
    "a flow mapping": "{kind: KafkaTopic}",
  })) {
    const scanned = scanDocuments(`${body}${line}\n`);
    assert.ok(scanned.problem, label);
    assert.equal(scanned.documents, undefined, label);
  }
  for (const key of ["kind", "apiVersion"]) {
    const scanned = scanDocuments(`${body}${key}: PersistentVolumeClaim\n`);
    assert.ok(scanned.problem, `a duplicate ${key}`);
    assert.equal(scanned.documents, undefined, `a duplicate ${key}`);
  }
  assert.ok(scanDocuments(`${body}kind: KafkaTopic\n`).problem, "a repeated key with the same value");
  // The shapes that must still be read.
  const events = { apiVersion: "kafka.strimzi.io/v1", kind: "KafkaTopic", name: "events", namespace: "kafka" };
  assert.deepEqual(scanDocuments(`# a\n\n  # b\n\n${topic(6)}`).documents, [events]);
  assert.deepEqual(scanDocuments(`---\n${topic(6)}`).documents, [events]);
  assert.deepEqual(scanDocuments(`${BOM}${topic(6).replaceAll("\n", "\r\n")}`).documents, [events]);
});

test("a continued apiVersion, kind, name or namespace is refused, and a deeper line elsewhere is not", () => {
  const continued = {
    "the name": "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n    more\n",
    "the namespace": "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n  namespace: kafka\n    more\n",
    "the name before a comment and a blank line": "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n\n  # c\n    more\n",
    "the kind": "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\n  more\nmetadata:\n  name: orders\n",
    "the api version": "apiVersion: kafka.strimzi.io/v1beta2\n  more\nkind: KafkaTopic\nmetadata:\n  name: orders\n",
    "a quoted kind": 'apiVersion: kafka.strimzi.io/v1beta2\nkind: "KafkaTopic"\n  more\nmetadata:\n  name: orders\n',
  };
  for (const [label, text] of Object.entries(continued)) {
    const scanned = scanDocuments(text);
    assert.match(scanned.problem ?? "", /runs on to a deeper line/, label);
    assert.equal(scanned.documents, undefined, label);
  }
  // A key whose value is a mapping or sits before a sibling is not a continuation.
  const fine = "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n  labels:\n    a: b\nspec:\n  partitions: 3\n";
  assert.equal(scanDocuments(fine).problem, undefined);
});

const IDENTITY_DOC = (api, kind, name, namespace) => `apiVersion: ${api}\nkind: ${kind}\nmetadata:\n  name: ${name}\n  namespace: ${namespace}\n`;

test("a value with Unicode white space after it is not read as the trimmed name", () => {
  const spaces = [0xa0, 0x2003, 0x3000].map((code) => String.fromCharCode(code));
  for (const space of spaces) {
    const docs = {
      apiVersion: IDENTITY_DOC(`kafka.strimzi.io/v1beta2${space}`, "KafkaTopic", "orders", "kafka"),
      kind: IDENTITY_DOC("kafka.strimzi.io/v1beta2", `KafkaTopic${space}`, "orders", "kafka"),
      name: IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", `orders${space}`, "kafka"),
      namespace: IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", "orders", `kafka${space}`),
    };
    for (const [key, text] of Object.entries(docs)) {
      const scanned = scanDocuments(text);
      const label = `${key} U+${space.charCodeAt(0).toString(16)}`;
      assert.match(scanned.problem ?? "", /no apiVersion, kind and metadata.name that can be read at its top level/, label);
      assert.equal(scanned.documents, undefined, label);
    }
  }
  // A tab or a space after the value is still a blank.
  assert.equal(scanDocuments(IDENTITY_DOC("v1", "ConfigMap", "orders \t", "kafka")).documents[0].name, "orders");
});

test("a plain identity value that YAML would not read as a string is refused, a quoted one is read", () => {
  const plain = ["12345", "on", "On", "ON", "Yes", "yes", "y", "N", "no", "off", "true", "False", "null", "Null", "NULL", "~", "1.5", "0x1F", "1e3", "0o17", "0b101", "017", "+12", "1_000", "1:30", "2026-12-06", "2026-12-06 10:00:00", "2026-12-06T10:00:00Z"];
  for (const value of plain) {
    for (const [label, text] of [
      ["name", IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", value, "kafka")],
      ["namespace", IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", "orders", value)],
      ["kind", IDENTITY_DOC("kafka.strimzi.io/v1beta2", value, "orders", "kafka")],
      ["apiVersion", IDENTITY_DOC(value, "KafkaTopic", "orders", "kafka")],
    ]) {
      const scanned = scanDocuments(text);
      // A value that fails the pattern anyway is refused as unreadable; the rest by the fixed sentence.
      assert.ok(scanned.problem, `${label}: ${value}`);
      assert.equal(scanned.documents, undefined, `${label}: ${value}`);
    }
    const named = scanDocuments(IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", value, "kafka"));
    if (/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(value)) assert.match(named.problem, /number, a boolean, null or a date/, value);
  }
  for (const value of ["12345", "on", "null", "2026-12-06"]) {
    for (const quote of ['"', "'"]) {
      const scanned = scanDocuments(IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", `${quote}${value}${quote}`, "kafka"));
      assert.equal(scanned.problem, undefined, value);
      assert.equal(scanned.documents[0].name, value);
    }
  }
  const kindYes = scanDocuments(IDENTITY_DOC("kafka.strimzi.io/v1beta2", "Yes", "orders", "kafka"));
  assert.match(kindYes.problem, /number, a boolean, null or a date/);
  for (const name of ["orders", "my-cluster", "events.v1", "a1", "kafka", "n1", "yes-no", "1a"]) {
    const scanned = scanDocuments(IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", name, "kafka"));
    assert.equal(scanned.problem, undefined, name);
    assert.equal(scanned.documents[0].name, name);
  }
  assert.equal(scanDocuments(IDENTITY_DOC("v1", "ConfigMap", "a", "b")).problem, undefined);
});

test("an identity value that YAML reads as another type, or with Unicode white space, is blocked: no request, no patch", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const emDash = String.fromCharCode(0x2003);
    const cases = {
      "an integer name": IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", "12345", "kafka"),
      "a boolean namespace": IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", "orders", "on"),
      "a name with U+2003": IDENTITY_DOC("kafka.strimzi.io/v1beta2", "KafkaTopic", `orders${emDash}`, "kafka"),
    };
    for (const [label, proposed] of Object.entries(cases)) {
      const decision = await decide({ proposed, base: null }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "unreadable", label);
      assert.equal(decision.verified, false, label);
      assert.equal(decision.patch, null, label);
      assertNotShown(decision, [], label);
    }
    assert.equal(fixture.requests.length, 0, "the verifier was not asked");
  });
});

test("a quote or a bracket that a parser could open is found under sequence markers, complex indicators, anchors and tags", () => {
  const refused = [
    '? &a "k: y', '- &a "k: y', '- !!str "k: y', ': - "k', 'key: &a !!str "x', '- - ? "x', '? - "x', ': &a [x', "- ? &a !!str 'x",
    "key: ! &a {x: 1", '- ? "k": "x', '? : - "k', "key: - [x", "- key: &a !!str &b 'x",
  ];
  for (const line of refused) {
    const text = `${HEAD}kind: KafkaTopic\n${TAIL}spec:\n  ${line}\nkind: KafkaTopic\nend: y"\n`;
    const scanned = scanDocuments(text);
    assert.ok(scanned.problem, line);
    assert.equal(scanned.documents, undefined, line);
  }
  const events = { apiVersion: "kafka.strimzi.io/v1", kind: "KafkaTopic", name: "events", namespace: "kafka" };
  const base = "apiVersion: kafka.strimzi.io/v1\nkind: KafkaTopic\nmetadata:\n  name: events\n  namespace: kafka\n";
  for (const line of ['- &a "k"', '- !!str "k"', 'key: !!str "x"', "key: &a 'x'", '? &a "k"', '- - ? "x"', "key: &a [x, y]", "- ? a", "key: v # note: ok", 'key: v # note: "x']) {
    const scanned = scanDocuments(`${base}spec:\n  ${line}\n`);
    assert.equal(scanned.problem, undefined, `${line}: ${scanned.problem}`);
    assert.deepEqual(scanned.documents, [events], line);
  }
});

test("U+007F is refused with the other control characters", () => {
  const scanned = scanDocuments(`${topic(6)}x: y${String.fromCharCode(0x7f)}\n`);
  assert.equal(scanned.problem, "The file holds a control character.");
});

test("the files above are blocked through the decision: no request, no patch", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const body = `${HEAD}kind: KafkaTopic\n${TAIL}`;
    const wrapped = (line) => `${body}spec:\n  ${line}\nkind: KafkaTopic\nend: y"\n`;
    const cases = {
      "the reviewer's file": INDENTED_ROOT,
      "an indented root with a sequence anchor": INDENTED_ROOT.replace('? &a "k: y', '- &a "k: y'),
      "an indented root with a tag": INDENTED_ROOT.replace('? &a "k: y', '- !!str "k: y'),
      "a sequence under a complex key": INDENTED_ROOT.replace('? &a "k: y', "? a").replace("      : v", '      : - "k'),
      "a quoted key at the first column": `${body}"kind": PersistentVolumeClaim\n`,
      "a duplicate kind": `${body}kind: PersistentVolumeClaim\n`,
      "a continued name": "apiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\n    more\n",
      "an anchor before a quote": wrapped('? &a "k: y'),
      "a delete character": `${topic(6)}x: y${String.fromCharCode(0x7f)}\n`,
    };
    for (const [label, proposed] of Object.entries(cases)) {
      const decision = await decide({ proposed, base: null }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "unreadable", label);
      assert.equal(decision.verified, false, label);
      assert.equal(decision.patch, null, label);
      assert.equal(decision.verification, null, label);
      assertNotShown(decision, [], label);
    }
    assert.equal(fixture.requests.length, 0, "the verifier was not asked");
  });
});

test("a file a YAML parser would read as another kind is blocked: no request, no patch", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const lone = `${HEAD}${TAIL}note: x\rkind: PersistentVolumeClaim\nkind: KafkaTopic\n`;
    const indented = "apiVersion: kafka.strimzi.io/v1\nnote:\n  \"x\nkind: KafkaTopic\nmetadata:\n  name: t1\nend: y\"\n";
    const deeper = `${HEAD}${TAIL}spec:\n  a: "x\nkind: KafkaTopic\nend: y"\n`;
    const sequence = `${HEAD}${TAIL}spec:\n  - "x\nkind: KafkaTopic\nend: y"\n`;
    const flow = `${HEAD}${TAIL}spec:\n  a: [x\nkind: KafkaTopic\nend: y]\n`;
    const brace = `${HEAD}${TAIL}spec:\n  a: {x: 1\nkind: KafkaTopic\nend: y}\n`;
    const quotedKey = `${HEAD}${TAIL}spec:\n  "a b": "x\nkind: KafkaTopic\nend: y"\n`;
    const tagged = `${HEAD}${TAIL}spec:\n  note: !!str "x\nkind: KafkaTopic\nend: y"\n`;
    const tabbed = `${HEAD}${TAIL}spec:\n\ta: b\n`;
    for (const [label, proposed] of [["U+0085", SHOWN_AS_TOPIC], ["a lone CR", lone], ["an indented quote", indented], ["a deeper quote", deeper], ["a sequence item", sequence],
      ["a flow sequence", flow], ["a flow mapping", brace], ["a quoted key", quotedKey], ["a tagged value", tagged], ["a tab-indented line", tabbed]]) {
      const decision = await decide({ proposed, base: null }, verifier);
      assert.equal(decision.word, "block", label);
      assert.equal(decision.stage, "unreadable", label);
      assert.equal(decision.verified, false, label);
      assert.equal(decision.patch, null, label);
      assertNotShown(decision, [], label);
    }
    assert.equal(fixture.requests.length, 0, "the verifier was not asked");
  });
});

// ---- the output

test("the first line is the word and the reason, and the output has the fixed parts", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({}, verifier);
    const text = preview(decision);
    const lines = text.split("\n");
    assert.match(lines[0], /^allow: /);
    assert.equal(lines[1], `Proposal: ${decision.id}`);
    assert.equal(lines[2], "Environment: demo (GitOps controller: argocd)");
    assert.equal(lines[3], "Targets: KafkaTopic events (namespace kafka)");
    assert.equal(lines[4], "Verifier: check_manifest, mutation gitops-commit, verdict pass, claim status observed. This does not grant a write.");
    assert.equal(lines[5], "Judge: not enabled.");
    assert.ok(text.includes(`\nManifest (${PATH_IN_REPO}):\n${topic(6).trimEnd()}\n\nDiff:\n--- a/${PATH_IN_REPO}\n`));
    assert.ok(text.endsWith("\n\nThe change goes through a pull request in the GitOps repository.\nThe harness neither applies nor pushes it.\n"));
    const json = jsonOf(decision);
    assert.deepEqual(Object.keys(json), ["schema_version", "proposal", "action", "reason", "environment", "targets", "verification", "judge", "patch", "rollback", "post_check", "created"]);
    assert.equal(json.schema_version, 1);
    assert.equal(json.action, "allow");
    assert.equal(json.patch.manifest_yaml, topic(6));
    assert.equal(json.patch.diff, decision.patch.diff);
    assert.equal(json.patch.path, PATH_IN_REPO);
    assert.deepEqual(json.verification, {
      called: true, tool: "check_manifest", mutation: "gitops-commit", verdict: "pass", claim_status: "observed",
      codes: [], rules: [], failure_mode: null, quarantined: false, grants_write: false,
    });
    assert.deepEqual(json.created, { operator: "not-asked", bundle: null, branch: null, note: null });
    assert.equal(json.judge.state, "not-enabled");
    capture("json allow", JSON.stringify(json), true);
  });
  const refused = await decide({ cluster: "plain" });
  assert.ok(preview(refused).includes("\nPatch: none. What was not verified is not shown.\n"));
  assert.match(preview(refused), /^deny: /);
  assert.equal(jsonOf(refused).verification, null);
  assert.equal(jsonOf(refused).patch, null);
  // A refused proposal has no rollback and no post-check, in the decision, the JSON and the preview.
  assert.equal(refused.rollback, null);
  assert.equal(refused.postCheck, null);
  assert.equal(jsonOf(refused).rollback, null);
  assert.equal(jsonOf(refused).post_check, null);
  assert.equal(/Rollback|Post-check/.test(preview(refused)), false);
  assert.equal(jsonOf(refused).action, "deny");
});

test("the audit fields of a decision name the word, the verifier fields and the judge, and hold no text", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({ proposed: MARKED }, verifier);
    const fields = auditFields(decision, "allow", "not-asked");
    assert.equal(fields.event, "proposal");
    assert.equal(fields.tool, "propose");
    assert.equal(fields.requestKind, "proposal");
    assert.equal(fields.requestHash, decision.id);
    assert.deepEqual(fields.gate, { action: "allow", ownership: "fresh", redirectInvariant: undefined });
    assert.equal(fields.verifier.tool, "check_manifest");
    assert.equal(fields.verifier.verdict, "pass");
    assert.deepEqual(fields.judge, { enabled: false, called: false, status: null, verdict: null });
    assert.equal(JSON.stringify(fields).includes("UNIQUE-MANIFEST-7731"), false);
    assert.equal(JSON.stringify(fields).includes(PATH_IN_REPO), false);
  });
});

// ---- the CLI, with no terminal

async function cliWorkspace(label, options = {}) {
  return workspace(label, { verifiedAt: TODAY, ...options });
}

test("the CLI prints the word first, exits 0 on allow, and writes one audit record and nothing else", async () => {
  await withFixture({ kind: "pass" }, async (fixture) => {
    const w = await cliWorkspace("cli-allow", { proposed: MARKED, base: MARKED_BASE });
    const result = await runCli(["propose", ...argvOf(w.flags())], { env: { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" } });
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /^allow: /);
    assert.ok(result.stdout.includes("UNIQUE-MANIFEST-7731"));
    assert.equal(result.stderr, "");
    assert.equal(existsSync(path.join(w.outbox, "proposals")), false);
    const records = await auditRecords(w.audit);
    assert.equal(records.length, 1);
    assert.equal(records[0].event, "proposal");
    assert.equal(records[0].final_verdict, "allow");
    assert.equal(records[0].operator.decision, "not-asked");
    assert.equal(fixture.requests.length, 1);
    capture("cli allow", result.stdout);
    // The same run as JSON.
    const asJson = await runCli(["propose", ...argvOf(w.flags({ json: true }))], { env: { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" } });
    assert.equal(asJson.code, 0, asJson.stderr);
    const parsed = JSON.parse(asJson.stdout);
    assert.equal(parsed.action, "allow");
    assert.equal(parsed.patch.manifest_yaml, MARKED);
    assert.equal(parsed.proposal, records[0].request_hash);
    capture("cli json allow", asJson.stdout, true);
  });
});

test("the CLI exits 1 for deny, redirect and block, and shows no patch", async () => {
  const cases = {
    block: { proposed: MARKED.replace("retention.ms", "retention.ms\n    x: 1"), flags: {}, script: { kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] }, word: "block" },
    credential: { proposed: `${MARKED}# password: hunter2\n`, flags: {}, script: { kind: "pass" }, word: "block" },
    deny: { proposed: MARKED, flags: { cluster: "plain" }, script: { kind: "pass" }, word: "deny" },
    redirect: { proposed: STATEFULSET.replace("demo-kafka\n  namespace", "demo-kafka\n  annotations:\n    n: UNIQUE-MANIFEST-7731\n  namespace"), flags: {}, script: { kind: "pass" }, word: "redirect" },
  };
  for (const [label, item] of Object.entries(cases)) {
    await withFixture(item.script, async (fixture) => {
      const w = await cliWorkspace(`cli-${label}`, { proposed: item.proposed, base: MARKED_BASE });
      const result = await runCli(["propose", ...argvOf(w.flags(item.flags))], { env: { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" } });
      assert.equal(result.code, 1, `${label}: ${result.stderr}`);
      assert.equal(result.stdout.startsWith(`${item.word}: `), true, label);
      assert.equal(result.stdout.includes("UNIQUE-MANIFEST-7731"), false, label);
      assert.equal(result.stdout.includes("UNIQUE-BASE-4410"), false, label);
      assert.equal(result.stdout.includes("hunter2"), false, label);
      assert.equal(/^@@ |\n@@ /.test(result.stdout), false, label);
      const records = await auditRecords(w.audit);
      assert.equal(records.length, 1, label);
      assert.equal(records[0].final_verdict, item.word, label);
      capture(`cli ${label}`, result.stdout);
    });
  }
});

test("without a terminal, --bundle and --repo/--branch print ask, create nothing and exit 1", async () => {
  await withFixture({ kind: "pass" }, async (fixture) => {
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" };
    const gitSettings = await isolatedGit();
    const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3), "README.md": "demo\n" });
    const before = await gitText(clone, ["for-each-ref", "--format=%(refname) %(objectname)"], { env: gitSettings });
    const cases = {
      bundle: { flags: { bundle: true }, base: true },
      branch: { flags: { repo: clone, branch: "propose/events" }, base: false },
      "bundle and branch": { flags: { bundle: true, repo: clone, branch: "propose/events" }, base: false },
    };
    for (const [label, item] of Object.entries(cases)) {
      const w = await cliWorkspace(`cli-ask-${label.replaceAll(" ", "-")}`, { proposed: topic(6), base: item.base ? topic(3) : null });
      const result = await runCli(["propose", ...argvOf(w.flags(item.flags))], { env: { ...env, HOME: gitHome ?? "", GIT_CONFIG_GLOBAL: path.join(gitHome, "gitconfig"), GIT_CONFIG_NOSYSTEM: "1" } });
      assert.equal(result.code, 1, `${label}: ${result.stderr}`);
      assert.match(result.stdout, /^ask: /, label);
      assert.match(result.stdout, /Not created: no person was at the terminal to approve it\./, label);
      assert.equal(existsSync(path.join(w.outbox, "proposals")), false, `${label} made a folder`);
      assert.equal(await gitText(clone, ["for-each-ref", "--format=%(refname) %(objectname)"], { env: gitSettings }), before, `${label} changed a ref`);
      const records = await auditRecords(w.audit);
      assert.equal(records.length, 1, label);
      assert.equal(records[0].final_verdict, "ask", label);
      assert.equal(records[0].operator.decision, "not-asked", label);
      capture(`cli ask ${label}`, result.stdout);
    }
    // No flag and no variable answers for the operator.
    const w = await cliWorkspace("cli-ask-env", { proposed: topic(6), base: topic(3) });
    const answers = { KAFKA_SRE_YES: "1", KAFKA_SRE_APPROVE: "yes", YES: "1", CI: "true", KAFKA_SRE_AUTO_APPROVE: "1", KAFKA_SRE_AUDIT: path.join(w.dir, "other-audit") };
    const withEnv = await runCli(["propose", ...argvOf(w.flags({ bundle: true }))], { env: { ...env, ...answers }, input: "yes\nyes\n" });
    assert.equal(withEnv.code, 1);
    assert.match(withEnv.stdout, /^ask: /);
    assert.equal(existsSync(path.join(w.outbox, "proposals")), false);
    // The audit variable is honoured, as for every command, when --audit is not given.
    const viaEnv = await cliWorkspace("cli-ask-audit-env", { proposed: topic(6), base: topic(3) });
    const flags = viaEnv.flags({ bundle: true });
    delete flags.audit;
    await runCli(["propose", ...argvOf(flags)], { env: { ...env, KAFKA_SRE_AUDIT: path.join(viaEnv.dir, "env-audit") } });
    assert.equal((await auditRecords(path.join(viaEnv.dir, "env-audit"))).length, 1);
    // An approval flag is a usage error, and there is nothing to accept.
    for (const flag of ["--yes", "--approve", "--force", "--confirm"]) {
      const refused = await runCli(["propose", ...argvOf(w.flags({ bundle: true })), flag], { env });
      assert.notEqual(refused.code, 0, flag);
      assert.equal(refused.stdout, "", flag);
      assert.match(refused.stderr, /takes no --.* flag/, flag);
    }
    assert.equal(existsSync(path.join(w.outbox, "proposals")), false);
  });
});

test("the CLI ignores --now: the clock that judges the evidence is the real one", async () => {
  await withFixture({ kind: "pass" }, async (fixture) => {
    const w = await cliWorkspace("cli-now");
    const result = await runCli(["propose", ...argvOf(w.flags({ now: "2020-01-01T00:00:00Z" }))], { env: { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" } });
    assert.equal(result.code, 0, result.stdout);
    assert.match(result.stdout, /^allow: /);
  });
});

test("a usage error exits non-zero before anything is sent or written, and its message echoes no input", async () => {
  await withFixture({ kind: "pass" }, async (fixture) => {
    const w = await cliWorkspace("cli-usage");
    const env = {
      KAFKA_SRE_VERIFIER_URL: fixture.url,
      KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000",
      GIT_CEILING_DIRECTORIES: path.dirname(w.dir),
    };
    const secret = "SYNTHETIC-SECRET-MARKER-usage1";
    await writeFile(path.join(w.dir, "nul.yaml"), `${topic(6)}\u0000`);
    await writeFile(path.join(w.dir, "bytes.yaml"), Buffer.from([0x61, 0x3a, 0x20, 0xff, 0xfe, 0x0a]));
    await writeFile(path.join(w.dir, "long.yaml"), `${"# padding\n".repeat(MAX_CHARS / 10 + 10)}${topic(6)}`);
    await writeFile(path.join(w.dir, "same.yaml"), topic(6));
    const cases = {
      "no --cluster": ["propose", "--root", w.dir, "--file", w.proposed],
      "no --file": ["propose", "--root", w.dir, "--cluster", "demo"],
      "--root without a value": ["propose", ...argvOf(w.flags({ root: null })), "--root"],
      "a file that is not there": ["propose", ...argvOf(w.flags({ file: path.join(w.dir, "absent.yaml") }))],
      "a directory for --file": ["propose", ...argvOf(w.flags({ file: w.dir }))],
      "a NUL in the file": ["propose", ...argvOf(w.flags({ file: path.join(w.dir, "nul.yaml") }))],
      "a file that is not UTF-8": ["propose", ...argvOf(w.flags({ file: path.join(w.dir, "bytes.yaml") }))],
      "a file over the limit": ["propose", ...argvOf(w.flags({ file: path.join(w.dir, "long.yaml") }))],
      "a base that is not there": ["propose", ...argvOf(w.flags({ base: path.join(w.dir, "absent.yaml") }))],
      "a file the same as the base": ["propose", ...argvOf(w.flags({ file: path.join(w.dir, "same.yaml"), base: path.join(w.dir, "same.yaml") }))],
      "an absolute --path": ["propose", ...argvOf(w.flags({ path: "/etc/events.yaml" }))],
      "a --path with ..": ["propose", ...argvOf(w.flags({ path: "a/../events.yaml" }))],
      "a --path in .git": ["propose", ...argvOf(w.flags({ path: ".git/hooks/pre-commit" }))],
      "a bad --branch": ["propose", ...argvOf(w.flags({ repo: w.dir, branch: "a..b", base: null }))],
      "--repo with --base": ["propose", ...argvOf(w.flags({ repo: w.dir, branch: "good", base: w.base }))],
      "--repo that is not a clone": ["propose", ...argvOf(w.flags({ repo: w.dir, branch: "good", base: null }))],
      "--branch without --repo": ["propose", ...argvOf(w.flags({ branch: "good" }))],
      "a credential in --summary": ["propose", ...argvOf(w.flags({ summary: `password=${secret}` }))],
      "a Bearer value in --summary": ["propose", ...argvOf(w.flags({ summary: `Authorization: Bearer ${secret}abcdefghijklmnop` }))],
      "a semicolon in --summary": ["propose", ...argvOf(w.flags({ summary: "raise it; then do more" }))],
      "a pipe in --summary": ["propose", ...argvOf(w.flags({ summary: "raise it | tee" }))],
      "a dollar in --summary": ["propose", ...argvOf(w.flags({ summary: "raise it $HOME" }))],
      "a newline in --summary": ["propose", ...argvOf(w.flags({ summary: "raise it\nthen more" }))],
      "--json with a value": ["propose", ...argvOf(w.flags()), "--json", "yes"],
      "--bundle with a value": ["propose", ...argvOf(w.flags()), "--bundle", "yes"],
      "a config that is not there": ["propose", ...argvOf(w.flags({ config: path.join(w.dir, "absent.json") }))],
    };
    // Run the independent read-only usage cases with bounded concurrency so
    // heavy concurrent host activity cannot stretch 28 serial CLI startups past
    // a test timeout while still draining active peers before fixture teardown.
    const results = await runBounded(
      Object.entries(cases),
      4,
      async ([label, argv]) => [label, await runCli(argv, { env })],
    );
    for (const [label, result] of results) {
      assert.equal(result.signal, null, `${label} killed by signal ${result.signal}`);
      assert.equal(typeof result.code, "number", `${label} had non-numeric exit code ${result.code}`);
      assert.notEqual(result.code, 0, label);
      assert.equal(result.stdout, "", `${label} printed on stdout`);
      assert.notEqual(result.stderr, "", label);
      assert.equal(result.stderr.includes(secret), false, `${label} echoes the input`);
      assert.equal(result.stderr.includes("hunter2"), false, label);
      // The config loader is older than this command and names its own file when it is missing.
      if (label !== "a config that is not there") assert.equal(result.stderr.includes(w.dir), false, `${label} echoes a path`);
    }
    assert.equal(fixture.requests.length, 0, "a usage error sent a request");
    assert.equal(existsSync(w.audit), false, "a usage error wrote an audit record");
    assert.equal(existsSync(w.outbox), false);
    // A judge file that cannot be read is an error and never reads as off.
    const [broken, invalid] = await runBounded(
      [
        ["cli-judge-broken", { judge: "{ not json" }],
        ["cli-judge-invalid", { judge: { enabled: true } }],
      ],
      2,
      ([label, options]) => cliWorkspace(label, options),
    );
    const [refused, rejected] = await runBounded(
      [broken, invalid],
      2,
      (target) => runCli(["propose", ...argvOf(target.flags())], { env }),
    );
    assert.equal(refused.signal, null);
    assert.equal(typeof refused.code, "number");
    assert.notEqual(refused.code, 0);
    assert.match(refused.stderr, /verifier\.json is not valid JSON/);
    assert.equal(fixture.requests.length, 0);
    assert.equal(existsSync(broken.audit), false);
    assert.equal(rejected.signal, null);
    assert.equal(typeof rejected.code, "number");
    assert.notEqual(rejected.code, 0);
    assert.equal(fixture.requests.length, 0);
  });
});

test("runBounded stops taking cases on first failure, drains active peers before teardown, and rethrows the original error", async () => {
  const origErr = new Error("synthetic first failure");
  let peerStartedResolve;
  const peerStarted = new Promise((resolve) => { peerStartedResolve = resolve; });
  let releasePeer;
  const peerGate = new Promise((resolve) => { releasePeer = resolve; });

  let rejectFailed = false;
  let peerSettled = false;
  let teardownStarted = false;
  let peerSettledBeforeTeardown = false;
  let teardownCompleted = false;
  let extraStarts = 0;
  const events = [];

  const items = ["rejecting", "held-peer", "queued-1", "queued-2", "queued-3"];
  const runPromise = (async () => {
    try {
      await runBounded(items, 2, async (item) => {
        if (item === "rejecting") {
          await peerStarted;
          rejectFailed = true;
          events.push("reject");
          throw origErr;
        }
        if (item === "held-peer") {
          events.push("peer-start");
          peerStartedResolve();
          await peerGate;
          peerSettled = true;
          events.push("peer-settle");
          return "peer-ok";
        }
        extraStarts += 1;
        events.push(`extra:${item}`);
        return item;
      });
    } finally {
      teardownStarted = true;
      peerSettledBeforeTeardown = peerSettled;
      events.push("teardown");
      teardownCompleted = true;
    }
  })();

  await peerStarted;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(rejectFailed, true, "rejecting case should have failed");
  assert.equal(peerSettled, false, "held peer should still be active");
  assert.equal(teardownStarted, false, "teardown must wait for the held peer");
  assert.equal(extraStarts, 0, "no trailing cases may start after the first failure");

  releasePeer();
  let caught = null;
  try {
    await runPromise;
  } catch (error) {
    caught = error;
  }
  assert.equal(caught, origErr);
  assert.equal(extraStarts, 0);
  assert.equal(peerSettledBeforeTeardown, true);
  assert.equal(teardownCompleted, true);
  assert.deepEqual(events, ["peer-start", "reject", "peer-settle", "teardown"]);

  // A peer that rejects later must not overwrite the first error, and falsy
  // thrown values are still captured and stop trailing work.
  let peer2StartedResolve;
  const peer2Started = new Promise((resolve) => { peer2StartedResolve = resolve; });
  let releasePeer2;
  const peer2Gate = new Promise((resolve) => { releasePeer2 = resolve; });
  let extraFalsyStarts = 0;
  let peer2TeardownSawSettle = false;
  let peer2Settled = false;
  const falsyRun = (async () => {
    try {
      await runBounded(["first-falsy", "peer-rejects-later", "trailing"], 2, async (item) => {
        if (item === "first-falsy") {
          await peer2Started;
          throw "";
        }
        if (item === "peer-rejects-later") {
          peer2StartedResolve();
          await peer2Gate;
          peer2Settled = true;
          throw new Error("secondary peer error");
        }
        extraFalsyStarts += 1;
        return item;
      });
    } finally {
      peer2TeardownSawSettle = peer2Settled;
    }
  })();
  await peer2Started;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(peer2Settled, false);
  releasePeer2();
  let falsyCaught = Symbol("none");
  try {
    await falsyRun;
  } catch (error) {
    falsyCaught = error;
  }
  assert.equal(falsyCaught, "");
  assert.equal(extraFalsyStarts, 0);
  assert.equal(peer2TeardownSawSettle, true);
});

test("the judge file is config/verifier.json under --root, and --config in another folder does not change that", async () => {
  await withFixture({ kind: "pass" }, async (fixture) => {
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000" };
    const plain = await cliWorkspace("cli-root-plain");
    const broken = await cliWorkspace("cli-root-broken", { judge: "{ not json" });
    // The environments file sits in the folder with the broken judge file, and --root names the plain one: no judge file, so off.
    const off = await runCli(["propose", ...argvOf(plain.flags({ config: broken.config }))], { env });
    assert.equal(off.code, 0, off.stderr);
    assert.match(off.stdout, /^allow: /);
    assert.match(off.stdout, /Judge: not enabled\./);
    // The environments file sits in the plain folder, and --root names the one whose judge file cannot be parsed.
    const refused = await runCli(["propose", ...argvOf(plain.flags({ root: broken.dir }))], { env });
    assert.notEqual(refused.code, 0);
    assert.equal(refused.stdout, "");
    assert.match(refused.stderr, /verifier\.json is not valid JSON/);
    // A root with no judge file at all is off, as a missing file always was.
    const empty = await temp("cli-root-empty");
    const missing = await runCli(["propose", ...argvOf(plain.flags({ root: empty }))], { env });
    assert.equal(missing.code, 0, missing.stderr);
    assert.match(missing.stdout, /Judge: not enabled\./);
    // The library does not guess a root from --config: with no judgeRoot and no judgeConfig the judge is off.
    const library = await runProposal(broken.args({ root: broken.dir }), { now: new Date(), env: {}, verifier: { baseUrl: fixture.url, timeoutMs: 2000 } });
    assert.equal(library.word, "allow");
    assert.equal(library.decision.judge.enabled, false);
    // A judgeRoot reads that root.
    await assert.rejects(runProposal(broken.args(), { now: new Date(), env: {}, judgeRoot: broken.dir, verifier: { baseUrl: fixture.url, timeoutMs: 2000 } }), /verifier\.json is not valid JSON/);
    // --root takes no empty value.
    assert.throws(() => proposeArgs({ cluster: "demo", file: "x.yaml", root: true }), /--root needs a value/);
    assert.throws(() => proposeArgs({ cluster: "demo", file: "x.yaml", root: "" }), /--root needs a value/);
    assert.equal(proposeArgs({ cluster: "demo", file: "x.yaml", root: "r" }).root, "r");
  });
});

test("the help text lists the command, and a command line of the harness is not in it", async () => {
  const help = await runCli(["help"]);
  assert.equal(help.code, 0);
  assert.match(help.stdout, /\[--root <harness root>\]/);
  assert.match(help.stdout, /\n {2}propose --cluster demo --file proposed\.yaml /);
  assert.match(help.stdout, /--repo <local clone> --branch <new branch>/);
  assert.equal(/git push/.test(help.stdout), false);
});

// ---- the one question, at a terminal

function fakeTerminal(answer) {
  const input = new PassThrough();
  const output = new PassThrough();
  input.isTTY = true;
  output.isTTY = true;
  let seen = "";
  output.on("data", (chunk) => { seen += chunk; });
  return { input, output, answer: () => (answer === undefined ? input.end() : input.write(`${answer}\n`)), seen: () => seen };
}

test("terminalConfirm exists only for a terminal, and only yes or y approves", async () => {
  assert.equal(terminalConfirm({ input: { isTTY: false }, output: { isTTY: true } }), null);
  assert.equal(terminalConfirm({ input: { isTTY: true }, output: { isTTY: false } }), null);
  assert.equal(terminalConfirm({ input: {}, output: {} }), null);
  for (const [answer, want] of [["yes", true], ["y", true], ["YES", true], ["  Yes  ", true], ["no", false], ["n", false], ["", false], ["yep", false], ["yes please", false], ["sure", false], ["1", false], ["true", false], [undefined, false]]) {
    const terminal = fakeTerminal(answer);
    const confirm = terminalConfirm({ input: terminal.input, output: terminal.output });
    assert.equal(typeof confirm, "function");
    const pending = confirm("Approve: write the files? [y/N] ");
    terminal.answer();
    assert.equal(await pending, want, JSON.stringify(answer));
    assert.ok(terminal.seen().includes("Approve: write the files? [y/N] "), "the question is shown");
  }
});

// ---- the ask-gated writes, with the library

async function repoRun(label, { repoFiles = { [PATH_IN_REPO]: topic(3), "README.md": "demo\n" }, flags = {}, options = {}, workspaceOptions = {}, script = { kind: "pass" } } = {}) {
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings, repoFiles);
  const fixture = await startFixture(script);
  try {
    const w = await workspace(label, { base: null, proposed: topic(6), ...workspaceOptions });
    const args = w.args({ repo: clone, branch: "propose/events", ...flags });
    const asked = [];
    const result = await runProposal(args, {
      now: NOW,
      env: {},
      verifier: { baseUrl: fixture.url, timeoutMs: 2000 },
      gitEnv: gitSettings,
      confirm: async (question) => { asked.push(question); return true; },
      ...options,
    });
    return { result, clone, w, gitSettings, asked, fixture };
  } finally {
    await fixture.close();
  }
}

test("with a yes, --repo and --branch make one local commit with the exact bytes, and touch nothing else", async () => {
  const gitSettings = await isolatedGit();
  const base = topic(3);
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: base, "README.md": "demo\n", "other/file.txt": "x\n" });
  // A dirty working tree and a staged change must survive as they are.
  await writeFile(path.join(clone, "README.md"), "demo, edited\n");
  await writeFile(path.join(clone, "staged.txt"), "staged\n");
  await git(clone, ["add", "staged.txt"], { env: gitSettings });
  await writeFile(path.join(clone, "untracked.txt"), "loose\n");
  const head = (await gitText(clone, ["rev-parse", "HEAD"], { env: gitSettings })).trim();
  const statusBefore = await gitText(clone, ["status", "--porcelain=v1"], { env: gitSettings });
  const refsBefore = await gitText(clone, ["for-each-ref", "--format=%(refname)"], { env: gitSettings });
  const proposed = topic(6);
  const w = await workspace("branch-yes", { base: null, proposed });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const asked = [];
    const result = await runProposal(w.args({ repo: clone, branch: "propose/events" }), {
      now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async (question) => { asked.push(question); return true; },
    });
    assert.equal(result.exitCode, 0, result.stdout);
    assert.equal(result.word, "ask");
    assert.match(result.stdout, /^ask: The proposed manifest passed the verifier\. Creating the local branch needs a person at the terminal to say yes\./);
    assert.equal(asked.length, 1);
    assert.ok(asked[0].includes("propose/events"), "the question names the branch");
    assert.ok(asked[0].includes(clone) || asked[0].includes(path.resolve(clone)), "the question names the clone");
    assert.match(asked[0], /\[y\/N\] $/);
    assert.equal(result.created.operator, "approved");
    assert.equal(result.created.branch.branch, "propose/events");
    assert.match(result.stdout, /Created: the local branch propose\/events in .* holds one commit, [0-9a-f]{40}\. It was not published\./);
    // The commit: the exact bytes at the path, one parent, the proposal id in the message.
    const commit = (await gitText(clone, ["rev-parse", "refs/heads/propose/events"], { env: gitSettings })).trim();
    assert.equal(commit, result.created.branch.commit);
    const stored = (await git(clone, ["show", `propose/events:${PATH_IN_REPO}`], { env: gitSettings })).stdout;
    assert.equal(stored.equals(Buffer.from(proposed, "utf8")), true);
    assert.equal((await gitText(clone, ["rev-list", "--parents", "-n", "1", commit], { env: gitSettings })).trim(), `${commit} ${head}`);
    assert.match(await gitText(clone, ["log", "-1", "--format=%B", commit], { env: gitSettings }), new RegExp(`^Propose a Kafka manifest change\\n\\nProposal: ${result.decision.id}\\n`));
    assert.equal((await gitText(clone, ["show", `propose/events:README.md`], { env: gitSettings })), "demo\n", "other files are the ones at HEAD, not the edited working copy");
    assert.equal((await gitText(clone, ["show", `propose/events:other/file.txt`], { env: gitSettings })), "x\n");
    assert.equal((await gitText(clone, ["ls-tree", "-r", "--name-only", commit], { env: gitSettings })).trim().split("\n").sort().join(","), `README.md,${PATH_IN_REPO},other/file.txt`.split(",").sort().join(","));
    // Nothing else moved.
    assert.equal((await gitText(clone, ["rev-parse", "HEAD"], { env: gitSettings })).trim(), head);
    assert.equal((await gitText(clone, ["rev-parse", "--abbrev-ref", "HEAD"], { env: gitSettings })).trim(), "main");
    assert.equal(await gitText(clone, ["status", "--porcelain=v1"], { env: gitSettings }), statusBefore);
    assert.equal(await readFile(path.join(clone, "README.md"), "utf8"), "demo, edited\n");
    assert.equal(await readFile(path.join(clone, PATH_IN_REPO), "utf8"), base);
    assert.equal(await gitText(clone, ["for-each-ref", "--format=%(refname)"], { env: gitSettings }), `${refsBefore}refs/heads/propose/events\n`);
    assert.equal(await gitText(clone, ["remote"], { env: gitSettings }), "");
    assert.equal((await gitText(clone, ["for-each-ref", "refs/remotes"], { env: gitSettings })), "");
    const records = await auditRecords(w.audit);
    assert.equal(records.length, 1);
    assert.equal(records[0].operator.decision, "approved");
    assert.equal(records[0].final_verdict, "ask");
    capture("branch created", result.stdout);
  });
});

test("the diff of a --repo run is against HEAD of the clone, and a new path is a new file", async () => {
  const run = await repoRun("repo-diff", { workspaceOptions: { proposed: topic(6) } });
  assert.equal(run.result.exitCode, 0, run.result.stdout);
  assert.equal(run.result.decision.patch.diff, unifiedDiff(topic(3), topic(6), { path: PATH_IN_REPO }));
  const fresh = await repoRun("repo-new", { repoFiles: { "README.md": "demo\n" } });
  assert.equal(fresh.result.exitCode, 0, fresh.result.stdout);
  assert.match(fresh.result.decision.patch.diff, /^--- \/dev\/null\n/);
  assert.equal(await gitText(fresh.clone, ["show", `propose/events:${PATH_IN_REPO}`], { env: fresh.gitSettings }), topic(6));
  // An executable file keeps its mode.
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
  await git(clone, ["update-index", "--chmod=+x", PATH_IN_REPO], { env: gitSettings });
  await git(clone, ["commit", "-q", "-m", "mode"], { env: gitSettings });
  const w = await workspace("repo-mode", { base: null });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const result = await runProposal(w.args({ repo: clone, branch: "mode-kept" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async () => true });
    assert.equal(result.exitCode, 0, result.stdout);
    assert.match(await gitText(clone, ["ls-tree", "mode-kept", PATH_IN_REPO], { env: gitSettings }), /^100755 blob /);
  });
});

test("CRLF, a missing final newline and non-ASCII text are committed byte for byte", async () => {
  const gitSettings = await isolatedGit();
  const shapes = {
    crlf: topic(6).replaceAll("\n", "\r\n"),
    "no final newline": topic(6).trimEnd(),
    "a leading separator": `---\n${topic(6)}`,
    "non-ASCII": topic(6).replace("retention.ms", "retention.ms # d\u00e9lai \u2713"),
  };
  for (const [label, proposed] of Object.entries(shapes)) {
    const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
    const w = await workspace(`bytes-${label.replaceAll(" ", "-")}`, { base: null, proposed });
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const result = await runProposal(w.args({ repo: clone, branch: "bytes" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async () => true });
      assert.equal(result.exitCode, 0, `${label}: ${result.stdout}`);
      const stored = (await git(clone, ["show", `bytes:${PATH_IN_REPO}`], { env: gitSettings })).stdout;
      assert.equal(stored.equals(Buffer.from(proposed, "utf8")), true, label);
      assert.equal(result.decision.patch.manifest_yaml, proposed, label);
    });
  }
});

test("an autocrlf setting of the clone does not change the committed bytes", async () => {
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
  await git(clone, ["config", "core.autocrlf", "true"], { env: gitSettings });
  await writeFile(path.join(clone, ".gitattributes"), "*.yaml text eol=crlf\n");
  await git(clone, ["add", ".gitattributes"], { env: gitSettings });
  await git(clone, ["commit", "-q", "-m", "attributes"], { env: gitSettings });
  const proposed = topic(6);
  const w = await workspace("autocrlf", { base: null, proposed });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const result = await runProposal(w.args({ repo: clone, branch: "keep-bytes" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async () => true });
    assert.equal(result.exitCode, 0, result.stdout);
    const stored = (await git(clone, ["cat-file", "blob", `keep-bytes:${PATH_IN_REPO}`], { env: gitSettings })).stdout;
    assert.equal(stored.equals(Buffer.from(proposed, "utf8")), true);
  });
});

test("a no, or any answer that is not exactly true, creates nothing and exits 1", async () => {
  for (const [label, answer] of [["no", false], ["a string", "yes"], ["a number", 1], ["nothing", undefined], ["an object", {}]]) {
    const run = await repoRun(`branch-no-${label.replaceAll(" ", "-")}`, { options: { confirm: async () => answer }, flags: { bundle: true } });
    assert.equal(run.result.exitCode, 1, label);
    assert.equal(run.result.created.operator, "rejected", label);
    assert.match(run.result.stdout, /Not created: the answer was not yes\./, label);
    assert.equal(await gitText(run.clone, ["for-each-ref", "--format=%(refname)"], { env: run.gitSettings }), "refs/heads/main\n", label);
    assert.equal(existsSync(path.join(run.w.outbox, "proposals")), false, label);
    const records = await auditRecords(run.w.audit);
    assert.equal(records.length, 1, label);
    assert.equal(records[0].operator.decision, "rejected", label);
  }
});

test("an existing branch is refused before anything is sent or asked", async () => {
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings);
  await git(clone, ["branch", "taken"], { env: gitSettings });
  const taken = (await gitText(clone, ["rev-parse", "taken"], { env: gitSettings })).trim();
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const w = await workspace("branch-taken", { base: null });
    let asked = 0;
    await assert.rejects(runProposal(w.args({ repo: clone, branch: "taken" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async () => { asked += 1; return true; } }), /--branch already exists in --repo/);
    assert.equal(asked, 0);
    assert.equal(fixture.requests.length, 0);
    assert.equal((await gitText(clone, ["rev-parse", "taken"], { env: gitSettings })).trim(), taken);
    assert.equal(existsSync(w.audit), false);
    // The ref is created only if it does not exist: a branch made after the check stays as it was.
    const second = await workspace("branch-raced", { base: null });
    const racing = async (repo, args, settings) => {
      if (args[0] === "update-ref") await git(clone, ["branch", "raced"], { env: gitSettings });
      return runGit(repo, args, settings);
    };
    const result = await runProposal(second.args({ repo: clone, branch: "raced" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, runGit: racing, confirm: async () => true });
    assert.equal(result.exitCode, 1);
    assert.match(result.stdout, /Not created: the local branch could not be made\./);
    assert.equal((await gitText(clone, ["rev-parse", "raced"], { env: gitSettings })).trim(), (await gitText(clone, ["rev-parse", "main"], { env: gitSettings })).trim());
  });
});

test("a clone that is not usable is a usage error", async () => {
  const gitSettings = await isolatedGit();
  const empty = await temp("empty-clone");
  await git(empty, ["init", "-q", "-b", "main"], { env: gitSettings });
  const plain = await temp("plain-dir");
  const bare = await temp("bare-clone");
  await git(bare, ["init", "-q", "--bare"], { env: gitSettings });
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
  await mkdir(path.join(clone, "a-folder"), { recursive: true });
  await writeFile(path.join(clone, "a-folder", "x.txt"), "x\n");
  await git(clone, ["add", "-A"], { env: gitSettings });
  await git(clone, ["commit", "-q", "-m", "folder"], { env: gitSettings });
  const cases = [
    [empty, "b", PATH_IN_REPO, /has no commit/],
    [plain, "b", PATH_IN_REPO, /not a Git work tree/],
    [path.join(plain, "absent"), "b", PATH_IN_REPO, /not a Git work tree/],
    [bare, "b", PATH_IN_REPO, /not a Git work tree/],
    [clone, "b", "a-folder", /not a regular file at HEAD/],
  ];
  for (const [repo, branch, file, pattern] of cases) {
    await assert.rejects(inspectRepo(repo, branch, file, { gitEnv: gitSettings }), pattern, `${path.basename(repo)} ${file}`);
  }
  const ok = await inspectRepo(clone, "fresh", PATH_IN_REPO, { gitEnv: gitSettings });
  assert.equal(ok.base, topic(3));
  assert.match(ok.head, /^[0-9a-f]{40}$/);
  assert.equal((await inspectRepo(clone, "fresh", "not/there.yaml", { gitEnv: gitSettings })).base, null);
});

test("a HEAD that moved after the proposal was read stops the branch", async () => {
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const w = await workspace("branch-moved", { base: null });
    // The question is where the person spends time, so HEAD moves while it is open.
    const result = await runProposal(w.args({ repo: clone, branch: "late" }), {
      now: NOW, env: {}, verifier, gitEnv: gitSettings,
      confirm: async () => {
        await writeFile(path.join(clone, "later.txt"), "later\n");
        await git(clone, ["add", "later.txt"], { env: gitSettings });
        await git(clone, ["commit", "-q", "-m", "later"], { env: gitSettings });
        return true;
      },
    });
    assert.equal(result.exitCode, 1);
    assert.match(result.stdout, /Not created: HEAD of --repo moved after the proposal was read\. Run propose again\./);
    assert.equal(await gitText(clone, ["for-each-ref", "--format=%(refname)"], { env: gitSettings }), "refs/heads/main\n");
  });
});

test("only local git subcommands from a fixed list are run, and nothing else is accepted", async () => {
  assert.deepEqual([...GIT_SUBCOMMANDS], ["rev-parse", "ls-tree", "cat-file", "hash-object", "read-tree", "update-index", "write-tree", "commit-tree", "update-ref"]);
  const gitSettings = await isolatedGit();
  const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
  const seen = [];
  const recording = async (repo, args, settings) => {
    seen.push(args);
    return runGit(repo, args, settings);
  };
  const w = await workspace("branch-list", { base: null });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const result = await runProposal(w.args({ repo: clone, branch: "listed" }), { now: NOW, env: {}, verifier, gitEnv: gitSettings, runGit: recording, confirm: async () => true });
    assert.equal(result.exitCode, 0, result.stdout);
  });
  assert.ok(seen.length >= 10);
  for (const args of seen) assert.ok(GIT_SUBCOMMANDS.includes(args[0]), `git ${args[0]}`);
  const used = new Set(seen.map((args) => args[0]));
  for (const needed of ["rev-parse", "hash-object", "read-tree", "update-index", "write-tree", "commit-tree", "update-ref"]) assert.ok(used.has(needed), needed);
  assert.equal(GIT_SUBCOMMANDS.some((name) => /^(push|fetch|pull|remote|ls-remote|clone|checkout|add|reset|config)$/.test(name)), false);
  assert.equal(Object.isFrozen(GIT_SUBCOMMANDS), true);
  // The module's own source names none of them, and does not use a shell.
  const whole = await readFile(new URL("../src/gitops.mjs", import.meta.url), "utf8");
  // The output guard names "git push" so it can refuse it, and the prose speaks of a pull request.
  const source = whole.split("\n").filter((line) => !line.startsWith("const COMMAND_WORD")).join("\n").replaceAll("pull request", "review request");
  for (const word of ["push", "fetch", "pull", "remote", "ls-remote"]) {
    assert.equal(new RegExp(`(?<![.\\w-])${word}(?![\\w-])`).test(source), false, `the source has the word ${word}`);
  }
  assert.equal(/(?<![.\w])exec\(|\bexecSync\b|\bspawnSync\b|shell:\s*true/.test(source), false);
  assert.equal(/execFile/.test(source), true);
  // Both settings go before -C, so a clone's own config cannot name a hook or a file-system monitor to run.
  assert.equal(source.includes('["-c", `core.hooksPath=${devNull}`, "-c", "core.fsmonitor=false", "-C", repo, ...args]'), true);
  // And they hold in a clone whose config names an fsmonitor program: it is never run.
  const marker = path.join(await temp("fsmonitor"), "ran");
  const hook = path.join(path.dirname(marker), "monitor.sh");
  await writeFile(hook, `#!/bin/sh\ntouch ${marker}\n`, { mode: 0o755 });
  await git(clone, ["config", "core.fsmonitor", hook], { env: gitSettings });
  await inspectRepo(clone, "monitored", PATH_IN_REPO, { gitEnv: gitSettings });
  assert.equal(existsSync(marker), false, "the fsmonitor program ran");
  assert.equal(/git push/.test(source), false);
});

// ---- the bundle

test("with a yes, --bundle writes three files in a folder named by the id, 0700 and 0600", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const w = await workspace("bundle-yes", { proposed: MARKED, base: MARKED_BASE });
    const asked = [];
    const result = await runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async (question) => { asked.push(question); return true; } });
    assert.equal(result.exitCode, 0, result.stdout);
    assert.equal(result.word, "ask");
    const folder = path.join(w.outbox, "proposals", result.decision.id.slice(7, 19));
    assert.equal(asked.length, 1);
    assert.ok(asked[0].includes(folder), "the question names the folder");
    assert.equal(result.created.bundle.directory, folder);
    assert.equal((await stat(folder)).mode & 0o777, 0o700);
    for (const name of ["proposal.json", "manifest.yaml", "change.diff"]) assert.equal((await stat(path.join(folder, name))).mode & 0o777, 0o600, name);
    assert.equal(await readFile(path.join(folder, "manifest.yaml"), "utf8"), MARKED);
    assert.equal(await readFile(path.join(folder, "change.diff"), "utf8"), result.decision.patch.diff);
    const record = JSON.parse(await readFile(path.join(folder, "proposal.json"), "utf8"));
    assert.equal(record.proposal, result.decision.id);
    assert.equal(record.patch.path, PATH_IN_REPO);
    assert.equal(Object.hasOwn(record.patch, "manifest_yaml"), false);
    assert.equal(JSON.stringify(record).includes("UNIQUE-MANIFEST-7731"), false);
    assert.match(result.stdout, /Created: the proposal files are in /);
    // The same proposal again finds the folder and refuses, before it sends anything.
    const requests = fixture.requests.length;
    await assert.rejects(runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async () => true }), /The proposal folder already exists/);
    assert.equal(fixture.requests.length, requests);
    // Without --bundle the same proposal is still shown.
    const shown = await runProposal(w.args({}), { now: NOW, env: {}, verifier });
    assert.equal(shown.exitCode, 0);
    assert.equal(shown.word, "allow");
  });
});

test("a proposals folder that is a symlink gets nothing written through it, and a symlink at the bundle path is taken", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const w = await workspace("bundle-link", { proposed: MARKED, base: MARKED_BASE });
    const elsewhere = await temp("bundle-link-target");
    await mkdir(w.outbox, { recursive: true });
    await symlink(elsewhere, path.join(w.outbox, "proposals"));
    const result = await runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async () => true });
    assert.equal(result.exitCode, 1);
    assert.equal(result.created.bundle, null);
    assert.match(result.stdout, /Not created: the proposal folder could not be written\./);
    assert.deepEqual(await readdir(elsewhere), [], "nothing was written through the link");
    assert.equal((await lstat(path.join(w.outbox, "proposals"))).isSymbolicLink(), true);

    // A symlink at the bundle path is taken, whatever it points at, and is not written through either.
    const id = result.decision.id;
    const second = await workspace("bundle-link-dir", { proposed: MARKED, base: MARKED_BASE });
    const target = await temp("bundle-link-dir-target");
    await mkdir(path.join(second.outbox, "proposals"), { recursive: true });
    await symlink(path.join(target, "absent"), bundleDirectory(second.outbox, id));
    assert.equal(await bundleFree(second.outbox, id), false);
    await assert.rejects(createBundle({ outbox: second.outbox, id, files: { "a.txt": "x" } }));
    assert.deepEqual(await readdir(target), []);
    assert.equal(await bundleFree(w.dir, id), true, "a path with nothing at it is free");
  });
});

test("--bundle and --repo together are one question that names both, and one audit record", async () => {
  const run = await repoRun("both", { flags: { bundle: true } });
  assert.equal(run.result.exitCode, 0, run.result.stdout);
  assert.equal(run.asked.length, 1);
  assert.ok(run.asked[0].includes("propose/events"));
  assert.ok(run.asked[0].includes(path.join(run.w.outbox, "proposals")));
  assert.ok(run.result.created.bundle);
  assert.ok(run.result.created.branch);
  assert.equal((await auditRecords(run.w.audit)).length, 1);
});

test("an audit folder that cannot be written means nothing is created, and the word does not change", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const gitSettings = await isolatedGit();
    const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
    const w = await workspace("audit-blocked", { base: null });
    // A regular file stands where the audit folder's parent should be, so it cannot be made, even by root.
    const blocker = path.join(w.dir, "not-a-folder");
    await writeFile(blocker, "x");
    const errors = [];
    const result = await runProposal(w.args({ audit: path.join(blocker, "audit"), bundle: true, repo: clone, branch: "never" }), {
      now: NOW, env: {}, verifier, gitEnv: gitSettings, confirm: async () => true, err: (chunk) => errors.push(chunk),
    });
    assert.equal(result.word, "ask");
    assert.equal(result.exitCode, 1);
    assert.equal(result.audit.ok, false);
    assert.deepEqual(errors, ["audit: not written\n"]);
    assert.match(result.stdout, /Not created: the approval could not be recorded in the audit log\./);
    assert.ok(result.stdout.includes("\nManifest ("), "the proposal text is still printed");
    assert.equal(existsSync(path.join(w.outbox, "proposals")), false);
    assert.equal(await gitText(clone, ["for-each-ref", "--format=%(refname)"], { env: gitSettings }), "refs/heads/main\n");
    // With nothing to write, a failed audit changes neither the word nor the exit code.
    const plain = await runProposal(w.args({ audit: path.join(blocker, "audit") }), { now: NOW, env: {}, verifier, err: () => undefined });
    assert.equal(plain.word, "allow");
    assert.equal(plain.exitCode, 0);
    assert.equal(plain.audit.ok, false);
  });
});

// ---- the audit record

test("one proposal record is written for each outcome, and it holds enums and a hash only", async () => {
  const marker = "SYNTHETIC-SECRET-MARKER";
  const cases = [
    ["allow", {}, { kind: "pass" }, { word: "allow", verifier: ["pass", true], operator: "not-asked", ownership: "fresh" }],
    ["verifier block", { proposed: MARKED.replace("partitions: 6", "partitions: 6\n  extra: 1") }, { kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] }, { word: "block", verifier: ["repair", true], operator: "not-asked", ownership: "fresh" }],
    ["credential", { proposed: `${MARKED}# password: x\n` }, { kind: "pass" }, { word: "block", verifier: [null, false], operator: "not-asked", ownership: null }],
    ["redirect", { proposed: STATEFULSET }, { kind: "pass" }, { word: "redirect", verifier: [null, false], operator: "not-asked", ownership: null }],
    ["deny", { cluster: "old" }, { kind: "pass" }, { word: "deny", verifier: [null, false], operator: "not-asked", ownership: "stale" }],
    ["bundle with no terminal", { bundle: true }, { kind: "pass" }, { word: "ask", verifier: ["pass", true], operator: "not-asked", ownership: "fresh" }],
  ];
  for (const [label, extra, script, want] of cases) {
    await withFixture(script, async (fixture, verifier) => {
      const w = await workspace(`audit-${label.replaceAll(" ", "-")}`, { proposed: extra.proposed ?? MARKED, base: MARKED_BASE });
      const flags = { ...extra };
      delete flags.proposed;
      const result = await runProposal(w.args(flags), { now: NOW, env: {}, verifier });
      const records = await auditRecords(w.audit);
      assert.equal(records.length, 1, label);
      const [record] = records;
      assert.equal(record.schema_version, 1);
      assert.equal(record.event, "proposal", label);
      assert.equal(record.source, "cli", label);
      assert.equal(record.tool, "propose", label);
      assert.equal(record.request_kind, "proposal", label);
      assert.equal(record.request_hash, result.decision.id, label);
      assert.equal(record.final_verdict, want.word, label);
      assert.equal(record.gate.action, want.word, label);
      assert.equal(record.gate.ownership, want.ownership, label);
      assert.equal(record.verifier.called, want.verifier[1], label);
      assert.equal(record.verifier.verdict, want.verifier[0], label);
      assert.equal(record.operator.decision, want.operator, label);
      assert.deepEqual(record.judge, { enabled: false, called: false, status: null, verdict: null }, label);
      assert.deepEqual(record.withheld, want.withheld ?? [], label);
      assert.equal(record.environment, flags.cluster ?? "demo", label);
      const line = JSON.stringify(record);
      for (const text of ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410", PATH_IN_REPO, "retention", "partitions", marker]) assert.equal(line.includes(text), false, `${label} holds ${text}`);
    });
  }
});

test("the owner redirect ids are recorded: R4 for a StatefulSet, the Pod one that has no slash, and the claim one", async () => {
  const w = await workspace("audit-redirect-ids", { proposed: STATEFULSET, base: null });
  const result = await runProposal(w.args({ base: null }), { now: NOW, env: {} });
  assert.equal(result.word, "redirect");
  const [workload] = await auditRecords(w.audit);
  assert.equal(workload.gate.redirect_invariant, "ksre:ownership-invariant/R4");
  assert.deepEqual(workload.withheld, []);
  // The harness-local id, which has no slash, is still the one for a Pod, and is still recorded.
  const pod = await workspace("audit-redirect-pod", { proposed: "apiVersion: v1\nkind: Pod\nmetadata:\n  name: demo-broker-0\n", base: null });
  await runProposal(pod.args({ base: null }), { now: NOW, env: {} });
  const [owned] = await auditRecords(pod.audit);
  assert.equal(owned.gate.redirect_invariant, "harness:operator-managed-workload");
  assert.deepEqual(owned.withheld, []);
  const pvc = await workspace("audit-redirect-pvc", { proposed: "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: data-0\n", base: null });
  await runProposal(pvc.args({ base: null }), { now: NOW, env: {} });
  const [claim] = await auditRecords(pvc.audit);
  assert.equal(claim.gate.redirect_invariant, "ksre:ownership-invariant/R2");
  assert.deepEqual(claim.withheld, []);
});

test("an unknown --cluster name is free text: it gives deny, one record, and neither name reaches the audit folder", async () => {
  for (const cluster of ["not-in-config", "SYNTHETIC-SECRET-MARKER-cluster1"]) {
    const w = await workspace(`audit-unknown-${cluster.slice(0, 6)}`, { proposed: topic(6), base: null });
    const result = await runProposal(w.args({ cluster, base: null }), { now: NOW, env: {} });
    assert.equal(result.word, "deny", cluster);
    const records = await auditRecords(w.audit);
    assert.equal(records.length, 1, cluster);
    assert.equal(records[0].environment, null, cluster);
    assert.equal(records[0].environment_matched, null, cluster);
    assert.equal(records[0].final_verdict, "deny", cluster);
    assert.deepEqual(records[0].withheld, [], cluster);
    const text = await treeText(w.audit);
    assert.equal(text.includes(cluster), false, `${cluster} reached the audit folder`);
    assert.equal(text.includes("SYNTHETIC-SECRET-MARKER"), false);
  }
});

test("synthetic secret markers in the manifest, the base, the summary and the path never reach the audit folder", async () => {
  const marker = (name) => `SYNTHETIC-SECRET-MARKER-${name}`;
  const cases = {
    "in the manifest": { proposed: `${topic(6)}# password: ${marker("m1")}\n`, base: topic(3), flags: {}, markers: [marker("m1")] },
    "in the base": { proposed: topic(6), base: `${topic(3)}# password: ${marker("b1")}\n`, flags: {}, markers: [marker("b1")] },
    "in the manifest, as a Secret": { proposed: `apiVersion: v1\nkind: Secret\nmetadata:\n  name: a\nstringData:\n  k: ${marker("m2")}\n`, base: null, flags: { base: null }, markers: [marker("m2")] },
    "in the summary": { proposed: topic(6), base: topic(3), flags: { summary: `Raise it for ${marker("s1")}` }, markers: [marker("s1")] },
    "in the path": { proposed: topic(6), base: topic(3), flags: { path: `clusters/${marker("p1")}/events.yaml` }, markers: [marker("p1")] },
    "in an annotation": { proposed: topic(6, { note: marker("a1") }), base: topic(3), flags: {}, markers: [marker("a1")] },
  };
  for (const [label, item] of Object.entries(cases)) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const w = await workspace(`markers-${label.replaceAll(" ", "-")}`, { proposed: item.proposed, base: item.base });
      const result = await runProposal(w.args(item.flags), { now: NOW, env: {}, verifier });
      const records = await auditRecords(w.audit);
      assert.equal(records.length, 1, `${label}: a record was written`);
      const text = await treeText(w.audit);
      for (const secret of [...item.markers, "SYNTHETIC-SECRET-MARKER"]) assert.equal(text.includes(secret), false, `${label}: ${secret} reached the audit folder`);
      for (const value of [item.flags.summary, item.flags.path, PATH_IN_REPO, "retention.ms"]) if (value) assert.equal(text.includes(value), false, `${label}: ${value} reached the audit folder`);
      // A refused proposal prints neither file.
      if (result.word === "block") {
        for (const secret of item.markers) assert.equal(result.stdout.includes(secret), false, `${label}: stdout`);
      }
      // A marker in the manifest never reaches the verifier.
      if (label !== "in the summary" && label !== "in the path" && label !== "in an annotation") assert.equal(fixture.requests.length, 0, label);
    });
  }
});

// ---- the companion rollback and the post-sync check (#98)

const sha = (text) => `sha256:${createHash("sha256").update(text, "utf8").digest("hex")}`;
// The words the drift instruction may not hold: no git transport word and no live command.
const NOT_IN_RECHECK = /(?<![.\w-])(?:push|fetch|remote|ls-remote)(?![\w-])|(?<![.\w-])pull(?! request)(?![\w-])|(?:^|[^A-Za-z0-9-])(?:kubectl|oc|helm|kafka-[a-z0-9-]*)(?![A-Za-z0-9-])/i;
const ISR = "ksre:collector/inspect-isr-status";
const CFS = "ksre:collector/inspect-cfs-cpu-throttling";
const TLS_COLLECTOR = "ksre:collector/inspect-tls-cert-metadata";
const STORAGE = "ksre:collector/inspect-storage-status";
const BROKER = "ksre:collector/inspect-broker-health";
const URP = "ksre:symptom/urp-spike";
const HANDSHAKE = "ksre:symptom/tls-handshake-failure";
const CRASHLOOP = "ksre:symptom/broker-crashloop";
const zookeeper = (size, replicas = "3") => `  zookeeper:\n    replicas: ${replicas}\n${persistentStorage(size, { indent: 4 })}`;
const pool = (options) => nodePool(options);
const withNodeIds = (ids) => pool({ annotations: [["strimzi.io/remove-node-ids", ids]] });
// A base the line scanner reads and the strict parser does not: an anchor on a value.
const anchored = (text) => text.replace("version: 4.1.0", "version: &v 4.1.0");

// Round 2, finding 1: valid retention-only changes. [label, base, proposed, reasons, uncertain]
const kafkaConfig = (lines) => kafka({ extraConfig: lines });
const RETENTION_WITHHELD = [
  ["a retention.ms shrink", topic(3), topic(3, { retention: "3600000" }), ["retention-shrink"], false],
  ["a retention.ms lengthening", topic(3), topic(3, { retention: "172800000" }), ["retention-expansion-inverse-shrink"], false],
  ["a retention.ms of zero, from a day", topic(3), topic(3, { retention: "0" }), ["retention-shrink"], false],
  ["a retention.bytes shrink above 2^32", topic(3, { retentionBytes: "10737418240" }), topic(3, { retentionBytes: "5368709120" }), ["retention-shrink"], false],
  ["a retention.bytes lengthening above 2^32", topic(3, { retentionBytes: "5368709120" }), topic(3, { retentionBytes: "10737418240" }), ["retention-expansion-inverse-shrink"], false],
  // 2^53 + 1 and 2^53 are one Number; as BigInt they are not.
  ["a retention.bytes lengthening past what a Number holds exactly", topic(3, { retentionBytes: "9007199254740992" }), topic(3, { retentionBytes: "9007199254740993" }), ["retention-expansion-inverse-shrink"], false],
  ["a retention.bytes shrink of thirty digits", topic(3, { retentionBytes: "999999999999999999999999999999" }), topic(3, { retentionBytes: "999999999999999999999999999998" }), ["retention-shrink"], false],
  ["an unlimited retention.ms made finite", topic(3, { retention: "-1" }), topic(3), ["retention-shrink"], false],
  ["a finite retention.ms made unlimited", topic(3), topic(3, { retention: "-1" }), ["retention-expansion-inverse-shrink"], false],
  ["an unlimited retention.bytes made finite", topic(3, { retentionBytes: "-1" }), topic(3, { retentionBytes: "1073741824" }), ["retention-shrink"], false],
  ["a finite retention.bytes made unlimited", topic(3, { retentionBytes: "1073741824" }), topic(3, { retentionBytes: "-1" }), ["retention-expansion-inverse-shrink"], false],
  ["retention.ms and retention.bytes moving apart", topic(3, { retentionBytes: "1073741824" }), topic(3, { retention: "172800000", retentionBytes: "536870912" }), ["retention-expansion-inverse-shrink", "retention-shrink"], false],
  ["a partition increase and a retention shrink together", topic(3), topic(6, { retention: "3600000" }), ["partition-increase", "retention-shrink"], false],
  ["a Kafka log.retention.ms shrink", kafka(), kafka({ retention: "86400000" }), ["retention-shrink"], false],
  ["a Kafka log.retention.ms made unlimited", kafka(), kafka({ retention: "-1" }), ["retention-expansion-inverse-shrink"], false],
  ["a Kafka log.retention.minutes lengthening", kafkaConfig("      log.retention.minutes: 60\n"), kafkaConfig("      log.retention.minutes: 120\n"), ["retention-expansion-inverse-shrink"], false],
  ["a Kafka log.retention.hours shrink", kafkaConfig("      log.retention.hours: 168\n"), kafkaConfig("      log.retention.hours: 24\n"), ["retention-shrink"], false],
  ["a Kafka log.retention.bytes shrink above 2^32", kafkaConfig("      log.retention.bytes: 10737418240\n"), kafkaConfig("      log.retention.bytes: 1073741824\n"), ["retention-shrink"], false],
  // An inherited default nobody here can read, and values that are not a Kafka retention integer.
  ["a retention.ms added where the broker default applied", topic(3, { retention: null, compression: "lz4" }), topic(3, { compression: "lz4" }), ["uncertain-retention"], true],
  ["a retention.ms removed, falling back to the broker default", topic(3, { compression: "lz4" }), topic(3, { retention: null, compression: "lz4" }), ["uncertain-retention"], true],
  ["a retention.bytes added", topic(3), topic(3, { retentionBytes: "1073741824" }), ["uncertain-retention"], true],
  ["a retention.ms removed with the whole config", topic(3), topic(3, { retention: null }), ["uncertain-retention"], true],
  ["a retention.ms of 7d", topic(3), topic(3, { retention: "7d" }), ["uncertain-retention"], true],
  ["a retention.ms of -2", topic(3), topic(3, { retention: "-2" }), ["uncertain-retention"], true],
  ["a retention.ms of 1.5", topic(3), topic(3, { retention: "1.5" }), ["uncertain-retention"], true],
  ["a retention.ms with a leading zero", topic(3), topic(3, { retention: "086400000" }), ["uncertain-retention"], true],
  ["an empty retention.ms", topic(3), topic(3, { retention: "" }), ["uncertain-retention"], true],
  ["a retention.ms of thirty-one digits", topic(3), topic(3, { retention: "1".repeat(31) }), ["uncertain-retention"], true],
  ["a retention.ms that is not a string", topic(3), topic(3).replace('retention.ms: "86400000"', "retention.ms:\n      - 86400000"), ["uncertain-retention"], true],
  ["a topic config that is not a mapping", topic(3), `${topic(3, { retention: null })}  config: oops\n`, ["uncertain-retention"], true],
  ["a malformed retention on both sides, unchanged", topic(3, { retention: "7d" }), topic(3, { retention: "7d", compression: "lz4" }), ["uncertain-retention"], true],
  ["a Kafka log.retention.hours added where the default applied", kafka(), kafkaConfig("      log.retention.hours: 168\n"), ["uncertain-retention"], true],
  ["a Kafka log.retention.ms removed", kafka(), kafka({ retention: null, ioThreads: "8" }), ["uncertain-retention"], true],
  ["a Kafka log.retention.bytes that is not a number", kafkaConfig("      log.retention.bytes: 1073741824\n"), kafkaConfig("      log.retention.bytes: 1GB\n"), ["uncertain-retention"], true],
  ["a Kafka config that is not a mapping", kafka({ ioThreads: "8" }), kafka({ retention: null }).replace("    version: 4.1.0\n", "    version: 4.1.0\n    config: oops\n"), ["uncertain-retention"], true],
];

// Base and proposed pairs that a revert of the file puts back exactly.
const REVERSIBLE = [
  ["a KafkaTopic compression.type change beside an unchanged retention.ms", topic(3, { compression: "producer" }), topic(3, { compression: "lz4" })],
  ["a KafkaTopic compression.type change beside an unlimited retention on both sides", topic(3, { retention: "-1", compression: "producer" }), topic(3, { retention: "-1", compression: "lz4" })],
  ["a KafkaTopic compression.type change beside an unchanged retention.bytes", topic(3, { retentionBytes: "10737418240" }), topic(3, { retentionBytes: "10737418240", compression: "lz4" })],
  ["a KafkaTopic annotation change", topic(3, { note: "before" }), topic(3, { note: "after" })],
  ["a KafkaNodePool CPU and memory change", pool(), pool({ cpu: "4", memory: "16Gi" })],
  ["the same volume size written in another unit", pool({ storage: persistentStorage("1024Gi") }), pool({ storage: persistentStorage("1Ti"), cpu: "4" })],
  ["an ephemeral volume's size limit", pool({ storage: ephemeralStorage("10Gi") }), pool({ storage: ephemeralStorage("20Gi") })],
  ["a stateless KafkaConnect replica change", connect({ replicas: "1" }), connect({ replicas: "3" })],
  ["a KafkaUser ACL change", kafkaUser({ operation: "Read" }), kafkaUser({ operation: "Write" })],
  ["a KafkaUser quota change", kafkaUser({ producerRate: "1048576" }), kafkaUser({ producerRate: "2097152" })],
  ["a Kafka num.io.threads change beside an unchanged log.retention.ms", kafka(), kafka({ ioThreads: "8" })],
  ["a Kafka num.io.threads change beside spec.kafka.authorization", kafka({ authorization: true }), kafka({ authorization: true, ioThreads: "8" })],
  ["a Kafka config change with log.retention.hours the same on both sides", kafka({ extraConfig: "      log.retention.hours: 168\n" }), kafka({ ioThreads: "8", extraConfig: "      log.retention.hours: 168\n" })],
  ["an Application spec change", application(), application("  syncPolicy:\n    automated: {}\n")],
  ["a reversible multi-document manifest", `${topic(3)}---\n${pool()}`, `${topic(3, { compression: "lz4" })}---\n${pool({ cpu: "4" })}`],
];

// [label, base, proposed, reasons, uncertain]
const WITHHELD = [
  ["a new file", null, topic(3), ["new-resource-creation"], false],
  ["a partition increase", topic(3), topic(6), ["partition-increase"], false],
  ["a partition decrease", topic(6), topic(3), ["partition-decrease"], false],
  ["a spec.topicName change", topic(3), topic(3, { topicName: "events-v2" }), ["topic-name-change"], false],
  ["a deleted document", `${topic(3)}---\n${topic(3, { name: "orders" })}`, topic(3), ["resource-deletion"], false],
  ["an added document", topic(3), `${topic(3)}---\n${topic(3, { name: "orders" })}`, ["inverse-resource-deletion"], false],
  ["a deletionTimestamp", topic(3), topic(3).replace("  namespace: kafka\n", "  namespace: kafka\n  deletionTimestamp: \"2026-12-06T08:00:00Z\"\n"), ["resource-deletion"], false],
  ["a storage shrink", pool({ storage: persistentStorage("200Gi") }), pool({ storage: persistentStorage("100Gi") }), ["storage-shrink"], false],
  ["a storage expansion", pool({ storage: persistentStorage("100Gi") }), pool({ storage: persistentStorage("200Gi") }), ["storage-expansion-inverse-shrink"], false],
  ["a cross-unit expansion from 500Gi to 1Ti", pool({ storage: persistentStorage("500Gi") }), pool({ storage: persistentStorage("1Ti") }), ["storage-expansion-inverse-shrink"], false],
  ["a cross-unit expansion from 512Mi to 1Gi", pool({ storage: persistentStorage("512Mi") }), pool({ storage: persistentStorage("1Gi") }), ["storage-expansion-inverse-shrink"], false],
  ["a decimal to binary expansion from 100G to 100Gi", pool({ storage: persistentStorage("100G") }), pool({ storage: persistentStorage("100Gi") }), ["storage-expansion-inverse-shrink"], false],
  ["a cross-unit shrink from 1Ti to 1000Gi", pool({ storage: persistentStorage("1Ti") }), pool({ storage: persistentStorage("1000Gi") }), ["storage-shrink"], false],
  ["a JBOD volume expansion", pool({ storage: jbodStorage([[0, "100Gi"], [1, "100Gi"]]) }), pool({ storage: jbodStorage([[0, "100Gi"], [1, "200Gi"]]) }), ["storage-expansion-inverse-shrink"], false],
  ["a JBOD volume addition", pool({ storage: jbodStorage([[0, "100Gi"]]) }), pool({ storage: jbodStorage([[0, "100Gi"], [1, "100Gi"]]) }), ["storage-topology-change"], false],
  ["a JBOD volume removal", pool({ storage: jbodStorage([[0, "100Gi"], [1, "100Gi"]]) }), pool({ storage: jbodStorage([[0, "100Gi"]]) }), ["storage-topology-change"], false],
  ["a storage class change", pool({ storage: persistentStorage("100Gi", { storageClass: "standard" }) }), pool({ storage: persistentStorage("100Gi", { storageClass: "fast" }) }), ["storage-topology-change"], false],
  ["a persistent to ephemeral change", pool({ storage: persistentStorage("100Gi") }), pool({ storage: ephemeralStorage() }), ["storage-topology-change"], false],
  ["storage on one side only", pool({ storage: persistentStorage("100Gi") }), pool({ storage: "" }), ["storage-topology-change"], false],
  ["a Kafka storage shrink", kafka(), kafka({ storage: persistentStorage("50Gi", { indent: 4 }) }), ["storage-shrink"], false],
  ["a ZooKeeper storage expansion", kafka({ zookeeper: zookeeper("10Gi") }), kafka({ zookeeper: zookeeper("20Gi") }), ["storage-expansion-inverse-shrink"], false],
  ["a KafkaNodePool replica shrink", pool({ replicas: "6" }), pool({ replicas: "3" }), ["broker-replica-shrink"], false],
  ["a KafkaNodePool replica increase", pool({ replicas: "3" }), pool({ replicas: "6" }), ["broker-replica-expansion-inverse-shrink"], false],
  ["a Kafka replica increase", kafka({ replicas: "3" }), kafka({ replicas: "5" }), ["broker-replica-expansion-inverse-shrink"], false],
  ["a ZooKeeper replica shrink", kafka({ zookeeper: zookeeper("10Gi", "3") }), kafka({ zookeeper: zookeeper("10Gi", "1") }), ["broker-replica-shrink"], false],
  ["a volume expansion and a replica increase together", pool({ replicas: "3" }), pool({ replicas: "6", storage: persistentStorage("200Gi") }), ["storage-expansion-inverse-shrink", "broker-replica-expansion-inverse-shrink"], false],
  ["a broker role removal", pool({ roles: ["broker", "controller"] }), pool({ roles: ["controller"] }), ["broker-role-removal"], false],
  ["a broker role addition", pool({ roles: ["controller"] }), pool({ roles: ["controller", "broker"] }), ["broker-role-removal"], false],
  ["a controller role addition", pool({ roles: ["broker"] }), pool({ roles: ["broker", "controller"] }), ["controller-role-change"], false],
  ["a controller role removal", pool({ roles: ["broker", "controller"] }), pool({ roles: ["broker"] }), ["controller-role-change"], false],
  ["both roles changing", pool({ roles: ["broker"] }), pool({ roles: ["controller"] }), ["broker-role-removal", "controller-role-change"], false],
  ["a remove-node-ids annotation added", pool(), withNodeIds("[3]"), ["remove-node-ids-change"], false],
  ["a remove-node-ids annotation changed", withNodeIds("[3]"), withNodeIds("[4]"), ["remove-node-ids-change"], false],
  ["a remove-node-ids annotation removed", withNodeIds("[3]"), pool(), ["remove-node-ids-change"], false],
  // Round 2, finding 1: retention, in either direction, with every other field the same.
  ...RETENTION_WITHHELD,
  ["a partition count missing on one side", topic(3), topic(3).replace("  partitions: 3\n", ""), ["uncertain-partitions"], true],
  ["a partition count of zero", topic(0), topic(3), ["uncertain-partitions"], true],
  ["a partition count that is not a number", topic(3), topic("three"), ["uncertain-partitions"], true],
  ["a storage size that is not a quantity", pool({ storage: persistentStorage("100GB") }), pool({ storage: persistentStorage("200Gi") }), ["uncertain-storage"], true],
  ["a storage size in exponent form", pool({ storage: persistentStorage("1e3") }), pool({ storage: persistentStorage("200Gi") }), ["uncertain-storage"], true],
  ["a storage type this does not know", pool({ storage: persistentStorage("100Gi").replace("persistent-claim", "nfs") }), pool({ storage: persistentStorage("100Gi").replace("persistent-claim", "nfs").replace("deleteClaim: false", "deleteClaim: true") }), ["uncertain-storage"], true],
  ["a JBOD volume with no id", pool({ storage: jbodStorage([[0, "100Gi"]]).replace("- id: 0\n        type", "- type") }), pool({ storage: jbodStorage([[0, "100Gi"]]).replace("- id: 0\n        type", "- type").replace("deleteClaim: false", "deleteClaim: true") }), ["uncertain-storage"], true],
  ["a replica count missing on one side", pool({ replicas: "3" }), pool({ replicas: null }), ["uncertain-replicas"], true],
  ["a replica count that is not a whole number", pool({ replicas: "3" }), pool({ replicas: "3.5" }), ["uncertain-replicas"], true],
  ["an empty role list", pool({ roles: ["broker"] }), pool({ roles: "[]" }), ["uncertain-roles"], true],
  ["a role this does not know", pool({ roles: ["broker"] }), pool({ roles: ["broker", "observer"] }), ["uncertain-roles"], true],
  ["roles that are not a list", pool({ roles: ["broker"] }), pool({ roles: "broker" }), ["uncertain-roles"], true],
  ["roles missing on one side", pool({ roles: ["broker"] }), pool({ roles: null }), ["uncertain-roles"], true],
  ["a base that names one resource twice", `${topic(3)}---\n${topic(3)}`, topic(3, { retention: "1" }), ["unparseable-or-ambiguous-base"], true],
  ["a proposed file that names one resource twice", topic(3), `${topic(3, { retention: "1" })}---\n${topic(3, { retention: "1" })}`, ["unparseable-or-ambiguous-base"], true],
  ["a base outside the strict parser's subset", anchored(kafka()), kafka({ retention: "1" }), ["unparseable-or-ambiguous-base"], true],
  ["a base with a document in another API group", `${topic(3)}---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n`, topic(3, { retention: "1" }), ["unparseable-or-ambiguous-base"], true],
  ["a base that holds an operator-owned kind", `${topic(3)}---\napiVersion: v1\nkind: Pod\nmetadata:\n  name: demo-broker-0\n`, topic(3, { retention: "1" }), ["unparseable-or-ambiguous-base"], true],
  ["a base the line scanner cannot read", "kind: KafkaTopic\n", topic(3), ["unparseable-or-ambiguous-base"], true],
];

test("a reversible change has its exact inverse checked second on the proposal gate, and is offered as a ready rollback", async () => {
  for (const [label, base, proposed] of REVERSIBLE) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.word, "allow", `${label}: ${decision.reason}`);
      // Two check_manifest calls: the proposed text, then the base as the inverse manifest.
      assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/check-manifest", "/v1/check-manifest"], label);
      assert.equal(fixture.requests[0].body.manifest_yaml, proposed, label);
      assert.equal(fixture.requests[1].body.manifest_yaml, base, label);
      assert.equal(fixture.requests[1].body.mutation, "gitops-commit", label);
      assert.equal(fixture.requests[1].body.gate_context, "proposal", label);
      const { rollback } = decision;
      assert.equal(rollback.status, "ready", `${label}: ${rollback.reason}`);
      assert.deepEqual([rollback.ready, rollback.irreversible, rollback.uncertain, rollback.quarantined], [true, false, false, false], label);
      assert.deepEqual(rollback.reasons, [], label);
      assert.equal(rollback.manifest_yaml, base, label);
      assert.equal(rollback.diff, unifiedDiff(proposed, base, { path: PATH_IN_REPO }), label);
      assert.equal(rollback.path, PATH_IN_REPO);
      assert.equal(rollback.base_sha256, sha(base));
      assert.equal(rollback.proposed_sha256, sha(proposed));
      assert.equal(rollback.repo_head, null);
      assert.equal(rollback.drift_recheck_required, true);
      assert.equal(rollback.drift_recheck, DRIFT_RECHECK);
      assert.deepEqual(rollback.targets, decision.targets.map((item) => ({ cluster: "demo", namespace: item.namespace || "kafka", api_version: item.api_version, kind: item.kind, name: item.name })), label);
      assert.equal(rollback.verification.called, true);
      assert.equal(rollback.verification.verdict, "pass");
      // The preview: the forward patch, then the rollback, then the post-check, then the closing sentences.
      const text = preview(decision);
      const ready = `\nRollback: ready (verified via check_manifest; base ${sha(base)} -> proposed ${sha(proposed)}). ${DRIFT_RECHECK}\n`;
      assert.ok(text.includes(ready), label);
      assert.ok(text.includes(`\nRollback manifest (${PATH_IN_REPO}):\n${base.trimEnd()}\n\nRollback diff:\n${rollback.diff.trimEnd()}\n`), label);
      const order = ["\nDiff:\n", ready, "\nPost-check (not yet observed): ", "\n\nThe change goes through a pull request"].map((part) => text.indexOf(part));
      assert.deepEqual([...order].sort((a, b) => a - b), order, label);
      assert.ok(order.every((at) => at > 0), label);
      assert.ok(text.endsWith("\n\nThe change goes through a pull request in the GitOps repository.\nThe harness neither applies nor pushes it.\n"));
      const json = jsonOf(decision);
      assert.equal(json.rollback.status, "ready");
      assert.equal(json.rollback.manifest_yaml, base);
      assert.equal(json.rollback.diff, rollback.diff);
      assert.equal(json.rollback.verification.grants_write, false);
      // Without the patch (the bundle's proposal.json) the rollback holds no manifest text and no diff either.
      const bare = renderJson({ decision, word: decision.word, reason: decision.reason }, false);
      assert.equal(Object.hasOwn(bare.rollback, "manifest_yaml"), false);
      assert.equal(Object.hasOwn(bare.rollback, "diff"), false);
      assert.equal(bare.rollback.base_sha256, sha(base));
      capture(`rollback ready: ${label}`, text);
      capture(`json rollback ready: ${label}`, JSON.stringify(json), true);
    });
  }
});

test("a change a revert cannot undo, in either direction, or cannot read, has its rollback withheld with its reasons, and the verifier is asked once", async () => {
  for (const [label, base, proposed, reasons, uncertain] of WITHHELD) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.word, "allow", `${label}: ${decision.reason}`);
      assert.equal(fixture.requests.length, 1, `${label}: the inverse manifest was sent`);
      const { rollback } = decision;
      assert.equal(rollback.status, "withheld", label);
      assert.deepEqual([rollback.ready, rollback.irreversible, rollback.uncertain, rollback.quarantined], [false, true, uncertain, false], label);
      assert.deepEqual(rollback.reasons, reasons, label);
      assert.deepEqual([rollback.manifest_yaml, rollback.diff, rollback.verification, rollback.lines_added, rollback.lines_removed], [null, null, null, null, null], label);
      assert.equal(rollback.base_sha256, base === null ? null : sha(base), label);
      assert.equal(rollback.proposed_sha256, sha(proposed), label);
      assert.equal(rollback.drift_recheck_required, true, label);
      for (const word of reasons) assert.ok(rollback.reason.includes(word), `${label}: ${word}`);
      const text = preview(decision);
      assert.ok(text.includes(`\nRollback warning (irreversible): ${rollback.reason}\n`), label);
      assert.equal(text.includes("Rollback manifest ("), false, label);
      assert.equal(text.includes("Rollback diff:"), false, label);
      assert.equal(text.includes("Rollback: ready"), false, label);
      const json = jsonOf(decision);
      assert.equal(json.rollback.manifest_yaml, null, label);
      assert.equal(json.rollback.diff, null, label);
      assert.equal(json.rollback.verification, null, label);
      capture(`rollback withheld: ${label}`, text);
    });
  }
});

test("with the judge on, the calls run check_manifest, evaluate_risk, then check_manifest on the inverse", async () => {
  const on = { enabled: true, url: "http://127.0.0.1:8081/v1", model: "demo-judge", timeoutMs: 500 };
  await withFixture({ kind: "pass", byTool: { check_manifest: { kind: "pass" }, evaluate_risk: { risk: judgeReply("pass") } } }, async (fixture, verifier) => {
    const decision = await decide({ base: topic(3), proposed: topic(3, { compression: "lz4" }), judgeConfig: on }, verifier);
    assert.equal(decision.word, "allow");
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/check-manifest", "/v1/evaluate-risk", "/v1/check-manifest"]);
    assert.equal(fixture.requests[2].body.manifest_yaml, topic(3));
    assert.equal(decision.rollback.status, "ready");
  });
  // An irreversible change makes no inverse call, judge or not.
  await withFixture({ kind: "pass", byTool: { check_manifest: { kind: "pass" }, evaluate_risk: { risk: judgeReply("pass") } } }, async (fixture, verifier) => {
    const decision = await decide({ judgeConfig: on }, verifier);
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/check-manifest", "/v1/evaluate-risk"]);
    assert.equal(decision.rollback.status, "withheld");
  });
});

test("an inverse manifest the verifier does not strictly pass keeps the forward word, and its rollback is quarantined with nothing shown", async () => {
  const base = topic(3, { note: "UNIQUE-BASE-4410" });
  const proposed = topic(3, { note: "UNIQUE-MANIFEST-7731" });
  const second = (script) => ({ sequence: [{ kind: "pass" }, script] });
  const opaque = VIOLATION("ksre:x/aaaaaaaaaaaaaaaaaaaaaaaa1bbbb", "ksre:violation-category/unsatisfiable-config");
  const cases = [
    ["a repair", second({ kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] }), "verifier-rejected", /^The verifier did not pass the rollback manifest\. Verifier verdict repair\..*verifier:rule\/invalid-manifest-field/],
    ["a block", second({ kind: "scripted", verdict: "block", claim: "cited", violations: [VIOLATION()] }), "verifier-rejected", /Verifier verdict block\./],
    ["an escalate", second({ kind: "scripted", verdict: "escalate", claim: "cited", violations: [VIOLATION()] }), "verifier-rejected", /Verifier verdict escalate\./],
    ["a pass with claim status unverified", second({ kind: "scripted", verdict: "pass", claim: "unverified", violations: [] }), "verifier-rejected", /^The verifier did not pass the rollback manifest\. Verifier verdict/],
    ["a pass with a violation", second({ kind: "scripted", verdict: "pass", claim: "cited", violations: [VIOLATION()] }), "verifier-rejected", /^The verifier did not pass the rollback manifest\. Verifier verdict/],
    ["a pass that grants write authority", second({ kind: "authority" }), "verifier-rejected", /^The verifier did not pass the rollback manifest\./],
    ["an opaque token in a rule", second({ kind: "scripted", verdict: "repair", claim: "cited", violations: [opaque] }), "verifier-rejected", /The verifier's codes and rules were withheld because they held a credential or an opaque token\./],
    // A reply that came back malformed was answered: malformed-reply is neither timeout nor unreachable.
    ["a malformed answer", second({ kind: "malformed" }), "verifier-rejected", /^The verifier did not pass the rollback manifest\.(?!.*The verifier was not reached\.)/],
    ["an answer naming the verifier-unreachable rule", second({ kind: "scripted", verdict: "repair", claim: "unverified", violations: [VIOLATION("verifier:rule/verifier-unreachable", "ksre:violation-category/verifier-failure")] }), "verifier-unreachable", /The verifier was not reached\.$/],
  ];
  for (const [label, script, word, pattern] of cases) {
    await withFixture(script, async (fixture, verifier) => {
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.word, "allow", label);
      assert.equal(decision.verified, true, label);
      assert.equal(fixture.requests.length, 2, label);
      const { rollback } = decision;
      assert.equal(rollback.status, "quarantined", label);
      assert.deepEqual([rollback.ready, rollback.irreversible, rollback.uncertain, rollback.quarantined], [false, false, false, true], label);
      if (word) assert.deepEqual(rollback.reasons, [word], label);
      else assert.equal(rollback.reasons.length, 1, label);
      assert.match(rollback.reason, pattern, label);
      assert.equal(rollback.reason.includes("aaaaaaaaaaaaaaaaaaaaaaaa1bbbb"), false, label);
      assert.deepEqual([rollback.manifest_yaml, rollback.diff], [null, null], label);
      assert.ok(rollback.verification, label);
      const text = preview(decision);
      assert.ok(text.includes(`\nRollback quarantined: ${rollback.reason} No rollback manifest is shown.\n`), label);
      assert.equal(text.includes("Rollback manifest ("), false, label);
      assert.equal(text.includes("aaaaaaaaaaaaaaaaaaaaaaaa1bbbb"), false, label);
      assert.equal(JSON.stringify(jsonOf(decision)).includes("aaaaaaaaaaaaaaaaaaaaaaaa1bbbb"), false, label);
      capture(`rollback quarantined: ${label}`, text);
    });
  }
  // A verifier that answers the forward check and is then not reached.
  let calls = 0;
  const fetchImpl = async (url, init) => {
    calls += 1;
    if (calls === 1) return replying(passEnvelope("check_manifest", "proposal"))(url, init);
    throw new Error("connect ECONNREFUSED 127.0.0.1:9");
  };
  const unreachable = await decide({ base, proposed }, { fetchImpl, baseUrl: "http://127.0.0.1:9", timeoutMs: 2000 });
  assert.equal(unreachable.word, "allow");
  assert.equal(calls, 2);
  assert.equal(unreachable.rollback.status, "quarantined");
  assert.deepEqual(unreachable.rollback.reasons, ["verifier-unreachable"]);
  assert.match(unreachable.rollback.reason, /The verifier was not reached\.$/);
  assert.equal(unreachable.rollback.manifest_yaml, null);
  // A verifier that answers the forward check and then never answers the inverse one.
  await withFixture({ sequence: [{ kind: "pass" }, { hang: true }] }, async (fixture) => {
    const decision = await decide({ base, proposed }, { baseUrl: fixture.url, timeoutMs: 200 });
    assert.equal(decision.word, "allow");
    assert.equal(fixture.requests.length, 2);
    assert.equal(decision.rollback.status, "quarantined");
    assert.deepEqual(decision.rollback.reasons, ["verifier-unreachable"]);
    assert.equal(decision.rollback.verification.failureMode, "timeout");
    assert.equal(decision.rollback.manifest_yaml, null);
  });
  // An ask from the judge stays ask when the inverse fails.
  const on = { enabled: true, url: "http://127.0.0.1:8081/v1", model: "demo-judge", timeoutMs: 500 };
  await withFixture({ sequence: [{ kind: "pass" }, { kind: "pass", risk: judgeReply("escalate") }, { kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] }] }, async (fixture, verifier) => {
    const decision = await decide({ base, proposed, judgeConfig: on }, verifier);
    assert.equal(decision.word, "ask");
    assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/check-manifest", "/v1/evaluate-risk", "/v1/check-manifest"]);
    assert.equal(decision.rollback.status, "quarantined");
    assert.deepEqual(decision.rollback.reasons, ["verifier-rejected"]);
  });
});

test("with a yes, --bundle writes rollback.yaml and rollback.diff only beside a ready rollback, all 0600, and proposal.json holds no manifest text", async () => {
  const base = topic(3, { note: "UNIQUE-BASE-4410" });
  const proposed = topic(3, { note: "UNIQUE-MANIFEST-7731" });
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const w = await workspace("bundle-rollback", { proposed, base });
    const result = await runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async () => true });
    assert.equal(result.exitCode, 0, result.stdout);
    assert.equal(result.decision.rollback.status, "ready");
    const folder = result.created.bundle.directory;
    assert.equal((await stat(folder)).mode & 0o777, 0o700);
    assert.deepEqual((await readdir(folder)).sort(), ["change.diff", "manifest.yaml", "proposal.json", "rollback.diff", "rollback.yaml"]);
    for (const name of await readdir(folder)) assert.equal((await stat(path.join(folder, name))).mode & 0o777, 0o600, name);
    assert.equal(await readFile(path.join(folder, "rollback.yaml"), "utf8"), base);
    assert.equal(await readFile(path.join(folder, "rollback.diff"), "utf8"), result.decision.rollback.diff);
    assert.equal(await readFile(path.join(folder, "manifest.yaml"), "utf8"), proposed);
    const raw = await readFile(path.join(folder, "proposal.json"), "utf8");
    const record = JSON.parse(raw);
    assert.equal(record.rollback.status, "ready");
    assert.equal(Object.hasOwn(record.rollback, "manifest_yaml"), false);
    assert.equal(Object.hasOwn(record.rollback, "diff"), false);
    for (const text of ["UNIQUE-MANIFEST-7731", "UNIQUE-BASE-4410", "retention.ms", "@@ ", "--- a/"]) assert.equal(raw.includes(text), false, `proposal.json holds ${text}`);
    assert.match(record.post_check.command, POST_CHECK_COMMAND);
    assert.equal(record.post_check.observed, false);
    capture("bundle rollback ready", result.stdout);
  });
  // A withheld and a quarantined rollback: the three forward files and nothing else.
  const cases = [
    ["withheld", { kind: "pass" }, topic(3, { note: "UNIQUE-BASE-4410" }), topic(6, { note: "UNIQUE-MANIFEST-7731" })],
    ["quarantined", { sequence: [{ kind: "pass" }, { kind: "scripted", verdict: "repair", claim: "cited", violations: [VIOLATION()] }] }, base, proposed],
  ];
  for (const [status, script, caseBase, caseProposed] of cases) {
    await withFixture(script, async (fixture, verifier) => {
      const w = await workspace(`bundle-rollback-${status}`, { proposed: caseProposed, base: caseBase });
      const result = await runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async () => true });
      assert.equal(result.exitCode, 0, result.stdout);
      assert.equal(result.decision.rollback.status, status);
      assert.deepEqual((await readdir(result.created.bundle.directory)).sort(), ["change.diff", "manifest.yaml", "proposal.json"], status);
      const record = JSON.parse(await readFile(path.join(result.created.bundle.directory, "proposal.json"), "utf8"));
      assert.equal(record.rollback.status, status);
      assert.equal(JSON.stringify(record).includes("UNIQUE-BASE-4410"), false);
    });
  }
});

test("a --repo run binds the rollback to HEAD, offers it ready for a reversible change, and still commits only the forward change", async () => {
  const proposed = topic(3, { compression: "lz4" });
  const run = await repoRun("repo-rollback", { workspaceOptions: { proposed } });
  assert.equal(run.result.exitCode, 0, run.result.stdout);
  assert.deepEqual(run.fixture.requests.map((item) => item.body.manifest_yaml), [proposed, topic(3)]);
  const head = (await gitText(run.clone, ["rev-parse", "HEAD"], { env: run.gitSettings })).trim();
  const { rollback } = run.result.decision;
  assert.equal(rollback.status, "ready", rollback.reason);
  assert.equal(rollback.repo_head, head);
  assert.equal(rollback.base_sha256, sha(topic(3)));
  assert.equal(rollback.manifest_yaml, topic(3));
  const commit = run.result.created.branch.commit;
  assert.equal(await gitText(run.clone, ["show", `${commit}:${PATH_IN_REPO}`], { env: run.gitSettings }), proposed);
  assert.equal((await gitText(run.clone, ["diff-tree", "--no-commit-id", "--name-only", "-r", commit], { env: run.gitSettings })).trim(), PATH_IN_REPO);
  // The rollback diff applies to the committed file and gives back the file at HEAD.
  const forward = await makeRepo(run.gitSettings, { [PATH_IN_REPO]: proposed });
  await git(forward, ["apply", "--check"], { env: run.gitSettings, input: rollback.diff });
  await git(forward, ["apply"], { env: run.gitSettings, input: rollback.diff });
  assert.equal(await readFile(path.join(forward, PATH_IN_REPO), "utf8"), topic(3));
  capture("branch rollback ready", run.result.stdout);
});

test("repo_head is a SHA-1 or SHA-256 commit name, and anything else is null", async () => {
  assert.equal(repoHeadOf("a".repeat(40)), "a".repeat(40));
  assert.equal(repoHeadOf("0".repeat(64)), "0".repeat(64));
  for (const bad of ["A".repeat(40), "a".repeat(41), "a".repeat(63), "a".repeat(39), "g".repeat(40), `${"a".repeat(40)}\n`, "", null, undefined, 40, ["a".repeat(40)]]) {
    assert.equal(repoHeadOf(bad), null, String(bad));
  }
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const given = await decide({ base: topic(3), proposed: topic(3, { retention: "1" }), repoHead: "b".repeat(40) }, verifier);
    assert.equal(given.rollback.repo_head, "b".repeat(40));
    const wrong = await decide({ base: topic(3), proposed: topic(3, { retention: "1" }), repoHead: "not-a-commit" }, verifier);
    assert.equal(wrong.rollback.repo_head, null);
  });
});

test("the drift instruction names no transport word and no live command", () => {
  assert.equal(NOT_IN_RECHECK.test(DRIFT_RECHECK), false);
  assert.match(DRIFT_RECHECK, /proposed_sha256/);
  // The contract wording of issue #98, word for word.
  assert.equal(DRIFT_RECHECK, "Recheck GitOps HEAD and live cluster state against proposed_sha256 before applying rollback; do not apply if the file or live resource drifted after sync.");
  // The check itself finds each word it is for.
  for (const word of ["push", "fetch", "pull", "remote", "ls-remote", "kubectl get", "oc get", "helm upgrade", "kafka-topics"]) assert.equal(NOT_IN_RECHECK.test(`Then ${word} it.`), true, word);
  assert.equal(NOT_IN_RECHECK.test("Open a pull request."), false);
});

test("the strict parser keeps its scrubber check by default, and the proposal skips it only behind three guards of its own", async () => {
  // (iii) With no options the parser refuses any text the scrubber changes, as before.
  // The scrubber reads the line after a KafkaUser's authorization key as a header value.
  assert.equal(parseStrictYamlDocs(kafkaUser()), null);
  assert.equal(parseStrictYamlDocs(kafka({ authorization: true })), null);
  assert.equal(parseStrictYamlDocs("note: Bearer abcdefghijklmnopqrstuvwxyz0123456789\n"), null);
  assert.equal(parseStrictYamlDocs(kafkaUser(), { requireScrubbed: true }), null);
  // (i) A KafkaUser with ACLs and quotas, and a Kafka with spec.kafka.authorization, pass all three guards.
  for (const text of [kafkaUser(), kafkaUser({ producerRate: "1048576" }), kafka({ authorization: true })]) {
    const docs = screenedYamlDocs(text);
    assert.ok(Array.isArray(docs), text);
    assert.equal(docs.length, 1);
  }
  assert.equal(screenedYamlDocs(kafkaUser())[0].get("spec").get("authorization").get("type"), "simple");
  // (ii) Each of these is refused by one guard or another.
  const user = kafkaUser();
  const refused = {
    "a value on the authorization line": user.replace("  authorization:\n    type: simple\n", "  authorization: Bearer abcdefghijklmnopqrstuvwxyz0123456789\n"),
    "a plain value on the authorization line": user.replace("  authorization:\n    type: simple\n", "  authorization: abcdefghijklmnopqrstuvwxyz0123456789\n"),
    "a comment secret on the authorization line": user.replace("  authorization:\n", "  authorization: # Bearer abcdefghijklmnopqrstuvwxyz0123456789\n"),
    "a standalone AKIA key": user.replace("  labels:\n", "  annotations:\n    demo.example/key: AKIAIOSFODNN7EXAMPLE\n  labels:\n"),
    "a standalone ghp_ token": user.replace("  labels:\n", `  annotations:\n    demo.example/key: ghp_${"a1B2".repeat(9)}\n  labels:\n`),
    "a standalone sk- token": user.replace("  labels:\n", `  annotations:\n    demo.example/key: sk-${"a1B2c3D4".repeat(5)}\n  labels:\n`),
    "a password pair over two lines": user.replace("  authorization:\n", "  password:\n    hunter2hunter2hunter2\n  authorization:\n"),
    "an authorization that is a list": user.replace("  authorization:\n    type: simple\n    acls:\n", "  authorization:\n    - type: simple\n  acls:\n"),
    "an authorization with no value": user.replace("  authorization:\n    type: simple\n    acls:\n", "  authorization:\n  acls:\n"),
    "a nested Secret kind": user.replace("  authorization:\n", "  template:\n    kind: Secret\n  authorization:\n"),
    "a quoted nested Secret kind": user.replace("  authorization:\n", "  template:\n    \"kind\": \"Secret\"\n  authorization:\n"),
  };
  for (const [label, text] of Object.entries(refused)) {
    assert.notEqual(text, user, `${label}: the case did not change the text`);
    assert.equal(screenedYamlDocs(text), null, label);
    // Through the decision: refused before anything is sent, or the rollback is withheld as unreadable. Never ready.
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ base: text, proposed: kafkaUser({ operation: "Write" }) }, verifier);
      if (decision.verified) {
        assert.equal(decision.rollback.status, "withheld", label);
        assert.deepEqual(decision.rollback.reasons, ["unparseable-or-ambiguous-base"], label);
        assert.equal(decision.rollback.uncertain, true, label);
        assert.equal(fixture.requests.length, 1, label);
      } else {
        assert.equal(decision.rollback, null, label);
        assert.equal(fixture.requests.length, 0, label);
      }
    });
  }
  // Guard (a) on its own: a Secret kind in a comment or in a string value is no Secret to the tree, and the
  // neutralized text is scrubber-clean, yet the screen refuses it.
  const aloneByGuardA = {
    "a Secret kind in a comment": user.replace("  authorization:\n", "  # kind: Secret\n  authorization:\n"),
    "a Secret kind in a string value": user.replace("  labels:\n", "  annotations:\n    demo.example/note: \"kind: Secret\"\n  labels:\n"),
  };
  for (const [label, text] of Object.entries(aloneByGuardA)) {
    assert.notEqual(text, user, `${label}: the case did not change the text`);
    const neutral = text.replace(/^([ \t]*)authorization([ \t]*:[ \t]*(?:#[^\n]*)?)$/gim, "$1strimzi_authz$2");
    assert.equal(scrubText(neutral), neutral, `${label}: guard (b) alone would pass it`);
    const docs = parseStrictYamlDocs(text, { requireScrubbed: false });
    assert.ok(Array.isArray(docs), `${label}: the strict parser reads it`);
    assert.equal(astHasSecret(docs), false, `${label}: guard (c) alone would pass it`);
    assert.equal(screenedYamlDocs(text), null, label);
  }
  // A credential in a KafkaUser is still refused at the proposal's own screen, before any parse or request.
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({ base: kafkaUser(), proposed: `${kafkaUser({ operation: "Write" })}# password: hunter2\n` }, verifier);
    assert.equal(decision.word, "block");
    assert.equal(decision.stage, "credential");
    assert.equal(fixture.requests.length, 0);
    assert.equal(decision.rollback, null);
  });
});

test("Kubernetes quantities are read exactly in millibytes, and anything uncertain is null", () => {
  const order = (left, right) => {
    const a = quantityMillibytes(left);
    const b = quantityMillibytes(right);
    const x = a.num * b.den;
    const y = b.num * a.den;
    return x === y ? 0 : (x < y ? -1 : 1);
  };
  assert.equal(order("1024Gi", "1Ti"), 0);
  assert.equal(order("1000M", "1G"), 0);
  assert.equal(order("1.5Gi", "1536Mi"), 0);
  assert.equal(order("500Gi", "1Ti"), -1);
  assert.equal(order("512Mi", "1Gi"), -1);
  assert.equal(order("100G", "100Gi"), -1);
  assert.equal(order("1Ti", "1000Gi"), 1);
  assert.equal(order("1", "1000m"), 0);
  assert.equal(order("1k", "1Ki"), -1);
  assert.deepEqual(quantityMillibytes("1Gi"), { num: 1000n * 1024n ** 3n, den: 1n });
  for (const bad of ["", "100GB", "1e3", "-1Gi", "+1Gi", "1.Gi", ".5Gi", "1 Gi", "0x10", "Gi", "1Ki ", 100, null, undefined]) {
    assert.equal(quantityMillibytes(bad), null, String(bad));
  }
  // "E" alone is the exa suffix, not an exponent.
  assert.deepEqual(quantityMillibytes("1E"), { num: 10n ** 21n, den: 1n });
});

test("a verified proposal names one read-only diagnose post-check for the resource the change touches, which diagnose itself accepts", async () => {
  const longName = "t".repeat(190);
  const cases = [
    ["a KafkaTopic", topic(3), topic(3, { compression: "lz4" }), URP, [CFS, ISR], { topic: "events" }],
    ["a KafkaTopic with an irreversible change", topic(3), topic(6), URP, [CFS, ISR], { topic: "events" }],
    ["two KafkaTopics", `${topic(3)}---\n${topic(3, { name: "orders" })}`, `${topic(3, { compression: "lz4" })}---\n${topic(3, { name: "orders", compression: "lz4" })}`, URP, [CFS, ISR], {}],
    ["a topic name too long for the command", topic(3, { name: longName }), topic(3, { name: longName, compression: "lz4" }), URP, [CFS, ISR], {}],
    ["a KafkaUser", kafkaUser(), kafkaUser({ operation: "Write" }), HANDSHAKE, [TLS_COLLECTOR], {}],
    ["a Kafka TLS listener change", kafka({ tls: "false" }), kafka({ tls: "true" }), HANDSHAKE, [TLS_COLLECTOR], {}],
    ["a Kafka clientsCa change", kafka(), kafka({ clusterCa: "  clientsCa:\n    validityDays: 365\n" }), HANDSHAKE, [TLS_COLLECTOR], {}],
    ["a new Kafka with a TLS listener", null, kafka(), HANDSHAKE, [TLS_COLLECTOR], {}],
    ["a new Kafka with no TLS part", null, kafka({ tls: "false" }), CRASHLOOP, [STORAGE, BROKER], {}],
    ["a Kafka TLS change read from the diff when the base cannot be parsed", anchored(kafka({ tls: "true" })), anchored(kafka({ tls: "false" })), HANDSHAKE, [TLS_COLLECTOR], {}],
    ["a Kafka comment that names tls, read from the diff", anchored(kafka()), `${anchored(kafka())}# tls: rotate later\n`, CRASHLOOP, [STORAGE, BROKER], {}],
    ["a Kafka replica change", kafka(), kafka({ replicas: "5" }), CRASHLOOP, [STORAGE, BROKER], {}],
    ["a Kafka config change", kafka(), kafka({ ioThreads: "8" }), CRASHLOOP, [STORAGE, BROKER], {}],
    ["a deleted KafkaTopic: no --topic for a topic that is gone", `${topic(3)}---\n${topic(3, { name: "orders" })}`, topic(3), URP, [CFS, ISR], {}],
    ["a new KafkaTopic beside an unchanged one", topic(3), `${topic(3)}---\n${topic(3, { name: "orders" })}`, URP, [CFS, ISR], { topic: "orders" }],
    ["a comment-only edit, read from the raw text of its document", `${topic(3)}---\n${pool()}`, `${topic(3)}---\n${pool()}# resize later\n`, CRASHLOOP, [STORAGE, BROKER], {}],
    ["a KafkaNodePool", pool(), pool({ cpu: "4" }), CRASHLOOP, [STORAGE, BROKER], {}],
    ["a KafkaConnect", connect(), connect({ replicas: "2" }), CRASHLOOP, [STORAGE, BROKER], {}],
    ["an Application", application(), application("  syncPolicy:\n    automated: {}\n"), CRASHLOOP, [STORAGE, BROKER], {}],
  ];
  for (const [label, base, proposed, symptom, collectors, parameters] of cases) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.verified, true, `${label}: ${decision.reason}`);
      const check = decision.postCheck;
      const command = `kafka-sre diagnose --cluster demo --symptom ${symptom}${parameters.topic ? ` --topic ${parameters.topic}` : ""}`;
      assert.equal(check.command, command, label);
      assert.match(check.command, POST_CHECK_COMMAND, label);
      assert.ok(check.command.length <= 200, label);
      // A base that cannot be parsed hides what the change dropped, so its coverage is partial (round 3, fix 2).
      const unparsed = typeof base === "string" && base.includes("&v ");
      const coverage = unparsed
        ? { coverage: "partial", complete: false, coverage_reasons: ["unparsed-base"] }
        : { coverage: "complete", complete: true, coverage_reasons: [] };
      assert.deepEqual({ ...check, targets: undefined, changed_targets: undefined }, {
        command, cluster: "demo", namespace: label === "an Application" ? "argocd" : "kafka", targets: undefined, symptom, collectors, parameters,
        checks: [{ command, symptom, collectors, parameters }], commands: [command], changed_targets: undefined,
        ...coverage, uncovered_namespaces: [], observed: false, observed_collectors: [],
      }, label);
      assert.equal(preview(decision).includes("\nPost-check coverage: partial (unparsed-base). The checks above do not cover the whole change.\n"), unparsed, label);
      // The same targets as the rollback, in identity order rather than document order.
      const asSet = (list) => list.map((item) => JSON.stringify(item)).sort();
      assert.deepEqual(asSet(check.targets), asSet(decision.rollback.targets), label);
      // Only what changed: the unchanged topic beside a new one, or the topic a comment did not touch, is not named.
      const changedNames = check.changed_targets.map((item) => item.name);
      if (label.startsWith("a new KafkaTopic")) assert.deepEqual(changedNames, ["orders"], label);
      else if (label.startsWith("a deleted KafkaTopic")) assert.deepEqual(check.changed_targets.map((item) => [item.name, item.deleted]), [["orders", true]], label);
      else if (label.startsWith("a comment-only edit")) assert.deepEqual(changedNames, ["brokers"], label);
      else assert.deepEqual(check.changed_targets, decision.rollback.targets.map((item) => ({ ...item, deleted: false })), label);
      // diagnose's own flag check reads the command back, as the CLI would.
      const words = check.command.split(" ");
      assert.deepEqual(words.slice(0, 2), ["kafka-sre", "diagnose"]);
      const flags = {};
      for (let index = 2; index < words.length; index += 2) flags[words[index].slice(2)] = words[index + 1];
      const parsed = diagnoseArgs(flags, []);
      assert.deepEqual([parsed.cluster, parsed.selector, parsed.value, parsed.dryRun, parsed.json], ["demo", "symptom", symptom, false, false], label);
      assert.deepEqual(parsed.parameters, parameters, label);
      assert.ok(preview(decision).includes(`\nPost-check (not yet observed): ${command}\n`), label);
      assert.deepEqual(jsonOf(decision).post_check, JSON.parse(JSON.stringify(check)), label);
      capture(`post-check: ${label}`, preview(decision));
    });
  }
});

// Every JSON line under a folder, parsed, with the file it came from.
async function jsonLines(dir) {
  const rows = [];
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return rows;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) rows.push(...await jsonLines(full));
    else if (entry.name.endsWith(".jsonl")) {
      for (const line of (await readFile(full, "utf8")).split("\n").filter(Boolean)) rows.push({ file: full, row: JSON.parse(line) });
    }
  }
  return rows;
}

async function fileNames(dir) {
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return [];
  }
  const names = [];
  for (const entry of entries) {
    names.push(entry.name);
    if (entry.isDirectory()) names.push(...await fileNames(path.join(dir, entry.name)));
  }
  return names;
}

test("propose records post_check_ref in memory/actions, recall finds it, and it earns no observed evidence until diagnose runs", async () => {
  // A cited runbook whose precondition is the ISR read the post-check would make.
  const cited = lookupRecord({
    id: "overlay:runbooks/isr-shrink.md#1", provenance: "org-overlay", kind: "runbook", component: "kafka", version: "4.3.2",
    conditions: ["ISR shrinks on one broker only"], required_collectors: [ISR], title: "ISR shrink", text: "Check the in-sync replicas.",
    source: { path: "runbooks/isr-shrink.md", lines: [36, 43], upstream: [] },
  });
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([CFS, ISR]), lookup_kb: { kind: "pass", details: lookupDetails([cited]) } } });
  try {
    const emptyBin = keep(await temp("postcheck-bin"));
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000", PATH: emptyBin };
    const w = await cliWorkspace("postcheck", { base: topic(3), proposed: topic(3, { compression: "lz4" }) });
    // recall indexes only memory under the folder it runs in, so the memory is the workspace's own.
    const memory = path.join(w.dir, "memory");
    const own = ["--memory", memory, "--lock", path.join(w.dir, "loop.lock")];
    const result = await runCli(["propose", ...argvOf(w.flags({ json: true })), ...own], { env });
    assert.equal(result.code, 0, result.stderr);
    const parsed = JSON.parse(result.stdout);
    assert.equal(parsed.rollback.status, "ready");
    const command = parsed.post_check.command;
    assert.equal(command, `kafka-sre diagnose --cluster demo --symptom ${URP} --topic events`);
    // A refused proposal leaves a row with no post-check.
    const refused = await runCli(["propose", ...argvOf(w.flags({ cluster: "plain" })), ...own], { env });
    assert.equal(refused.code, 1);
    const rows = (await jsonLines(path.join(memory, "actions"))).map((item) => item.row);
    const proposals = rows.filter((row) => row.kind === "propose");
    assert.equal(proposals.length, 2);
    assert.match(path.relative(memory, (await jsonLines(path.join(memory, "actions")))[0].file), /^actions\/\d{4}-\d{2}\/log\.jsonl$/);
    assert.equal(proposals[0].post_check_ref, command);
    assert.equal(proposals[0].outcome, "proposed");
    assert.equal(proposals[0].ref, parsed.proposal);
    assert.equal(proposals[0].environment, "demo");
    assert.equal(Object.hasOwn(proposals[1], "post_check_ref"), false);
    assert.equal(proposals[1].outcome, "blocked");
    // Zero observed credit: no row says observed, no trace counts the plan as a check, and no diagnose receipt was written.
    const everything = await jsonLines(memory);
    for (const { row } of everything) {
      assert.notEqual(row.outcome, "observed");
      if (Array.isArray(row.verified_checks)) assert.deepEqual(row.verified_checks, [], JSON.stringify(row));
      assert.equal(JSON.stringify(row.observed_collectors ?? []), "[]");
    }
    assert.equal((await fileNames(memory)).some((name) => /diagnose|receipt/i.test(name)), false);
    assert.equal((await fileNames(w.outbox)).some((name) => /diagnose|receipt/i.test(name)), false);
    assert.equal(fixture.requests.some((item) => item.url === "/v1/plan-diagnostics"), false, "nothing planned a diagnose run");
    // memory recall finds the reference, as a hypothesis from memory.
    const recall = spawnSync(process.execPath, [path.join(repoRoot, "src", "cli.mjs"), "memory", "recall", "--env", "demo", "--json", ...own, "diagnose"], {
      cwd: w.dir, encoding: "utf8", env,
    });
    assert.equal(recall.status, 0, recall.stderr);
    const hits = JSON.parse(recall.stdout);
    const hit = hits.find((item) => String(item.snippet).includes(command));
    assert.ok(hit, recall.stdout);
    assert.equal(hit.type, "action");
    assert.equal(hit.environment, "demo");
    assert.match(hit.source, /^memory\/actions\/\d{4}-\d{2}\/log\.jsonl$/);
    // The hit is tagged as memory, which stays a hypothesis until a live read.
    assert.match(hit.tag, /^\[Memory, \d{4}-\d{2}-\d{2}, demo, action, memory\/actions\/\d{4}-\d{2}\/log\.jsonl\]$/);

    // options reads the same memory and still counts nothing as observed.
    const optionsFile = path.join(w.dir, "options.json");
    await writeFile(optionsFile, JSON.stringify({
      question: "Is the topic healthy after the sync?",
      requiredCollectors: [CFS, ISR],
      options: [{ label: "Read the topic", command: "kubectl --context demo-ctx -n kafka get kafkatopics -o json", observes: [ISR] }],
    }));
    const evalFile = path.join(w.dir, "eval.json");
    await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic", timeoutMs: 1500 }));
    const options = await runCli(["options", "--cluster", "demo", "--config", w.config, "--file", optionsFile, "--option-eval-config", evalFile, "--no-llm", "--json", "--memory", memory], { env });
    assert.equal(options.code, 0, options.stderr);
    const scored = JSON.parse(options.stdout);
    assert.deepEqual(scored.observed_collectors, []);

    // triage --cite with the same memory: the cited answer still abstains for want of a live read.
    const outbox = keep(await temp("postcheck-outbox"));
    const triage = await runCli(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--cite", "--max-retries", "0", "--outbox", outbox, "--audit", path.join(outbox, "audit"), ...own], { env });
    assert.equal(triage.code, 0, triage.stderr);
    assert.match(triage.stdout, new RegExp(`Insufficient live evidence — run ${ISR} first`));
    assert.equal(triage.stdout.includes(command), false, "the planned post-check is not cited as evidence");
  } finally {
    await fixture.close();
  }
});

// ---- round 2: retention withholds the rollback, through the bundle too

test("a valid retention-only change, in either direction or to an unknown default, is withheld: one verifier call, no rollback files", async () => {
  const cases = [
    ["a retention.ms shrink", topic(3), topic(3, { retention: "3600000" }), ["retention-shrink"], false],
    ["a retention.ms lengthening", topic(3), topic(3, { retention: "172800000" }), ["retention-expansion-inverse-shrink"], false],
    ["a retention.bytes shrink above 2^32", topic(3, { retentionBytes: "10737418240" }), topic(3, { retentionBytes: "5368709120" }), ["retention-shrink"], false],
    ["a retention.bytes lengthening above 2^32", topic(3, { retentionBytes: "5368709120" }), topic(3, { retentionBytes: "10737418240" }), ["retention-expansion-inverse-shrink"], false],
    ["an unlimited retention.ms made finite", topic(3, { retention: "-1" }), topic(3), ["retention-shrink"], false],
    ["a finite retention.ms made unlimited", topic(3), topic(3, { retention: "-1" }), ["retention-expansion-inverse-shrink"], false],
    ["a retention.ms added where the broker default applied", topic(3, { retention: null, compression: "lz4" }), topic(3, { compression: "lz4" }), ["uncertain-retention"], true],
    ["a retention.ms removed", topic(3, { compression: "lz4" }), topic(3, { retention: null, compression: "lz4" }), ["uncertain-retention"], true],
    ["a malformed retention.ms", topic(3), topic(3, { retention: "7d" }), ["uncertain-retention"], true],
    ["a Kafka log.retention.ms shrink", kafka(), kafka({ retention: "86400000" }), ["retention-shrink"], false],
    ["a Kafka log.retention.hours added", kafka(), kafka({ extraConfig: "      log.retention.hours: 168\n" }), ["uncertain-retention"], true],
  ];
  for (const [label, base, proposed, reasons, uncertain] of cases) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const w = await workspace(`bundle-retention-${reasons[0]}`, { proposed, base });
      const result = await runProposal(w.args({ bundle: true }), { now: NOW, env: {}, verifier, confirm: async () => true });
      assert.equal(result.exitCode, 0, `${label}: ${result.stdout}`);
      assert.match(result.stdout, /^ask: /, label);
      assert.equal(result.decision.word, "allow", label);
      // The forward manifest only: no inverse check_manifest.
      assert.deepEqual(fixture.requests.map((item) => item.url), ["/v1/check-manifest"], label);
      assert.equal(fixture.requests[0].body.manifest_yaml, proposed, label);
      const { rollback } = result.decision;
      assert.equal(rollback.status, "withheld", label);
      assert.equal(rollback.irreversible, true, label);
      assert.equal(rollback.uncertain, uncertain, label);
      assert.deepEqual(rollback.reasons, reasons, label);
      assert.deepEqual([rollback.manifest_yaml, rollback.diff, rollback.verification], [null, null, null], label);
      assert.ok(result.stdout.includes(`\nRollback warning (irreversible): ${rollback.reason}\n`), label);
      assert.deepEqual((await readdir(result.created.bundle.directory)).sort(), ["change.diff", "manifest.yaml", "proposal.json"], label);
      const record = JSON.parse(await readFile(path.join(result.created.bundle.directory, "proposal.json"), "utf8"));
      assert.equal(record.rollback.status, "withheld", label);
      assert.deepEqual(record.rollback.reasons, reasons, label);
      capture(`bundle retention withheld: ${label}`, result.stdout);
    });
  }
});

test("retention values are read as Kafka retention integers with BigInt, and -1 is longer than any finite value", () => {
  assert.equal(retentionValue("-1"), UNLIMITED_RETENTION);
  assert.equal(retentionValue("0"), 0n);
  assert.equal(retentionValue("9007199254740993"), 9007199254740993n);
  assert.equal(retentionValue("9".repeat(30)), BigInt("9".repeat(30)));
  for (const bad of ["-2", "-0", "", "7d", "1.5", "1e3", "086400000", " 1", "1 ", "+1", "9".repeat(31), 86400000, null, undefined, ["1"]]) {
    assert.equal(retentionValue(bad), null, String(bad));
  }
});

// ---- round 2: the post-check follows what changed, in any document order

const TLS_OFF = kafka({ tls: "false" });
const TLS_ON = kafka();
// The same documents in both orders: [label, base, proposed].
const bothOrders = (label, [baseA, baseB], [proposedA, proposedB]) => [
  [`${label}, in file order`, `${baseA}---\n${baseB}`, `${proposedA}---\n${proposedB}`],
  [`${label}, in reverse order`, `${baseB}---\n${baseA}`, `${proposedB}---\n${proposedA}`],
];

async function postCheckOfBoth(label, pairs) {
  const out = [];
  for (const [name, base, proposed] of pairs) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.verified, true, `${name}: ${decision.reason}`);
      out.push({ name, decision, json: jsonOf(decision), text: preview(decision) });
      capture(`post-check order: ${name}`, preview(decision));
      capture(`json post-check order: ${name}`, JSON.stringify(jsonOf(decision)), true);
    });
  }
  // The document order changes nothing in the post-check, the JSON included.
  assert.deepEqual(out[0].json.post_check, out[1].json.post_check, `${label}: the two orders differ`);
  return out;
}

test("an unchanged KafkaTopic beside a Kafka whose TLS listener changed gives the TLS check, in either document order", async () => {
  const runs = await postCheckOfBoth("TLS", bothOrders("an unchanged topic and a TLS listener change", [topic(3), TLS_OFF], [topic(3), TLS_ON]));
  for (const { name, decision, text } of runs) {
    const check = decision.postCheck;
    assert.equal(check.symptom, HANDSHAKE, name);
    assert.equal(check.command, `kafka-sre diagnose --cluster demo --symptom ${HANDSHAKE}`, name);
    assert.deepEqual(check.commands, [check.command], name);
    assert.deepEqual(check.collectors, [TLS_COLLECTOR], name);
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons, check.uncovered_namespaces], [true, "complete", [], []], name);
    assert.deepEqual(check.changed_targets, [{ cluster: "demo", namespace: "kafka", api_version: "kafka.strimzi.io/v1", kind: "Kafka", name: "demo", deleted: false }], name);
    assert.deepEqual([check.observed, check.observed_collectors], [false, []], name);
    assert.deepEqual(postCheckLinesOf(text), [`Post-check (not yet observed): ${check.command}`], name);
    assert.equal(text.includes("Post-check coverage"), false, name);
  }
});

test("two KafkaTopics where only orders changed name --topic orders, in either document order", async () => {
  const runs = await postCheckOfBoth("orders", bothOrders("an unchanged events and a changed orders", [topic(3), topic(3, { name: "orders" })], [topic(3), topic(3, { name: "orders", compression: "lz4" })]));
  for (const { name, decision } of runs) {
    const check = decision.postCheck;
    assert.equal(check.command, `kafka-sre diagnose --cluster demo --symptom ${URP} --topic orders`, name);
    assert.deepEqual(check.parameters, { topic: "orders" }, name);
    assert.equal(check.complete, true, name);
    assert.deepEqual(check.changed_targets.map((item) => item.name), ["orders"], name);
  }
});

test("a change that spans a topic and a TLS listener lists both checks in a fixed order and says the coverage is partial, in either document order", async () => {
  const runs = await postCheckOfBoth("multi-symptom", bothOrders("a topic and a TLS listener change", [topic(3), TLS_OFF], [topic(3, { compression: "lz4" }), TLS_ON]));
  const tlsCommand = `kafka-sre diagnose --cluster demo --symptom ${HANDSHAKE}`;
  const topicCommand = `kafka-sre diagnose --cluster demo --symptom ${URP} --topic events`;
  for (const { name, decision, text, json } of runs) {
    const check = decision.postCheck;
    assert.deepEqual(check.commands, [tlsCommand, topicCommand], name);
    assert.deepEqual(check.checks.map((item) => [item.symptom, item.parameters]), [[HANDSHAKE, {}], [URP, { topic: "events" }]], name);
    assert.equal(check.command, tlsCommand, name);
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons], [false, "partial", ["multi-symptom"]], name);
    assert.deepEqual(check.changed_targets.map((item) => item.kind), ["Kafka", "KafkaTopic"], name);
    assert.deepEqual(postCheckLinesOf(text), [`Post-check (not yet observed): ${tlsCommand}`, `Post-check (not yet observed): ${topicCommand}`], name);
    assert.ok(text.includes(`\nPost-check (not yet observed): ${tlsCommand}\nPost-check (not yet observed): ${topicCommand}\nPost-check coverage: partial (multi-symptom). The checks above do not cover the whole change.\nRun it after the GitOps controller syncs.`), name);
    assert.deepEqual(json.post_check.commands, [tlsCommand, topicCommand], name);
  }
});

test("a change outside the environment's namespace, or across two namespaces, says which namespace the checks do not cover, in either document order", async () => {
  const other = (options = {}) => topic(3, { name: "orders", namespace: "other-ns", ...options });
  const mismatch = await postCheckOfBoth("namespace-mismatch", bothOrders("an unchanged topic in kafka and a changed one in other-ns", [topic(3), other()], [topic(3), other({ compression: "lz4" })]));
  for (const { name, decision, text } of mismatch) {
    const check = decision.postCheck;
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons, check.uncovered_namespaces], [false, "partial", ["namespace-mismatch"], ["other-ns"]], name);
    assert.deepEqual(check.parameters, { topic: "orders" }, name);
    assert.deepEqual(check.changed_targets.map((item) => [item.namespace, item.name]), [["other-ns", "orders"]], name);
    assert.ok(text.includes("\nPost-check coverage: partial (namespace-mismatch). The checks above do not cover the whole change.\n"), name);
  }
  const across = await postCheckOfBoth("multi-namespace", bothOrders("changed topics in kafka and in other-ns", [topic(3), other()], [topic(3, { compression: "lz4" }), other({ compression: "lz4" })]));
  for (const { name, decision, text } of across) {
    const check = decision.postCheck;
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons, check.uncovered_namespaces], [false, "partial", ["multi-namespace", "namespace-mismatch"], ["other-ns"]], name);
    // Two topics changed, so no --topic: inspect-isr-status reads every topic.
    assert.equal(check.command, `kafka-sre diagnose --cluster demo --symptom ${URP}`, name);
    assert.deepEqual(check.parameters, {}, name);
    assert.ok(text.includes("\nPost-check coverage: partial (multi-namespace, namespace-mismatch). The checks above do not cover the whole change.\n"), name);
  }
  // An Application lives in argocd and deploys into kafka: its workload namespace is the environment's.
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({ base: application(), proposed: application("  syncPolicy:\n    automated: {}\n") }, verifier);
    assert.deepEqual([decision.postCheck.complete, decision.postCheck.uncovered_namespaces], [true, []]);
  });
  // A base that is not read as a tree, in a file of more than one document: only raw text says what changed.
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({ base: `${topic(3)}---\n${anchored(kafka())}`, proposed: `${topic(3, { compression: "lz4" })}---\n${anchored(kafka())}` }, verifier);
    const check = decision.postCheck;
    assert.equal(decision.rollback.status, "withheld");
    assert.deepEqual(check.changed_targets.map((item) => item.kind), ["KafkaTopic"]);
    assert.deepEqual([check.complete, check.coverage_reasons], [false, ["unparsed-base"]]);
    capture("post-check unparsed base", preview(decision));
  });
});

test("--topic carries metadata.name only when spec.topicName is absent or the same, because inspect-isr-status selects by metadata.name", async () => {
  const cases = [
    // [label, topic options, the --topic value or null]
    ["spec.topicName the same as metadata.name", {}, "events"],
    ["spec.topicName absent", { topicName: null }, "events"],
    ["spec.topicName that differs from metadata.name", { topicName: "events-v2" }, null],
    ["spec.topicName that is not a safe topic name", { topicName: "events/v2" }, null],
  ];
  for (const [label, options, expected] of cases) {
    await withFixture({ kind: "pass" }, async (fixture, verifier) => {
      const base = topic(3, options);
      const proposed = topic(3, { ...options, compression: "lz4" });
      if (options.topicName === null) assert.equal(proposed.includes("topicName"), false, label);
      const decision = await decide({ base, proposed }, verifier);
      assert.equal(decision.verified, true, `${label}: ${decision.reason}`);
      const check = decision.postCheck;
      const command = `kafka-sre diagnose --cluster demo --symptom ${URP}${expected ? ` --topic ${expected}` : ""}`;
      assert.equal(check.command, command, label);
      assert.deepEqual(check.parameters, expected ? { topic: expected } : {}, label);
      assert.deepEqual(check.changed_targets.map((item) => item.name), ["events"], label);
      // Never the other name: a renamed topic is read with every other topic, not looked up by a name it does not have.
      if (options.topicName) assert.equal(check.command.includes(options.topicName), false, label);
      capture(`post-check topic name: ${label}`, preview(decision));
    });
  }
});

test("a workload namespace that is not a safe namespace name is never listed, and the coverage is partial", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const unsafe = application().replace("    namespace: kafka\n", "    namespace: Kafka_NS\n");
    assert.notEqual(unsafe, application());
    const decision = await decide({ base: unsafe, proposed: `${unsafe}  syncPolicy:\n    automated: {}\n` }, verifier);
    assert.equal(decision.verified, true, decision.reason);
    const check = decision.postCheck;
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons, check.uncovered_namespaces], [false, "partial", ["namespace-mismatch"], []]);
    const json = jsonOf(decision);
    assert.equal(JSON.stringify(json.post_check).includes("Kafka_NS"), false);
    assert.ok(preview(decision).includes("\nPost-check coverage: partial (namespace-mismatch). The checks above do not cover the whole change.\n"));
  });
});

test("with a base that is not read as a tree, a document only in the base is a deleted changed resource, whatever the counts", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const base = `${topic(3)}---\n${topic(3, { name: "orders" })}---\n${anchored(kafka())}`;
    const proposed = `${topic(3)}---\n${anchored(kafka())}`;
    const decision = await decide({ base, proposed }, verifier);
    assert.equal(decision.verified, true, decision.reason);
    const check = decision.postCheck;
    assert.deepEqual(check.changed_targets.map((item) => [item.kind, item.name, item.deleted]), [["KafkaTopic", "orders", true]]);
    // The topic is gone, so no --topic; the base is unparsed and holds more than one document.
    assert.equal(check.command, `kafka-sre diagnose --cluster demo --symptom ${URP}`);
    assert.deepEqual(check.coverage_reasons, ["unparsed-base"]);
  });
});

// ---- round 3: count changed topic resources, and an unparsed base is always partial

test("two changed KafkaTopics named orders in two namespaces give no --topic, in either document order", async () => {
  const orders = (namespace, options = {}) => topic(3, { name: "orders", namespace, ...options });
  const runs = await postCheckOfBoth("same name, two namespaces", bothOrders("orders in kafka and orders in other-ns",
    [orders("kafka"), orders("other-ns")], [orders("kafka", { compression: "lz4" }), orders("other-ns", { compression: "lz4" })]));
  for (const { name, decision } of runs) {
    const check = decision.postCheck;
    assert.equal(check.command, `kafka-sre diagnose --cluster demo --symptom ${URP}`, name);
    assert.deepEqual(check.parameters, {}, name);
    assert.deepEqual(check.changed_targets.map((item) => [item.namespace, item.name, item.deleted]), [["kafka", "orders", false], ["other-ns", "orders", false]], name);
    assert.deepEqual([check.complete, check.coverage, check.coverage_reasons, check.uncovered_namespaces], [false, "partial", ["multi-namespace", "namespace-mismatch"], ["other-ns"]], name);
  }
});

// A base whose first document has no metadata.name: the scanner cannot read it, so neither a tree nor the
// raw blocks can say what the proposal dropped. The proposal keeps only the topic.
const UNREADABLE_BASE = `apiVersion: kafka.strimzi.io/v1\nkind: KafkaUser\nmetadata:\n  namespace: kafka\n---\n${topic(3)}`;
const DROPPED_PROPOSAL = topic(3, { compression: "lz4" });
const UNPARSED_COVERAGE_LINE = "\nPost-check coverage: partial (unparsed-base). The checks above do not cover the whole change.\n";

test("a base the scanner cannot read makes the coverage partial even when the proposal holds one document", async () => {
  await withFixture({ kind: "pass" }, async (fixture, verifier) => {
    const decision = await decide({ base: UNREADABLE_BASE, proposed: DROPPED_PROPOSAL }, verifier);
    assert.equal(decision.word, "allow", decision.reason);
    assert.equal(decision.verified, true);
    assert.equal(decision.rollback.status, "withheld");
    assert.deepEqual(decision.rollback.reasons, ["unparseable-or-ambiguous-base"]);
    const check = decision.postCheck;
    assert.deepEqual([check.complete, check.coverage], [false, "partial"]);
    assert.ok(check.coverage_reasons.includes("unparsed-base"), JSON.stringify(check.coverage_reasons));
    assert.deepEqual([check.observed, check.observed_collectors], [false, []]);
    assert.ok(preview(decision).includes(UNPARSED_COVERAGE_LINE));
    capture("post-check unreadable base, one proposed document", preview(decision));
  });
});

test("through the CLI, a base the scanner cannot read gives a partial post-check that earns no observed credit", async () => {
  const cited = lookupRecord({
    id: "overlay:runbooks/isr-shrink.md#1", provenance: "org-overlay", kind: "runbook", component: "kafka", version: "4.3.2",
    conditions: ["ISR shrinks on one broker only"], required_collectors: [ISR], title: "ISR shrink", text: "Check the in-sync replicas.",
    source: { path: "runbooks/isr-shrink.md", lines: [36, 43], upstream: [] },
  });
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([CFS, ISR]), lookup_kb: { kind: "pass", details: lookupDetails([cited]) } } });
  const command = `kafka-sre diagnose --cluster demo --symptom ${URP} --topic events`;
  try {
    const emptyBin = keep(await temp("postcheck-unreadable-bin"));
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000", PATH: emptyBin };
    const w = await cliWorkspace("postcheck-unreadable", { base: UNREADABLE_BASE, proposed: DROPPED_PROPOSAL });
    const memory = path.join(w.dir, "memory");
    const own = ["--memory", memory, "--lock", path.join(w.dir, "loop.lock")];
    const result = await runCli(["propose", ...argvOf(w.flags({ json: true })), ...own], { env });
    assert.equal(result.code, 0, result.stderr);
    const parsed = JSON.parse(result.stdout);
    assert.equal(parsed.action, "allow");
    assert.equal(parsed.rollback.status, "withheld");
    assert.deepEqual(parsed.rollback.reasons, ["unparseable-or-ambiguous-base"]);
    assert.equal(parsed.post_check.command, command);
    assert.deepEqual([parsed.post_check.complete, parsed.post_check.coverage], [false, "partial"]);
    assert.ok(parsed.post_check.coverage_reasons.includes("unparsed-base"));
    assert.deepEqual([parsed.post_check.observed, parsed.post_check.observed_collectors], [false, []]);
    // The text output says the same, on its coverage line.
    const text = await runCli(["propose", ...argvOf(w.flags()), "--memory", path.join(w.dir, "memory-text"), "--lock", path.join(w.dir, "loop-text.lock")], { env });
    assert.equal(text.code, 0, text.stderr);
    assert.ok(text.stdout.includes(UNPARSED_COVERAGE_LINE), text.stdout);
    // The action row: the post-check is a reference with zero observed credit.
    const rows = await jsonLines(path.join(memory, "actions"));
    const proposals = rows.filter((item) => item.row.kind === "propose");
    assert.equal(proposals.length, 1);
    assert.match(path.relative(memory, proposals[0].file), /^actions\/\d{4}-\d{2}\/log\.jsonl$/);
    assert.equal(proposals[0].row.post_check_ref, command);
    assert.equal(proposals[0].row.outcome, "proposed");
    assert.equal(proposals[0].row.ref, parsed.proposal);
    for (const { row } of await jsonLines(memory)) {
      assert.notEqual(row.outcome, "observed");
      assert.notEqual(row.observed, true);
      if (Array.isArray(row.verified_checks)) assert.deepEqual(row.verified_checks, []);
      assert.equal(JSON.stringify(row.observed_collectors ?? []), "[]");
    }
    const optionsFile = path.join(w.dir, "options.json");
    await writeFile(optionsFile, JSON.stringify({
      question: "Is the topic healthy after the sync?",
      requiredCollectors: [CFS, ISR],
      options: [{ label: "Read the topic", command: "kubectl --context demo-ctx -n kafka get kafkatopics -o json", observes: [ISR] }],
    }));
    const evalFile = path.join(w.dir, "eval.json");
    await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic", timeoutMs: 1500 }));
    const options = await runCli(["options", "--cluster", "demo", "--config", w.config, "--file", optionsFile, "--option-eval-config", evalFile, "--no-llm", "--json", "--memory", memory], { env });
    assert.equal(options.code, 0, options.stderr);
    assert.deepEqual(JSON.parse(options.stdout).observed_collectors, []);
    const outbox = keep(await temp("postcheck-unreadable-outbox"));
    const triage = await runCli(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--cite", "--max-retries", "0", "--outbox", outbox, "--audit", path.join(outbox, "audit"), ...own], { env });
    assert.equal(triage.code, 0, triage.stderr);
    assert.match(triage.stdout, new RegExp(`Insufficient live evidence — run ${ISR} first`));
    assert.equal(triage.stdout.includes(command), false, "the planned post-check is not cited as evidence");
    assert.equal(fixture.requests.some((item) => item.url === "/v1/plan-diagnostics"), false, "nothing planned a diagnose run");
  } finally {
    await fixture.close();
  }
});

test("through the CLI, both document orders persist the same TLS post_check_ref, and it earns no observed credit", async () => {
  const cited = lookupRecord({
    id: "overlay:runbooks/isr-shrink.md#1", provenance: "org-overlay", kind: "runbook", component: "kafka", version: "4.3.2",
    conditions: ["ISR shrinks on one broker only"], required_collectors: [ISR], title: "ISR shrink", text: "Check the in-sync replicas.",
    source: { path: "runbooks/isr-shrink.md", lines: [36, 43], upstream: [] },
  });
  const fixture = await startFixture({ byTool: { plan_diagnostics: planScript([CFS, ISR]), lookup_kb: { kind: "pass", details: lookupDetails([cited]) } } });
  const command = `kafka-sre diagnose --cluster demo --symptom ${HANDSHAKE}`;
  try {
    const emptyBin = keep(await temp("postcheck-order-bin"));
    const env = { KAFKA_SRE_VERIFIER_URL: fixture.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "5000", PATH: emptyBin };
    for (const [name, base, proposed] of bothOrders("an unchanged topic and a TLS listener change", [topic(3), TLS_OFF], [topic(3), TLS_ON])) {
      const w = await cliWorkspace(`postcheck-order-${name.endsWith("reverse order") ? "reverse" : "file"}`, { base, proposed });
      const memory = path.join(w.dir, "memory");
      const own = ["--memory", memory, "--lock", path.join(w.dir, "loop.lock")];
      const result = await runCli(["propose", ...argvOf(w.flags({ json: true })), ...own], { env });
      assert.equal(result.code, 0, `${name}: ${result.stderr}`);
      const parsed = JSON.parse(result.stdout);
      assert.equal(parsed.post_check.command, command, name);
      assert.deepEqual([parsed.post_check.observed, parsed.post_check.observed_collectors, parsed.post_check.complete], [false, [], true], name);
      const rows = await jsonLines(path.join(memory, "actions"));
      const proposals = rows.filter((item) => item.row.kind === "propose");
      assert.equal(proposals.length, 1, name);
      assert.match(path.relative(memory, proposals[0].file), /^actions\/\d{4}-\d{2}\/log\.jsonl$/, name);
      assert.equal(proposals[0].row.post_check_ref, command, name);
      assert.equal(proposals[0].row.outcome, "proposed", name);
      assert.equal(proposals[0].row.ref, parsed.proposal, name);
      // Zero observed credit, in this order too.
      for (const { row } of await jsonLines(memory)) {
        assert.notEqual(row.outcome, "observed", name);
        if (Array.isArray(row.verified_checks)) assert.deepEqual(row.verified_checks, [], name);
        assert.equal(JSON.stringify(row.observed_collectors ?? []), "[]", name);
      }
      assert.equal((await fileNames(memory)).some((file) => /diagnose|receipt/i.test(file)), false, name);
      const optionsFile = path.join(w.dir, "options.json");
      await writeFile(optionsFile, JSON.stringify({
        question: "Are the TLS listeners healthy after the sync?",
        requiredCollectors: [TLS_COLLECTOR],
        options: [{ label: "Read the Kafka resource", command: "kubectl --context demo-ctx -n kafka get kafkas -o json", observes: [TLS_COLLECTOR] }],
      }));
      const evalFile = path.join(w.dir, "eval.json");
      await writeFile(evalFile, JSON.stringify({ enabled: true, backend: "deterministic", timeoutMs: 1500 }));
      const options = await runCli(["options", "--cluster", "demo", "--config", w.config, "--file", optionsFile, "--option-eval-config", evalFile, "--no-llm", "--json", "--memory", memory], { env });
      assert.equal(options.code, 0, `${name}: ${options.stderr}`);
      assert.deepEqual(JSON.parse(options.stdout).observed_collectors, [], name);
      const outbox = keep(await temp("postcheck-order-outbox"));
      const triage = await runCli(["triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json", "--no-llm", "--cite", "--max-retries", "0", "--outbox", outbox, "--audit", path.join(outbox, "audit"), ...own], { env });
      assert.equal(triage.code, 0, `${name}: ${triage.stderr}`);
      assert.match(triage.stdout, /Insufficient live evidence — run \S+ first/, name);
      assert.equal(triage.stdout.includes(command), false, `${name}: the planned post-check is not cited as evidence`);
    }
    assert.equal(fixture.requests.some((item) => item.url === "/v1/plan-diagnostics"), false, "nothing planned a diagnose run");
  } finally {
    await fixture.close();
  }
});

// ---- the whole output of the run, across every outcome

test("no output of any outcome holds a command line or the word sequence git push", () => {
  const words = new Set();
  assert.ok(outputs.length >= 40, `only ${outputs.length} outputs were collected`);
  for (const item of outputs) {
    assert.equal(/git push/.test(item.stdout), false, `${item.label}: git push`);
    let text;
    if (item.json) {
      const parsed = JSON.parse(item.stdout);
      words.add(parsed.action);
      delete parsed.patch;
      // The harness's own read-only post-check is allowed in post_check.command of a verified proposal, and nowhere else.
      if (parsed.post_check !== null) {
        assert.ok(parsed.action === "allow" || parsed.action === "ask", `${item.label}: a post-check on a refusal`);
        const { commands, checks } = parsed.post_check;
        assert.ok(commands.length >= 1 && commands.length <= 3, `${item.label}: ${commands.length} post-check commands`);
        assert.deepEqual(commands, checks.map((check) => check.command), item.label);
        assert.equal(parsed.post_check.command, commands[0], item.label);
        for (const command of commands) assert.match(command, POST_CHECK_COMMAND, item.label);
        delete parsed.post_check.command;
        delete parsed.post_check.commands;
        for (const check of checks) delete check.command;
      }
      if (parsed.rollback !== null) {
        delete parsed.rollback.manifest_yaml;
        delete parsed.rollback.diff;
      }
      text = JSON.stringify(parsed);
    } else {
      const word = /^(allow|ask|deny|redirect|block): /.exec(item.stdout)?.[1];
      words.add(word);
      text = withoutPatch(item.stdout);
      // The Post-check lines are there only on a verified proposal: one block of one to three adjacent lines,
      // one per symptom, each exactly the harness's diagnose command, and a coverage line only when partial.
      const lines = text.split("\n");
      const postChecks = postCheckLinesOf(text);
      const coverage = lines.filter((line) => line.startsWith("Post-check coverage"));
      if (word === "allow" || word === "ask") {
        assert.ok(postChecks.length >= 1 && postChecks.length <= 3, `${item.label}: ${postChecks.length} Post-check lines`);
        for (const line of postChecks) assert.match(line, POST_CHECK_LINE, item.label);
        const first = lines.indexOf(postChecks[0]);
        assert.deepEqual(lines.slice(first, first + postChecks.length), postChecks, `${item.label}: the Post-check lines are one block`);
        assert.ok(coverage.length <= 1, item.label);
        for (const line of coverage) assert.match(line, COVERAGE_LINE, item.label);
      } else {
        assert.deepEqual(postChecks, [], `${item.label}: a post-check on a refusal`);
        assert.deepEqual(coverage, [], `${item.label}: a coverage line on a refusal`);
      }
      text = withoutPostCheck(text);
      assert.deepEqual(postCheckLinesOf(text), [], `${item.label}: every Post-check line was the harness's own`);
    }
    // The temp folders of these tests are named kafka-sre-..., which is a path and not a command.
    const bare = text.replace(/\S*kafka-sre-\S*/g, "<path>");
    assert.equal(COMMAND_LINE.test(bare), false, `${item.label}: a command line in ${bare.slice(0, 200)}`);
    // A live cluster, broker or git command is never allowed, wherever it stands, the post-check line included.
    const strict = /(?:^|[^A-Za-z0-9-])(?:kubectl|oc|helm|kafka-(?!sre\b)[a-z0-9-]*)(?![A-Za-z0-9-])|git push/i;
    const whole = (item.json ? item.stdout : withoutPatch(item.stdout)).replace(/\S*kafka-sre-\S*/g, "<path>");
    assert.equal(strict.test(whole), false, `${item.label}: a live command`);
  }
  assert.deepEqual([...words].sort(), ["allow", "ask", "block", "deny", "redirect"]);
  // The harness's closing sentences are the same on every outcome.
  for (const item of outputs.filter((entry) => !entry.json)) {
    assert.ok(item.stdout.includes("The change goes through a pull request in the GitOps repository.\nThe harness neither applies nor pushes it.\n"), item.label);
  }
});

test("the module reads the clock and the environment only where a caller can replace them", async () => {
  const source = await readFile(new URL("../src/gitops.mjs", import.meta.url), "utf8");
  const envUses = source.split("\n").filter((line) => /process\.env/.test(line));
  assert.deepEqual(envUses.map((line) => line.trim()), [
    "const copy = { ...(env ?? process.env) };",
    "return resolveOptionScorerOptions(config, options.env ?? process.env);",
    "const auditDir = options.auditDir ?? resolveAuditDir({ flag: args.audit, env: options.env ?? process.env, outbox: path.resolve(args.outbox) });",
    "const env = options.env ?? process.env;",
  ]);
  assert.equal(/\bDate\.now\(|new Date\(\)/.test(source.replace(/options\.now instanceof Date \? options\.now : new Date\(\)/g, "")), false);
  assert.equal(/\bnow\b[^\n]*process\.argv|flags\.now/.test(source), false);
  const cli = await readFile(new URL("../src/cli.mjs", import.meta.url), "utf8");
  const block = cli.slice(cli.indexOf('if (cmd === "propose")'), cli.indexOf('if (cmd === "memory")'));
  assert.ok(block.includes("now: new Date(),"));
  assert.equal(/flags\.now|flags\.yes|flags\.approve/.test(block), false);
  // The action row carries the same join id as the audit record. It stores the
  // gate word, not the manifest.
  assert.match(block, /kind: "propose"/);
  assert.equal(/inputs\.proposed|manifest_yaml|change\.diff/.test(block), false, "the proposal text is not written to memory");
});
