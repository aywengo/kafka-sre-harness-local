// The proposal mode against the real pinned verifier service, and against the same service with the
// risk judge switched on and a fake loopback judge behind it. Nothing here skips: a service that does
// not start fails the test.

import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { listEnvironments } from "../src/environments.mjs";
import { decideProposal, renderPreview } from "../src/gitops.mjs";
import { unifiedDiff } from "../src/unified-diff.mjs";
import { callVerifier } from "../src/verifier.mjs";
import { reviewVisibleText } from "../src/verifier-proposals.mjs";
import { verifierLaunch } from "../src/verifier-overlay.mjs";
import { startFakeJudge, verdictContent } from "./fake-judge.mjs";
import { git, gitEnv, makeGitHome, makeRepo } from "./git-fixture.mjs";
import {
  COMMAND_LINE, FRESH, NOW, PATH_IN_REPO, STATEFULSET, application, argvOf, auditRecords, counting, environments, keep,
  kafka, runCli, topic, withoutPatch, withoutPostCheck, workspace,
} from "./gitops-fixture.mjs";
import { startPinnedVerifier } from "./pinned-verifier.mjs";

const ENVS = listEnvironments({ environments: environments(FRESH) });
const OFF = { enabled: false };

function decide(service, overrides = {}, extra = {}) {
  const spy = counting();
  return decideProposal({
    cluster: "demo", proposed: topic(6), base: topic(3), path: PATH_IN_REPO, environments: ENVS, judgeConfig: OFF, ...overrides,
  }, { now: NOW, verifier: { baseUrl: service.url, timeoutMs: 20000, fetchImpl: spy.fetchImpl, ...extra } }).then((decision) => ({ decision, calls: spy.calls }));
}

test("the pinned service: what it answers to a Strimzi manifest, an invented field, an invented key, an Application and many documents", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const gitSettings = gitEnv(keep(await makeGitHome("pinned")));
  try {
    const options = { baseUrl: service.url, timeoutMs: 20000 };
    // A Strimzi manifest that passes: allow, with a diff that git applies to the base.
    const pass = await decide(service);
    assert.equal(pass.decision.word, "allow", pass.decision.reason);
    assert.equal(pass.decision.verified, true);
    assert.equal(pass.calls.length, 1);
    assert.equal(pass.calls[0].body.mutation, "gitops-commit");
    assert.equal(pass.calls[0].body.gate_context, "proposal");
    assert.equal(pass.decision.patch.diff, unifiedDiff(topic(3), topic(6), { path: PATH_IN_REPO }));
    const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: topic(3) });
    await git(clone, ["apply", "--check"], { env: gitSettings, input: pass.decision.patch.diff });
    await git(clone, ["apply"], { env: gitSettings, input: pass.decision.patch.diff });
    assert.equal(await readFile(path.join(clone, PATH_IN_REPO), "utf8"), topic(6));

    // The answers the service gives, pinned: the rule that stops each refusal.
    const refused = {
      "an invented field": [topic(6).replace("replicas: 3", "replicas: 3\n  bogusField: 1"), /Verifier verdict repair\. Claim status cited\..*verifier:rule\/invalid-manifest-field/],
      "an invented config key": [topic(6).replace('retention.ms: "86400000"', 'retention.ms: "86400000"\n    bogus.retention.setting: "1"'), /verifier:rule\/invented-config-key/],
      "an invented Application field": [application("  syncPolicy:\n    bogus: true\n"), /verifier:rule\/invalid-manifest-field/],
      "an Application with no repository": [application().replace("    repoURL: https://git.example.com/demo/gitops.git\n", ""), /Claim status cited\..*verifier:rule\/invalid-manifest-field/],
      "two documents": [`${topic(6)}---\n${topic(3, { name: "orders" })}`, /Claim status unverified\..*verifier:rule\/malformed-payload/],
    };
    for (const [label, [proposed, pattern]] of Object.entries(refused)) {
      const result = await decide(service, { proposed, base: null });
      assert.equal(result.decision.word, "block", label);
      assert.equal(result.decision.stage, "verifier", label);
      assert.equal(result.decision.patch, null, label);
      assert.match(result.decision.reason, pattern, label);
      assert.equal(result.calls.length, 1, label);
      const text = renderPreview({ decision: result.decision, word: "block", reason: result.decision.reason });
      assert.equal(text.includes("Manifest ("), false, label);
      assert.equal(/^@@ /m.test(text), false, label);
    }

    // An Application is a document the service checks, and it passes.
    const app = await decide(service, { proposed: application(), base: null, path: "apps/demo.yaml" });
    assert.equal(app.decision.word, "allow", app.decision.reason);
    assert.deepEqual(app.decision.targets, [{ api_version: "argoproj.io/v1alpha1", kind: "Application", name: "demo-kafka", namespace: "argocd" }]);

    // Shapes of one document that the service reads the same way.
    for (const [label, proposed] of Object.entries({
      "a leading separator": `---\n${topic(6)}`,
      CRLF: topic(6).replaceAll("\n", "\r\n"),
      "no final newline": topic(6).trimEnd(),
    })) {
      const result = await decide(service, { proposed });
      assert.equal(result.decision.word, "allow", `${label}: ${result.decision.reason}`);
      assert.equal(result.decision.patch.manifest_yaml, proposed, label);
    }

    // The service itself passes a complete StatefulSet. The harness redirects it first and sends nothing.
    const direct = await callVerifier("check_manifest", { manifest_yaml: STATEFULSET, mutation: "gitops-commit", gate_context: "proposal" }, options);
    assert.equal(direct.envelope.result.verdict, "pass");
    assert.equal(direct.envelope.result.violations.length, 0);
    const owned = await decide(service, { proposed: STATEFULSET, base: null });
    assert.equal(owned.decision.word, "redirect");
    assert.equal(owned.calls.length, 0);

    // The live-manifest check is not the proposal check: the same Strimzi text without the commit mutation is unverified.
    const live = await callVerifier("check_manifest", { manifest_yaml: topic(6), gate_context: "proposal" }, options);
    assert.equal(live.envelope.result.verdict, "repair");
    assert.equal(live.envelope.result.claim_status, "unverified");
    assert.deepEqual(live.envelope.result.violations.map((item) => item.rule), ["verifier:rule/unregistered-resource"]);
  } finally {
    service.stop();
  }
});

test("the pinned service: a reversible change gets its inverse checked and a ready rollback that git applies, and an irreversible one is asked once", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  const gitSettings = gitEnv(keep(await makeGitHome("pinned-rollback")));
  try {
    // A compression change: the file can undo it. A retention change could not undo the deletion it causes.
    const proposed = topic(3, { compression: "lz4" });
    const reversible = await decide(service, { base: topic(3), proposed });
    assert.equal(reversible.decision.word, "allow", reversible.decision.reason);
    assert.deepEqual(reversible.calls.map((call) => call.url.split("/").pop()), ["check-manifest", "check-manifest"]);
    assert.equal(reversible.calls[1].body.manifest_yaml, topic(3));
    assert.equal(reversible.calls[1].body.mutation, "gitops-commit");
    assert.equal(reversible.calls[1].body.gate_context, "proposal");
    const { rollback, postCheck } = reversible.decision;
    assert.equal(rollback.status, "ready", rollback.reason);
    assert.equal(rollback.verification.verdict, "pass");
    assert.equal(rollback.manifest_yaml, topic(3));
    assert.equal(rollback.diff, unifiedDiff(proposed, topic(3), { path: PATH_IN_REPO }));
    // The rollback diff applies to the proposed file and gives back the current one.
    const clone = await makeRepo(gitSettings, { [PATH_IN_REPO]: proposed });
    await git(clone, ["apply", "--check"], { env: gitSettings, input: rollback.diff });
    await git(clone, ["apply"], { env: gitSettings, input: rollback.diff });
    assert.equal(await readFile(path.join(clone, PATH_IN_REPO), "utf8"), topic(3));
    assert.equal(postCheck.command, "kafka-sre diagnose --cluster demo --symptom ksre:symptom/urp-spike --topic events");
    assert.equal(postCheck.observed, false);
    const text = renderPreview({ decision: reversible.decision, word: "allow", reason: reversible.decision.reason });
    assert.match(text, /\nRollback: ready \(verified via check_manifest; base sha256:[0-9a-f]{64} -> proposed sha256:[0-9a-f]{64}\)\. /);
    assert.equal(COMMAND_LINE.test(withoutPostCheck(withoutPatch(text))), false);

    // A partition increase: the rollback is withheld and the service is asked once.
    const irreversible = await decide(service);
    assert.equal(irreversible.decision.word, "allow", irreversible.decision.reason);
    assert.equal(irreversible.calls.length, 1);
    assert.equal(irreversible.decision.rollback.status, "withheld");
    assert.deepEqual(irreversible.decision.rollback.reasons, ["partition-increase"]);
    assert.equal(irreversible.decision.rollback.manifest_yaml, null);

    // An inverse manifest the service refuses: the base holds an invented field, the proposal removes it.
    const invented = topic(3).replace("replicas: 3", "replicas: 3\n  bogusField: 1");
    const refusedInverse = await decide(service, { base: invented, proposed: topic(3) });
    assert.equal(refusedInverse.decision.word, "allow", refusedInverse.decision.reason);
    assert.equal(refusedInverse.calls.length, 2);
    assert.equal(refusedInverse.decision.rollback.status, "quarantined");
    assert.deepEqual(refusedInverse.decision.rollback.reasons, ["verifier-rejected"]);
    assert.match(refusedInverse.decision.rollback.reason, /verifier:rule\/invalid-manifest-field/);
    assert.equal(refusedInverse.decision.rollback.manifest_yaml, null);
  } finally {
    service.stop();
  }
});

const KRAFT = Object.freeze({ replicas: null, storage: "" });

test("the pinned service: a retention change it passes, in either direction or to an unknown default, is withheld after one check", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  try {
    // The KRaft-shaped Kafka is a strict pass on its own, so the Kafka case below is judged by the harness, not refused.
    const standalone = await callVerifier("check_manifest", { manifest_yaml: kafka(KRAFT), mutation: "gitops-commit", gate_context: "proposal" }, { baseUrl: service.url, timeoutMs: 20000 });
    assert.equal(standalone.envelope.result.verdict, "pass");
    assert.deepEqual(standalone.envelope.result.violations, []);
    const cases = [
      ["a retention.ms shrink", topic(3), topic(3, { retention: "3600000" }), ["retention-shrink"], false],
      ["a retention.ms lengthening", topic(3), topic(3, { retention: "172800000" }), ["retention-expansion-inverse-shrink"], false],
      ["a retention.bytes shrink above 2^32", topic(3, { retentionBytes: "10737418240" }), topic(3, { retentionBytes: "5368709120" }), ["retention-shrink"], false],
      ["a retention.bytes lengthening above 2^32", topic(3, { retentionBytes: "5368709120" }), topic(3, { retentionBytes: "10737418240" }), ["retention-expansion-inverse-shrink"], false],
      ["an unlimited retention.ms made finite", topic(3, { retention: "-1" }), topic(3), ["retention-shrink"], false],
      ["a finite retention.ms made unlimited", topic(3), topic(3, { retention: "-1" }), ["retention-expansion-inverse-shrink"], false],
      ["a retention.ms added where the broker default applied", topic(3, { retention: null, compression: "lz4" }), topic(3, { compression: "lz4" }), ["uncertain-retention"], true],
      ["a retention.ms removed", topic(3, { compression: "lz4" }), topic(3, { retention: null, compression: "lz4" }), ["uncertain-retention"], true],
      // A KRaft-shaped v1 Kafka (no spec.kafka.replicas, no spec.kafka.storage), which the service passes on its own.
      ["a Kafka log.retention.ms shrink", kafka(KRAFT), kafka({ ...KRAFT, retention: "86400000" }), ["retention-shrink"], false],
    ];
    for (const [label, base, proposed, reasons, uncertain] of cases) {
      const result = await decide(service, { base, proposed });
      assert.equal(result.decision.word, "allow", `${label}: ${result.decision.reason}`);
      // The forward manifest only: the inverse is never sent.
      assert.equal(result.calls.length, 1, label);
      assert.equal(result.calls[0].body.manifest_yaml, proposed, label);
      const { rollback } = result.decision;
      assert.equal(rollback.status, "withheld", label);
      assert.equal(rollback.irreversible, true, label);
      assert.equal(rollback.uncertain, uncertain, label);
      assert.deepEqual(rollback.reasons, reasons, label);
      assert.deepEqual([rollback.manifest_yaml, rollback.diff, rollback.verification], [null, null, null], label);
    }
  } finally {
    service.stop();
  }
});

// A file the line scanner would name a KafkaTopic and PyYAML reads as a v1 PersistentVolumeClaim, which the
// pinned service passes. The scanner refuses it before the service is asked.
const INDENTED_ROOT = [
  "  apiVersion: v1", "  kind: PersistentVolumeClaim", "  metadata:", "    name: data-my-cluster-kafka-0", "    namespace: kafka",
  "    annotations:", '      ? &a "k: y', "apiVersion: kafka.strimzi.io/v1beta2", "kind: KafkaTopic", "metadata:", "  name: orders", '  labels: x"',
  "      : v", "  spec:", "    accessModes:", "      - ReadWriteOnce", "",
].join("\n");

test("the pinned service: a file with an indented root and a quote that swallows first-column lines is blocked before the service is asked", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  try {
    const result = await decide(service, { proposed: INDENTED_ROOT, base: null });
    assert.equal(result.decision.word, "block");
    assert.equal(result.decision.stage, "unreadable");
    assert.equal(result.decision.verified, false);
    assert.equal(result.decision.patch, null);
    assert.equal(result.decision.verification, null);
    assert.equal(result.calls.length, 0);
  } finally {
    service.stop();
  }
});

test("reviewVisibleText today: a relayed YAML fence is checked as a live manifest and withheld, and a diff fence is not checked", { timeout: 600000 }, async () => {
  const service = await startPinnedVerifier();
  try {
    const options = { baseUrl: service.url, timeoutMs: 20000, gateContext: "proposal" };
    const yaml = await reviewVisibleText(`Here is the change.\n\n\`\`\`yaml\n${topic(6)}\`\`\`\n`, options);
    assert.equal(yaml.verified, false);
    assert.equal(yaml.checks.length, 1);
    assert.equal(yaml.checks[0].kind, "manifest");
    assert.equal(yaml.checks[0].verdict, "repair");
    assert.equal(yaml.checks[0].claimStatus, "unverified");
    assert.match(yaml.text, /^Here is the change\.\n\nUnverified \(claim status\)\. Blocked by the deterministic gate\./);
    assert.equal(yaml.text.includes("```"), false);

    // A normal diff fence holds no kind line, so it is not classified and goes through as plain text.
    const narrow = unifiedDiff(topic(3), topic(6), { path: PATH_IN_REPO });
    const plain = await reviewVisibleText(`Here is the diff.\n\n\`\`\`diff\n${narrow}\`\`\`\n`, options);
    assert.deepEqual(plain.checks, []);
    assert.equal(plain.verified, false);
    assert.ok(plain.text.includes(`\`\`\`diff\n${narrow}\`\`\``));

    // A diff with wide context carries ` kind:` and ` apiVersion:` lines, which the classifier takes for a manifest.
    // It is then sent to the service, which cannot read it, and the text is withheld.
    const wide = unifiedDiff(topic(3), topic(6), { path: PATH_IN_REPO, context: 20 });
    const withheld = await reviewVisibleText(`Here.\n\n\`\`\`diff\n${wide}\`\`\`\n`, options);
    assert.equal(withheld.checks.length, 1);
    assert.equal(withheld.checks[0].kind, "manifest");
    assert.match(withheld.text, /^Here\.\n\nUnverified \(claim status\)\./);
    assert.ok(withheld.text.includes("Rules: verifier:rule/malformed-payload"));
    // So a person who relays the harness's own diff in a reply gets the proposal's text, not the harness's check.
  } finally {
    service.stop();
  }
});

// ---- the pinned service with the judge on, and a fake judge behind it

test("with the judge on, the pinned service and a fake judge: pass and warn allow, anything else asks, and a refusal never reaches it", { timeout: 600000 }, async () => {
  const judge = await startFakeJudge();
  let service = null;
  try {
    const config = { enabled: true, url: judge.url, model: "fake-judge", timeoutMs: 500 };
    const plan = verifierLaunch({ env: {}, port: 0, riskJudge: config });
    service = await startPinnedVerifier(plan.args.slice(plan.args.indexOf("--enable-risk-judge")));
    const proposals = async (script, overrides = {}) => {
      script();
      const before = judge.requests.length;
      const result = await decide(service, { judgeConfig: config, summary: "Raise the partition count for the events topic.", ...overrides });
      return { ...result, asked: judge.requests.length - before };
    };

    const pass = await proposals(() => judge.reply(verdictContent("pass")));
    assert.equal(pass.decision.word, "allow", pass.decision.reason);
    assert.equal(pass.asked, 1);
    assert.deepEqual(pass.calls.map((call) => call.url.split("/").pop()), ["check-manifest", "evaluate-risk"]);
    // What the judge is sent: the summary and counts, never the manifest or the diff.
    const sent = judge.requests.at(-1).raw;
    assert.ok(sent.includes("Raise the partition count for the events topic."));
    for (const text of ["retention.ms", "86400000", "partitions: 6", "strimzi.io/cluster"]) assert.equal(sent.includes(text), false, `the judge was sent ${text}`);
    assert.match(renderPreview({ decision: pass.decision, word: "allow", reason: pass.decision.reason }), /\nJudge: pass\.\n/);

    const warn = await proposals(() => judge.reply(verdictContent("warn", ["missing-rollback"], "Say how to undo it.")));
    assert.equal(warn.decision.word, "allow");
    assert.match(renderPreview({ decision: warn.decision, word: "allow", reason: warn.decision.reason }), /Judge: warn \(concerns: missing-rollback\)/);

    const escalate = await proposals(() => judge.reply(verdictContent("escalate", ["ambiguous-blast-radius"], "Which clients read it?")));
    assert.equal(escalate.decision.word, "ask");
    assert.equal(escalate.decision.verified, true);
    assert.ok(escalate.decision.patch, "the patch is still shown for review");
    assert.match(escalate.decision.reason, /the risk judge asks for a person to confirm it/);

    const said = await proposals(() => judge.reply(verdictContent("block")));
    assert.equal(said.decision.word, "ask");
    const garbled = await proposals(() => judge.reply("not json at all"));
    assert.equal(garbled.decision.word, "ask");
    const hung = await proposals(() => judge.hang());
    assert.equal(hung.decision.word, "ask");
    assert.equal(hung.asked, 1);

    // A proposal the verifier or the owner rules refuse never makes a judge request.
    judge.reply(verdictContent("pass"));
    const refusals = {
      block: { proposed: topic(6).replace("replicas: 3", "replicas: 3\n  bogusField: 1") },
      redirect: { proposed: STATEFULSET },
      deny: { cluster: "plain" },
      credential: { proposed: `${topic(6)}# password: x\n` },
    };
    for (const [label, change] of Object.entries(refusals)) {
      const before = judge.requests.length;
      const result = await decide(service, { judgeConfig: config, ...change });
      assert.notEqual(result.decision.word, "allow", label);
      assert.equal(judge.requests.length, before, `${label} reached the judge`);
    }

    // A judge that is switched off in the harness makes no request, even though the service has one.
    const before = judge.requests.length;
    const off = await decide(service, { judgeConfig: OFF });
    assert.equal(off.decision.word, "allow");
    assert.equal(judge.requests.length, before);
    assert.deepEqual(off.calls.map((call) => call.url.split("/").pop()), ["check-manifest"]);
  } finally {
    service?.stop();
    await judge.close();
  }
});

test("the CLI reads the judge from config/verifier.json and an unreachable judge asks", { timeout: 600000 }, async () => {
  const judge = await startFakeJudge();
  let service = null;
  try {
    const config = { enabled: true, url: judge.url, model: "fake-judge", timeoutMs: 500 };
    const plan = verifierLaunch({ env: {}, port: 0, riskJudge: config });
    service = await startPinnedVerifier(plan.args.slice(plan.args.indexOf("--enable-risk-judge")));
    const env = { KAFKA_SRE_VERIFIER_URL: service.url, KAFKA_SRE_VERIFIER_TIMEOUT_MS: "20000" };
    const w = await workspace("pinned-cli-judge", { judge: config, verifiedAt: new Date().toISOString().slice(0, 10) });
    judge.reply(verdictContent("escalate", ["missing-caveats"], "Say what could go wrong."));
    const result = await runCli(["propose", ...argvOf(w.flags({ summary: "Raise the partitions." }))], { env });
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stdout, /^ask: /);
    assert.match(result.stdout, /Judge: escalate \(concerns: missing-caveats\)/);
    assert.equal(COMMAND_LINE.test(withoutPostCheck(withoutPatch(result.stdout))), false);
    assert.equal(judge.requests.length, 1);
    const [record] = await auditRecords(w.audit);
    assert.equal(record.final_verdict, "ask");
    assert.equal(record.judge.enabled, true);
    assert.equal(record.judge.called, true);
    assert.equal(record.judge.status, "escalate");
    // The judge file points at nothing that listens: the proposal is still shown and still needs a person.
    judge.hang();
    const dead = await workspace("pinned-cli-judge-dead", { judge: { enabled: true, url: "http://127.0.0.1:1/v1", model: "x", timeoutMs: 200 }, verifiedAt: new Date().toISOString().slice(0, 10) });
    const quiet = await runCli(["propose", ...argvOf(dead.flags())], { env });
    assert.equal(quiet.code, 1, quiet.stderr);
    assert.match(quiet.stdout, /^ask: /);
  } finally {
    service?.stop();
    await judge.close();
  }
});
