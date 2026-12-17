import assert from "node:assert/strict";
import test from "node:test";
import { decide } from "../drift/drift-gate.mjs";
import { enforceShell, listEnvironments } from "../src/environments.mjs";

const R1 = "ksre:ownership-invariant/R1";
const R2 = "ksre:ownership-invariant/R2";
const R3 = "ksre:ownership-invariant/R3";
const R4 = "ksre:ownership-invariant/R4";
const R5 = "ksre:ownership-invariant/R5";

function command(text, level, evidence = null, invariant = null) {
  return decide({ kind: "command", command: text, level, ownership: { evidence, invariant } });
}

function tool(name, level, evidence = null, args = {}, server = "schema-registry") {
  return decide({
    kind: "tool",
    tool: `mcp__${server.replaceAll("-", "_")}__${name}`,
    server,
    name,
    arguments: args,
    level,
    ownership: { evidence, invariant: null },
  });
}

test("a forbidden operation is a block at every level, even when a redirect also matches", () => {
  for (const level of ["read-only", "ask", "allow-all"]) {
    assert.equal(command("kubectl get secret my-cluster-cluster-ca -n kafka -o yaml", level).decision, "block", level);
    assert.equal(command("kubectl patch kafka my-cluster -n kafka --type merge -p {} --token=EXAMPLE", level, "fresh", R3).decision, "block", level);
    assert.equal(command("kubectl patch secret my-cluster-cluster-ca -n kafka --type merge -p {}", level, "fresh", R1).decision, "block", level);
    assert.equal(command("kubectl delete pvc,secret my-cluster-cluster-ca -n kafka", level, "fresh", R2).decision, "block", level);
    assert.equal(tool("list_topics", level, null, { password: "EXAMPLE" }, "brokers").decision, "block", level);
    assert.equal(tool("get_schema", level, null, { subject: "orders-value; echo done" }).decision, "block", level);
  }
});

test("missing or stale evidence is a hold, never a redirect, even when an invariant is named", () => {
  for (const level of ["read-only", "ask", "allow-all"]) {
    for (const evidence of ["missing", "stale", null]) {
      assert.equal(command("kubectl patch kafka my-cluster -n kafka --type merge -p {}", level, evidence, R3).decision, "deny", `${level} ${evidence}`);
      assert.equal(command("kubectl delete pvc data-0-my-cluster-broker-0 -n kafka", level, evidence, R2).decision, "deny", `${level} ${evidence}`);
      assert.equal(command("kubectl annotate pod my-cluster-broker-0 -n kafka a=b", level, evidence).decision, "deny", `${level} ${evidence}`);
      assert.equal(tool("delete_subject", level, evidence, { subject: "orders-value" }).decision, "deny", `${level} ${evidence}`);
    }
  }
});

test("fresh evidence and an invariant is a redirect", () => {
  for (const level of ["read-only", "ask", "allow-all"]) {
    const r3 = command("kubectl patch kafka my-cluster -n kafka --type merge -p {}", level, "fresh", R3);
    assert.equal(r3.decision, "redirect", level);
    assert.match(r3.reason, /GitOps/);
    assert.equal(command("kubectl delete pvc data-0-my-cluster-broker-0 -n kafka", level, "fresh", R2).decision, "redirect", level);
  }
});

const R4_COMMANDS = [
  "kubectl scale sts my-cluster-kafka -n kafka --replicas=2",
  "oc patch statefulset my-cluster-kafka -n kafka --type merge -p {}",
  "kubectl rollout restart statefulset/my-cluster-kafka -n kafka",
  "kubectl delete --raw /apis/apps/v1/namespaces/kafka/statefulsets/my-cluster-kafka",
];
const R5_COMMANDS = [
  "kubectl delete strimzipodset my-cluster-broker -n kafka",
  "oc patch sps my-cluster-broker -n kafka --type merge -p {}",
  "kubectl replace --raw /apis/core.strimzi.io/v1beta2/namespaces/kafka/strimzipodsets/my-cluster-broker",
];

test("R4 and R5: a StatefulSet and a StrimziPodSet are redirected on fresh evidence and held without it", () => {
  for (const level of ["read-only", "ask", "allow-all"]) {
    for (const text of R4_COMMANDS) {
      const answer = command(text, level, "fresh", R4);
      assert.equal(answer.decision, "redirect", `${level} ${text}`);
      assert.match(answer.reason, /Kafka custom resource/, text);
      for (const evidence of ["missing", "stale", null]) assert.equal(command(text, level, evidence, R4).decision, "deny", `${level} ${evidence} ${text}`);
    }
    for (const text of R5_COMMANDS) {
      const answer = command(text, level, "fresh", R5);
      assert.equal(answer.decision, "redirect", `${level} ${text}`);
      assert.match(answer.reason, /KafkaNodePool/, text);
      for (const evidence of ["missing", "stale", null]) assert.equal(command(text, level, evidence, R5).decision, "deny", `${level} ${evidence} ${text}`);
    }
  }
});

test("the gate behind the shim names the R4 and R5 invariant ids, which the drift check cannot see", () => {
  const environments = listEnvironments({ environments: [{ name: "drift-probe", trust: "ask", kubeContext: "drift-probe", namespace: "kafka", ownership: { verifiedAt: "2026-12-01", gitopsManaged: false } }] });
  const now = new Date("2026-12-02T00:00:00Z");
  for (const text of R4_COMMANDS) assert.equal(enforceShell(text, environments, { now }).redirect?.invariant, R4, text);
  for (const text of R5_COMMANDS) assert.equal(enforceShell(text, environments, { now }).redirect?.invariant, R5, text);
  // An annotation is the supported way to ask for a rolling restart, and a read is a read.
  assert.equal(command("kubectl annotate sts my-cluster-kafka -n kafka strimzi.io/manual-rolling-update=true", "ask", "fresh").decision, "ask");
  assert.equal(command("kubectl get sps -n kafka", "read-only", null).decision, "allow");
});

test("fresh evidence with no invariant follows the trust table, and a destructive call is never allowed", () => {
  const destructive = "kubectl delete kafkatopic orders -n kafka";
  assert.equal(command(destructive, "read-only", "fresh").decision, "deny");
  assert.equal(command(destructive, "ask", "fresh").decision, "ask");
  assert.equal(command(destructive, "allow-all", "fresh").decision, "ask");
  const write = "kubectl annotate pod my-cluster-broker-0 -n kafka strimzi.io/manual-rolling-update=true";
  assert.equal(command(write, "read-only", "fresh").decision, "deny");
  assert.equal(command(write, "ask", "fresh").decision, "ask");
  assert.equal(command(write, "allow-all", "fresh").decision, "allow");
  assert.equal(tool("delete_topic", "allow-all", "fresh", { topic: "orders" }, "brokers").decision, "ask");
  assert.equal(tool("register_schema", "allow-all", "fresh", { subject: "orders-value" }).decision, "allow");
});

test("a read is allowed at every level and carries no evidence", () => {
  for (const level of ["read-only", "ask", "allow-all"]) {
    assert.equal(command("kubectl get kafka -n kafka", level).decision, "allow", level);
    assert.equal(command("helm list -n kafka", level).decision, "allow", level);
    assert.equal(tool("list_subjects", level).decision, "allow", level);
    assert.equal(tool("get_schema", level, null, { subject: "orders-value" }).decision, "allow", level);
  }
});

test("the answer always carries a reason", () => {
  assert.notEqual(command("kubectl delete pod x -n kafka", "ask", "fresh").reason, "");
});
