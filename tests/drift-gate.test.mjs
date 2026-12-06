import assert from "node:assert/strict";
import test from "node:test";
import { decide } from "../drift/drift-gate.mjs";

const R1 = "ksre:ownership-invariant/R1";
const R2 = "ksre:ownership-invariant/R2";
const R3 = "ksre:ownership-invariant/R3";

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
