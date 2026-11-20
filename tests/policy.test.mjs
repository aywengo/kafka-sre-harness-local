import assert from "node:assert/strict";
import test from "node:test";
import { classifyShell, classifyTool } from "../src/policy.mjs";

test("read-only kubectl is allowed", () => {
  assert.equal(classifyShell("kubectl --context kind-strimzi -n kafka get kafka").allow, true);
  assert.equal(classifyShell('kubectl -o json get pods -l strimzi.io/kind').kind, "read");
  assert.equal(classifyShell("kubectl logs demo-broker-0 -c kafka --tail 100").allow, true);
});

test("mutations need confirmation and secrets stay blocked", () => {
  assert.equal(classifyShell("kubectl delete pod demo-broker-0").kind, "confirm");
  assert.equal(classifyShell("kubectl annotate pod demo-broker-0 strimzi.io/restart=true").kind, "confirm");
  assert.equal(classifyShell("kubectl get secret demo-user").kind, "block");
  assert.equal(classifyShell("kubectl get Secret demo-user").kind, "block");
  assert.equal(classifyShell("kubectl get --raw /api/v1/namespaces/kafka/secrets/demo-user").kind, "block");
  assert.equal(classifyShell("kubectl --context kind-strimzi -n kafka get pods").allow, true);
  assert.equal(classifyShell("kubectl exec demo-broker-0 -- bash").kind, "block");
  assert.equal(classifyShell("kubectl get kafka --token s3cret").kind, "block");
  assert.equal(classifyShell("kubectl auth can-i get pods").allow, true);
  assert.equal(classifyShell("kubectl auth reconcile -f rbac.yaml").kind, "confirm");
});

test("shell chaining is blocked even around a read", () => {
  assert.equal(classifyShell("kubectl get kafka; kubectl delete kafka demo").kind, "block");
  assert.equal(classifyShell("kubectl get kafka && true").kind, "block");
  assert.equal(classifyShell("kubectl get pods $(whoami)").kind, "block");
});

test("kafka admin reads and writes are split", () => {
  const read = classifyShell("kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group orders");
  assert.equal(read.allow, true);
  const write = classifyShell("kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group orders --reset-offsets --to-earliest");
  assert.equal(write.kind, "confirm");
  assert.equal(classifyShell("kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic orders").kind, "confirm");
});

test("mcp viewer tools are readable and register is not", () => {
  assert.equal(classifyTool("mcp__schema_registry__list_subjects").allow, true);
  assert.equal(classifyTool("mcp__schema_registry__check_compatibility").allow, true);
  assert.equal(classifyTool("mcp__schema_registry__list_registered_subjects").allow, true);
  assert.equal(classifyTool("mcp__schema_registry__get_and_delete_subject").kind, "confirm");
  assert.equal(classifyTool("mcp__schema_registry__register_schema").kind, "confirm");
  assert.equal(classifyTool("mcp__schema_registry__search_subjects").kind, "confirm");
  assert.equal(classifyTool("read").allow, true);
});
