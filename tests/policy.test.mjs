import assert from "node:assert/strict";
import test from "node:test";
import { classifyShell, classifyTool, ownershipRedirect } from "../src/policy.mjs";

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

test("a Secret is blocked whichever word names it, and auth can-i may ask about one", () => {
  assert.equal(classifyShell("kubectl get --some-flag value secret my-cluster-cluster-ca").kind, "block");
  assert.equal(classifyShell("kubectl get pods,secrets -n kafka").kind, "block");
  assert.equal(classifyShell("kubectl describe --some-flag value secret/my-cluster-cluster-ca").kind, "block");
  assert.equal(classifyShell("kubectl auth can-i get secrets").allow, true);
  assert.equal(classifyShell("kubectl get pods secret-reader").allow, true, "only a word that is the kind secret(s)");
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

test("a mutation is a write or destructive, and an unknown call is never a read", () => {
  const cls = (command) => classifyShell(command).actionClass;
  assert.equal(cls("kubectl get pods"), "read");
  for (const command of [
    "kubectl annotate pod x a=b",
    "kubectl label pod x a=b",
    "kubectl patch kafka x --type merge -p {}",
    "kubectl scale --replicas=3 deployment/x",
    "kubectl cordon node-1",
    "kubectl create configmap x",
    "kubectl rollout restart deployment/x",
    "oc annotate pod x a=b",
    "helm install r ./chart",
    "helm upgrade r ./chart",
    "helm rollback r 1",
    "kafka-topics.sh --bootstrap-server localhost:9092 --create --topic t",
    "kafka-configs.sh --bootstrap-server localhost:9092 --alter --add-config a=1 --entity-type topics --entity-name t",
  ]) assert.equal(cls(command), "write", command);
  for (const command of [
    "kubectl delete pod x",
    "kubectl drain node-1",
    "kubectl replace -f x.yaml",
    "kubectl run x --image=y",
    "kubectl frobnicate x",
    "kubectl annotate pod x a=b --force",
    "kubectl apply -f x.yaml --prune",
    "kubectl delete pod x --grace-period=0",
    "kubectl delete pod x --grace-period 0",
    "kubectl auth reconcile -f rbac.yaml",
    "helm uninstall r",
    "helm delete r",
    "helm un r",
    "helm repo add r http://127.0.0.1:1",
    "helm upgrade r ./chart --force",
    "kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic t",
    "kafka-configs.sh --bootstrap-server localhost:9092 --delete-config a --entity-type topics --entity-name t",
    "kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete-offsets --group g --topic t",
    "kafka-consumer-groups.sh --bootstrap-server localhost:9092 --reset-offsets --group g --to-earliest",
    "kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --execute",
    "kafka-acls.sh --bootstrap-server localhost:9092 --add --remove",
    "kafka-topics.sh --topic t",
  ]) assert.equal(cls(command), "destructive", command);
  assert.equal(classifyShell("kubectl rollout status deployment/x").actionClass, "read");
  assert.equal(classifyTool("mcp__schema_registry__get_subjects").actionClass, "read");
  for (const tool of ["register_schema", "create_topic", "update_config", "alter_topic", "add_acl", "pause_connector", "resume_connector", "restart_connector", "approve_change"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).actionClass, "write", tool);
  }
  for (const tool of ["delete_topic", "remove_acl", "drop_table", "clear_cache", "restore_backup", "migrate_schemas", "scale_brokers", "stop_connector", "reset_offsets", "search_subjects", "get_and_delete_subject", "update_and_delete"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).actionClass, "destructive", tool);
  }
  assert.equal(classifyTool("mcp__brokers__").actionClass, "destructive");
});

test("credentials in a command line of a gated binary are blocked in every spelling", () => {
  for (const command of [
    "kubectl get pods --token=EXAMPLE",
    "kubectl get pods --token EXAMPLE",
    "kubectl get pods --password EXAMPLE",
    "oc get pods --token EXAMPLE",
    "helm list -n kafka --kube-token EXAMPLE",
    "helm list -n kafka --kube-token=EXAMPLE",
    "helm upgrade r ./chart --set auth.password=EXAMPLE",
    "helm upgrade r ./chart --set-string auth.password=EXAMPLE",
    "helm upgrade r ./chart --set auth.token=EXAMPLE",
    "helm upgrade r ./chart --set Auth.SECRET=EXAMPLE",
    "kubectl get pods --client-credential-file x",
    "kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users --entity-name alice --add-config 'SCRAM-SHA-512=[password=EXAMPLE]'",
    "kafka-topics.sh --bootstrap-server localhost:9092 --list --command-config-password x",
    "kubectl create token my-service-account -n kafka",
    "oc create token my-service-account",
  ]) assert.equal(classifyShell(command).kind, "block", command);
  // Over-refusal of a flag that merely contains the word is accepted.
  assert.equal(classifyShell("kubectl get pods --token-ttl=5").kind, "block");
});

test("a command for a binary the gate does not cover is left alone, even with credential words", () => {
  for (const command of ['git commit -m "token=abc"', "gh auth login --with-token", "node src/cli.mjs triage --token-ttl 5", "FOO=password=1 ls"]) {
    const result = classifyShell(command);
    assert.equal(result.kind, "read", command);
    assert.equal(result.allow, true, command);
  }
});

test("mcp tool arguments are inspected at any depth", () => {
  const tool = "mcp__brokers__list_topics";
  assert.equal(classifyTool(tool).allow, true);
  assert.equal(classifyTool(tool, undefined).allow, true);
  assert.equal(classifyTool(tool, null).allow, true);
  assert.equal(classifyTool(tool, { prefix: "orders" }).allow, true);
  for (const args of [
    { password: "EXAMPLE" },
    { Token: "EXAMPLE" },
    { options: { auth: { client_secret: "EXAMPLE" } } },
    { list: [{ credentials: "EXAMPLE" }] },
    { subject: "orders-value; echo done" },
    { subject: "a && b" },
    { subject: "a | b" },
    { subject: "$(whoami)" },
    { subject: "a > b" },
    { subject: "line one\nline two" },
    { config: "auth.password=EXAMPLE" },
    { flags: ["--token", "EXAMPLE"] },
    { note: "run it with --password now" },
  ]) {
    const result = classifyTool(tool, args);
    assert.equal(result.kind, "block", JSON.stringify(args));
    assert.equal(result.allow, false);
  }
  assert.equal(classifyTool(tool, { tokenizer: "x" }).kind, "block", "a key that contains token is a credential key");
  // A value that only mentions the word is fine.
  assert.equal(classifyTool(tool, { limit: 5, note: "a token of thanks" }).allow, true);
});

test("an mcp tool that reads secrets or runs code is blocked by name", () => {
  for (const tool of ["get_secret", "list_secrets", "exec_in_broker", "attach_to_pod", "debug_broker", "run_exec"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).kind, "block", tool);
  }
  assert.equal(classifyTool("mcp__brokers__execute_query").kind, "confirm", "execute is not exec");
});

test("ownership redirect: deleting a PersistentVolumeClaim is R2, managed or not", () => {
  for (const command of [
    "kubectl delete pvc data-0-my-cluster-broker-0 -n kafka",
    "kubectl delete pvcs -l strimzi.io/cluster=my-cluster",
    "kubectl delete persistentvolumeclaim data-0",
    "kubectl delete PersistentVolumeClaims data-0",
    "kubectl delete pvc/data-0 -n kafka",
    "kubectl delete pod/x pvc/data-0",
    "kubectl delete --some-flag value pvc data-0-my-cluster-broker-0",
    "kubectl delete --some-flag value pod x pvc",
    "kubectl delete pods,pvc -l app=x",
    "kubectl -n kafka delete pvc data-0",
    "oc delete pvc data-0",
    "FOO=1 kubectl delete pvc data-0",
  ]) {
    for (const gitopsManaged of [false, true]) {
      const redirect = ownershipRedirect(command, { gitopsManaged });
      assert.equal(redirect?.invariant, "ksre:ownership-invariant/R2", command);
      assert.match(redirect.target, /KafkaNodePool or Kafka custom resource/);
    }
  }
  assert.equal(ownershipRedirect("kubectl delete pod x"), null);
  assert.equal(ownershipRedirect("kubectl get pvc"), null);
  assert.equal(ownershipRedirect("kubectl annotate pvc data-0 a=b"), null);
});

test("ownership redirect: R3 applies to Strimzi resources and files only when the environment is GitOps-managed", () => {
  const managed = { gitopsManaged: true, gitopsController: "argocd" };
  for (const command of [
    "kubectl patch kafka my-cluster -n kafka --type merge -p {}",
    "kubectl edit kafka my-cluster",
    "kubectl apply -f kafka.yaml",
    "kubectl apply --filename=kafka.yaml",
    "kubectl apply -k overlays/lab",
    "kubectl replace -f kafka.yaml",
    "kubectl create -f kafka.yaml",
    "kubectl delete -f kafka.yaml",
    "kubectl delete kafkatopic orders -n kafka",
    "kubectl delete kafkatopics.kafka.strimzi.io orders",
    "kubectl delete kafka.kafka.strimzi.io/my-cluster",
    "kubectl scale kafkanodepool broker --replicas=3",
    "kubectl scale --replicas 3 knp/broker",
    "kubectl set resources kafkaconnect my-connect --limits=cpu=1",
    "kubectl patch kafkauser alice --type merge -p {}",
    "kubectl patch kafkaconnector c --type merge -p {}",
    "kubectl patch kafkamirrormaker2 m --type merge -p {}",
    "kubectl patch kafkabridge b --type merge -p {}",
    "oc patch kafka my-cluster --type merge -p {}",
  ]) {
    const redirect = ownershipRedirect(command, managed);
    assert.equal(redirect?.invariant, "ksre:ownership-invariant/R3", command);
    assert.match(redirect.target, /pull request in the GitOps repository reconciled by argocd/);
    assert.equal(ownershipRedirect(command, { gitopsManaged: false }), null, `${command} is free on an unmanaged environment`);
    assert.equal(ownershipRedirect(command), null, `${command} with no options`);
  }
  assert.match(ownershipRedirect("kubectl edit kafka x", { gitopsManaged: true }).target, /reconciled by the GitOps controller/);
  // annotate and label stay free, and KafkaRebalance is not on the list.
  assert.equal(ownershipRedirect("kubectl annotate kafka my-cluster strimzi.io/pause-reconciliation=true", managed), null);
  assert.equal(ownershipRedirect("kubectl label kafka my-cluster a=b", managed), null);
  assert.equal(ownershipRedirect("kubectl annotate kafkarebalance r strimzi.io/rebalance=approve", managed), null);
  assert.equal(ownershipRedirect("kubectl patch kafkarebalance r --type merge -p {}", managed), null);
  assert.equal(ownershipRedirect("kubectl patch pod x --type merge -p {}", managed), null);
  assert.equal(ownershipRedirect("kubectl get kafka -f x", managed), null);
});

test("ownership redirect: an unknown flag with a separate value cannot hide the resource", () => {
  const managed = { gitopsManaged: true };
  assert.equal(ownershipRedirect("kubectl patch --some-flag value kafka my-cluster --type merge -p {}", managed)?.invariant, "ksre:ownership-invariant/R3");
  assert.equal(ownershipRedirect("kubectl delete --some-flag value statefulset my-cluster-broker")?.invariant, "harness:operator-managed-workload");
  assert.equal(ownershipRedirect("kubectl rollout restart --some-flag value sts/my-cluster-broker")?.invariant, "harness:operator-managed-workload");
  assert.equal(ownershipRedirect("kubectl set --some-flag value env kafka/my-cluster A=b", managed)?.invariant, "ksre:ownership-invariant/R3");
  // The accepted over-refusal: a pod named like a kind is redirected too.
  assert.equal(ownershipRedirect("kubectl delete pod pvc")?.invariant, "ksre:ownership-invariant/R2");
});

test("ownership redirect: a StatefulSet or StrimziPodSet belongs to the operator, managed or not", () => {
  for (const command of [
    "kubectl delete statefulset my-cluster-broker",
    "kubectl delete sts my-cluster-broker",
    "kubectl patch sts/my-cluster-broker --type merge -p {}",
    "kubectl scale --replicas=0 statefulsets my-cluster-broker",
    "kubectl edit strimzipodset my-cluster-broker",
    "kubectl delete strimzipodsets.core.strimzi.io my-cluster-broker",
    "kubectl delete sps my-cluster-broker",
    "kubectl rollout restart statefulset my-cluster-broker",
    "kubectl rollout restart sts/my-cluster-broker -n kafka",
    "oc delete sts my-cluster-broker",
  ]) {
    for (const gitopsManaged of [false, true]) {
      const redirect = ownershipRedirect(command, { gitopsManaged });
      assert.equal(redirect?.invariant, "harness:operator-managed-workload", command);
      assert.match(redirect.target, /manual-rolling-update/);
    }
  }
  assert.equal(ownershipRedirect("kubectl annotate sts my-cluster-broker a=b", { gitopsManaged: true }), null);
  assert.equal(ownershipRedirect("kubectl rollout status sts/my-cluster-broker"), null);
  assert.equal(ownershipRedirect("kubectl rollout restart deployment/x"), null);
  assert.equal(ownershipRedirect("kubectl get sts"), null);
  assert.equal(ownershipRedirect("helm upgrade r ./chart", { gitopsManaged: true }), null);
  assert.equal(ownershipRedirect("kafka-topics.sh --delete --topic t", { gitopsManaged: true }), null);
  assert.equal(ownershipRedirect(42), null);
});
