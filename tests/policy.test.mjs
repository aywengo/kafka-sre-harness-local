import assert from "node:assert/strict";
import test from "node:test";
import { enforceTool, listEnvironments } from "../src/environments.mjs";
import { CANONICAL_VERIFIER_SERVER, WORKLOAD_KINDS, WORKLOAD_REDIRECTS, classifyShell, classifyTool, commandTarget, mcpRegistrationProblem, ownershipRedirect, toolServer, workloadRedirect } from "../src/policy.mjs";

// The two workload invariants of the pinned ontology (operational/ownership.yaml, 0.4.0).
const R4 = "ksre:ownership-invariant/R4";
const R5 = "ksre:ownership-invariant/R5";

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
    "kubectl create -f configmap.yaml",
    "kubectl create --filename=configmap.yaml",
    "kubectl create -k overlays/lab",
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
    "kubectl create configmap x",
    "kubectl create job x --image=busybox -- sh -c id",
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
  for (const tool of ["execute_query", "run_command", "execute_command", "shell", "open_shell", "ssh_to_broker", "rsh_pod", "run_script", "exec_script"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).kind, "block", tool);
  }
  assert.equal(classifyTool("mcp__brokers__list_topics").allow, true);
});

test("command, script and code block a tool name only together with run or eval", () => {
  for (const tool of ["run_command", "run_script", "eval_code", "run_code", "eval_script", "execute_command"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).kind, "block", tool);
  }
  for (const tool of ["get_commands", "get_schema_by_command_id", "get_commands_help", "list_scripts", "get_code_owner"]) {
    assert.equal(classifyTool(`mcp__brokers__${tool}`).allow, true, tool);
  }
});

test("more MCP arguments that carry a credential, a Secret or a shell fragment are blocked", () => {
  const tool = "mcp__brokers__get_schema";
  for (const args of [
    { resource: "secrets.v1" },
    { resource: "secret" },
    { auth: "Basic EXAMPLE" },
    { header: "Bearer EXAMPLE" },
    { cookie: "a=b" },
    { auth: "x" },
    { cred: "x" },
    { credentials: "x" },
    { url: "https://user:EXAMPLE@example.invalid" },
    { url: "https://user@example.invalid/x" },
    { "a;b": 1 },
    { nested: { "a|b": 1 } },
    { apiKey: "x" },
  ]) {
    assert.equal(classifyTool(tool, args).kind, "block", JSON.stringify(args));
  }
  for (const args of [
    { subject: "orders-value" },
    { author: "jane" },
    { url: "https://example.invalid/x" },
    { note: "basically fine" },
    { resource: "secretary" },
  ]) {
    assert.equal(classifyTool(tool, args).allow, true, JSON.stringify(args));
  }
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
  assert.equal(ownershipRedirect("kubectl delete --some-flag value statefulset my-cluster-broker")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl rollout restart --some-flag value sts/my-cluster-broker")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl delete --some-flag value strimzipodset my-cluster-broker")?.invariant, R5);
  assert.equal(ownershipRedirect("kubectl set --some-flag value env kafka/my-cluster A=b", managed)?.invariant, "ksre:ownership-invariant/R3");
  // The accepted over-refusal: a pod named like a kind is redirected too.
  assert.equal(ownershipRedirect("kubectl delete pod pvc")?.invariant, "ksre:ownership-invariant/R2");
});

test("ownership redirect: a StatefulSet is R4 and a StrimziPodSet is R5, managed or not", () => {
  for (const [command, invariant] of [
    ["kubectl delete statefulset my-cluster-broker", R4],
    ["kubectl delete sts my-cluster-broker", R4],
    ["kubectl patch sts/my-cluster-broker --type merge -p {}", R4],
    ["kubectl scale --replicas=0 statefulsets my-cluster-broker", R4],
    ["kubectl edit strimzipodset my-cluster-broker", R5],
    ["kubectl delete strimzipodsets.core.strimzi.io my-cluster-broker", R5],
    ["kubectl delete sps my-cluster-broker", R5],
    ["kubectl rollout restart statefulset my-cluster-broker", R4],
    ["kubectl rollout restart sts/my-cluster-broker -n kafka", R4],
    ["oc delete sts my-cluster-broker", R4],
  ]) {
    for (const gitopsManaged of [false, true]) {
      const redirect = ownershipRedirect(command, { gitopsManaged });
      assert.equal(redirect?.invariant, invariant, command);
      assert.match(redirect.target, /manual-rolling-update/);
    }
  }
  assert.equal(R4, "ksre:ownership-invariant/R4");
  assert.equal(R5, "ksre:ownership-invariant/R5");
});

test("ownership redirect: every prohibited verb of R4 and R5, in every spelling of the kind, with the owner each names", () => {
  // The prohibited verbs of both invariants in operational/ownership.yaml at the pinned ontology commit.
  const verbs = {
    delete: (kind) => `kubectl delete ${kind} my-cluster-broker -n kafka`,
    deletecollection: (kind) => `kubectl deletecollection ${kind} -n kafka`,
    patch: (kind) => `kubectl patch ${kind} my-cluster-broker -n kafka --type merge -p {}`,
    edit: (kind) => `kubectl edit ${kind} my-cluster-broker -n kafka`,
    scale: (kind) => `kubectl scale ${kind} my-cluster-broker -n kafka --replicas=2`,
    apply: (kind) => `kubectl apply ${kind} my-cluster-broker -n kafka`,
    replace: (kind) => `kubectl replace ${kind} my-cluster-broker -n kafka`,
    set: (kind) => `kubectl set env ${kind}/my-cluster-broker -n kafka A=b`,
    rollout: (kind) => `kubectl rollout restart ${kind} my-cluster-broker -n kafka`,
    update: (kind) => `kubectl update ${kind} my-cluster-broker -n kafka`,
  };
  const kinds = {
    [R4]: ["statefulset", "statefulsets", "sts", "StatefulSet", "statefulsets.apps", "sts/my-cluster-broker"],
    [R5]: ["strimzipodset", "strimzipodsets", "sps", "StrimziPodSet", "strimzipodsets.core.strimzi.io", "sps/my-cluster-broker"],
  };
  for (const [invariant, spellings] of Object.entries(kinds)) {
    for (const spelling of spellings) {
      for (const [verb, build] of Object.entries(verbs)) {
        const command = build(spelling.split("/")[0]);
        for (const gitopsManaged of [false, true]) {
          const redirect = ownershipRedirect(command, { gitopsManaged });
          assert.equal(redirect?.invariant, invariant, `${verb}: ${command}`);
          assert.deepEqual(Object.keys(redirect).sort(), ["invariant", "reason", "target"], command);
        }
      }
      // The kind/name form of the same kind.
      if (spelling.includes("/")) assert.equal(ownershipRedirect(`kubectl delete ${spelling}`)?.invariant, invariant, spelling);
    }
  }
  const r4 = ownershipRedirect("kubectl scale statefulset my-cluster-kafka -n kafka --replicas=2");
  assert.match(r4.target, /^the owning Strimzi Kafka custom resource, or its KafkaNodePool/);
  assert.match(r4.reason, /StatefulSet/);
  assert.doesNotMatch(r4.reason, /StrimziPodSet/);
  const r5 = ownershipRedirect("kubectl delete strimzipodset my-cluster-broker -n kafka");
  assert.match(r5.target, /^the owning Strimzi KafkaNodePool custom resource, or its Kafka custom resource/);
  assert.match(r5.reason, /StrimziPodSet/);
  // The first workload a command names decides, and a raw path counts as one.
  assert.equal(ownershipRedirect("kubectl delete sts,sps -n kafka --all")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl delete sps,sts -n kafka --all")?.invariant, R5);
  assert.equal(ownershipRedirect("kubectl replace --raw /apis/apps/v1/namespaces/kafka/statefulsets/b")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl replace --raw /apis/core.strimzi.io/v1beta2/namespaces/kafka/strimzipodsets/b")?.invariant, R5);
  // The harness-local id is gone: both workloads name an ontology invariant.
  for (const command of ["kubectl delete sts x", "kubectl delete sps x"]) {
    assert.match(ownershipRedirect(command).invariant, /^ksre:ownership-invariant\/R[45]$/);
  }
  // A returned redirect is the caller's own copy: changing it does not change the next answer.
  r4.invariant = "changed";
  assert.equal(ownershipRedirect("kubectl delete sts x").invariant, R4);
  assert.equal(Object.isFrozen(WORKLOAD_REDIRECTS), true);
  assert.equal(workloadRedirect(["pod", "configmap"]), null);
  assert.deepEqual([...WORKLOAD_KINDS].sort(), ["sps", "statefulset", "statefulsets", "strimzipodset", "strimzipodsets", "sts"]);
});

test("ownership redirect: a read, an annotate and a label of a workload are not redirected", () => {
  for (const kind of ["sts", "statefulset", "sps", "strimzipodset"]) {
    for (const command of [
      `kubectl get ${kind} -n kafka`,
      `kubectl describe ${kind} my-cluster-broker -n kafka`,
      `kubectl rollout status ${kind}/my-cluster-broker -n kafka`,
      `kubectl rollout history ${kind}/my-cluster-broker -n kafka`,
      `kubectl annotate ${kind} my-cluster-broker -n kafka a=b`,
      `kubectl label ${kind} my-cluster-broker -n kafka a=b`,
    ]) {
      for (const gitopsManaged of [false, true]) assert.equal(ownershipRedirect(command, { gitopsManaged }), null, command);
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

const kind = (command) => classifyShell(command).kind;
const klass = (command) => classifyShell(command).actionClass;

test("words after -- are still read for a Secret and for the kind checks", () => {
  assert.equal(kind("kubectl --context prod-strimzi -n kafka get -o yaml -- secret my-cluster-cluster-ca-cert"), "block");
  assert.equal(kind("kubectl describe -- secrets"), "block");
  assert.equal(ownershipRedirect("kubectl --context kind-lab -n kafka scale --replicas=0 -- sts/my-cluster-broker")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl rollout restart -- sts/x")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl patch --type merge -p {} -- sts my-cluster-broker")?.invariant, R4);
  assert.equal(ownershipRedirect("kubectl patch --type merge -p {} -- sps my-cluster-broker")?.invariant, R5);
  assert.equal(ownershipRedirect("kubectl -n kafka patch --type merge -p {} -- kafka my-cluster", { gitopsManaged: true })?.invariant, "ksre:ownership-invariant/R3");
  assert.equal(ownershipRedirect("kubectl -n kafka patch --type merge -p {} -- kafka my-cluster", { gitopsManaged: false }), null);
  assert.equal(ownershipRedirect("kubectl delete -- pvc data-0")?.invariant, "ksre:ownership-invariant/R2");
});

test("a repeated or overridden target flag makes the target ambiguous", () => {
  const ambiguous = (command) => commandTarget(command).ambiguous;
  for (const command of [
    "kubectl --context kind-lab --context prod-strimzi -n kafka annotate pod x a=b",
    "kubectl --context=kind-lab --context=prod-strimzi annotate pod x a=b",
    "kubectl --context kind-lab --context=prod-strimzi annotate pod x a=b",
    "oc --context a --context b delete pod x",
    "kubectl -n kafka -n other annotate pod x a=b",
    "kubectl -n kafka --namespace=other annotate pod x a=b",
    "kubectl --namespace kafka --namespace other annotate pod x a=b",
    "kubectl -n kafka -nother annotate pod x a=b",
    "kubectl --context kind-lab --cluster prod annotate pod x a=b",
    "kubectl --context kind-lab --server https://127.0.0.1:6443 annotate pod x a=b",
    "kubectl --context kind-lab -s https://127.0.0.1:6443 annotate pod x a=b",
    "kubectl --context kind-lab --kubeconfig other.yaml annotate pod x a=b",
    "helm --kube-context a --kube-context b upgrade r ./chart",
    "helm --kube-context a --kube-apiserver https://127.0.0.1:6443 upgrade r ./chart",
    "helm --kube-context a --kubeconfig other.yaml upgrade r ./chart",
    "helm --kube-context a -n x -n y upgrade r ./chart",
    "kafka-topics.sh --bootstrap-server a:9092 --bootstrap-server b:9092 --delete --topic t",
    "kafka-topics.sh --bootstrap-server=a:9092 --bootstrap-server b:9092 --delete --topic t",
    "kafka-topics.sh --bootstrap-server a:9092 --bootstrap-controller b:9093 --delete --topic t",
    "env kubectl --context a --context b delete pod x",
  ]) assert.match(ambiguous(command) ?? "", /\S/, command);
  for (const command of [
    "kubectl --context kind-lab -n kafka annotate pod x a=b",
    "kubectl --context=kind-lab --namespace=kafka annotate pod x a=b",
    "helm --kube-context a -n kafka upgrade r ./chart",
    "kafka-topics.sh --bootstrap-server a:9092 --delete --topic t",
    "kubectl --context kind-lab create job x --image=y -- sh -n 5 -n 6",
  ]) assert.equal(ambiguous(command), undefined, command);
  assert.equal(commandTarget("kubectl --context kind-lab --context prod-strimzi -n kafka get pods").kubeContext, "kind-lab");
});

test("a flag the gate does not know in front of the verb or subcommand makes the call destructive", () => {
  for (const command of [
    "kubectl --context prod-strimzi --profile-output get delete pod x -n kafka",
    "kubectl --context prod-strimzi --field-manager f get delete pod x -n kafka",
    "kubectl --context prod-strimzi --template t get delete pod x -n kafka",
    "kubectl --context prod-strimzi rollout --profile-output status restart sts/x -n kafka",
    "kubectl --context prod-strimzi rollout --field-manager f status restart sts/x -n kafka",
    "kubectl --context prod-strimzi rollout --template t status restart sts/x -n kafka",
    "kubectl --context prod-strimzi auth --profile-output can-i get pods",
    "oc --context prod-strimzi --profile-output get delete pod x",
    "helm --kube-context kind-lab --kube-tls-server-name status uninstall my-release -n kafka",
    "helm --kube-context kind-lab --content-cache c status uninstall my-release -n kafka",
    "helm repo --profile-output list",
  ]) {
    const result = classifyShell(command);
    assert.equal(result.kind, "confirm", command);
    assert.equal(result.actionClass, "destructive", command);
  }
  // Known flags, booleans and --flag=value forms do not hide the verb.
  assert.equal(classifyShell("kubectl --context a -n kafka get pods").allow, true);
  assert.equal(classifyShell("kubectl --insecure-skip-tls-verify get pods").allow, true);
  assert.equal(classifyShell("kubectl --profile-output=x get pods").allow, true);
  assert.equal(classifyShell("kubectl rollout status sts/x").allow, true);
  assert.equal(classifyShell("kubectl auth can-i get pods").allow, true);
  assert.equal(classifyShell("helm --debug --kube-context a status r").allow, true);
  assert.equal(classifyShell("helm repo list").allow, true);
  // The unknown flag does not hide what is blocked anyway.
  assert.equal(kind("kubectl --profile-output exec my-cluster-broker-0 -- ls"), "block");
  assert.equal(kind("kubectl --profile-output get secret x"), "block");
  // And a redirect still matches.
  assert.equal(ownershipRedirect("kubectl --profile-output delete pvc data-0")?.invariant, "ksre:ownership-invariant/R2");
});

test("shell spellings of a gated binary are still gated", () => {
  for (const command of [
    "k\\ubectl delete pod x -n kafka",
    "Kubectl delete pod x",
    "KUBECTL.EXE delete pod x",
    "env kubectl delete pod x",
    "env -i FOO=bar kubectl delete pod x",
    "env FOO=bar kubectl delete pod x",
    "timeout 30 kubectl delete pod x",
    "timeout -s KILL 30 kubectl delete pod x",
    "command kubectl delete pod x",
    "exec kubectl delete pod x",
    "sudo kubectl delete pod x",
    "sudo -u root kubectl delete pod x",
    "doas kubectl delete pod x",
    "nohup kubectl delete pod x",
    "time kubectl delete pod x",
    "nice kubectl delete pod x",
    "nice -n 5 kubectl delete pod x",
    "watch kubectl delete pod x",
    "watch -n 2 kubectl delete pod x",
    "stdbuf -oL kubectl delete pod x",
    "setsid kubectl delete pod x",
    "sudo env FOO=bar timeout 30 kubectl delete pod x",
    "bash -c 'kubectl delete pod x'",
    "sh -c \"kubectl delete pod x\"",
    "zsh -c 'kubectl delete pod x'",
    "bash -lc 'kubectl delete pod x'",
    "env helm uninstall r",
    "env kafka-topics.sh --bootstrap-server x --delete --topic t",
  ]) {
    assert.equal(classifyShell(command).actionClass, "destructive", command);
  }
  // xargs and parallel add arguments when they run, so a gated command behind them is a block, not a delete.
  for (const command of ["xargs kubectl delete pod", "xargs -n 1 kubectl delete pod"]) {
    assert.equal(kind(command), "block", command);
  }
  assert.equal(klass("env kubectl annotate pod x a=b"), "write");
  assert.equal(classifyShell("env kubectl get pods").allow, true);
  assert.equal(classifyShell("bash -c 'kubectl get pods'").allow, true);
  assert.equal(classifyShell("command -v kubectl").allow, true);
  assert.equal(kind("bash -c 'kubectl get secret x'"), "block");
  assert.equal(kind("sudo kubectl exec pod -- ls"), "block");
  assert.equal(kind("bash -c \"{kubectl,} get pods\""), "block", "a fragment inside the -c string");
  assert.equal(kind("bash -c 'kubectl get pods; rm x'"), "block");
  // A wrapper followed by words the gate cannot line up, one of them a gated binary, is destructive.
  for (const command of ["env FOO=bar notathing kubectl get pods", "nohup sh script.sh kubectl", "timeout 30 foo kubectl delete pod x"]) {
    assert.equal(klass(command), "destructive", command);
  }
  // A gated name as an ordinary argument of something else is not gated.
  for (const command of ["grep kubectl README.md", 'git commit -m "kubectl delete handling"', "echo kubectl delete pod x", "ls kafka-topics.sh"]) {
    assert.equal(classifyShell(command).allow, true, command);
  }
  // PowerShell: a backslash is a path separator.
  assert.equal(classifyShell("C:\\tools\\kubectl.exe get pods").allow, true);
  assert.equal(klass("C:\\tools\\kubectl.exe delete pod x"), "destructive");
  assert.equal(kind("C:\\tools\\kubectl.exe get secret x"), "block");
  // Arguments of a gated binary are read without their backslashes.
  assert.equal(kind("kubectl get secre\\t x -n kafka"), "block");
  assert.equal(kind("kubectl get sec\\rets"), "block");
});

test("brace expansion and ANSI-C quoting are shell fragments, and quoted braces are not", () => {
  for (const command of ["{kubectl,} delete pod x -n kafka", "kubectl get $'secrets' -n kafka", "kubectl get {secrets,} -n kafka", "echo {a,b}", "echo {1..3}", "echo $'x'", "echo pre{a,b}post", "echo {a,{b,c}}"]) {
    assert.equal(kind(command), "block", command);
  }
  for (const command of [
    "git stash show stash@{0}",
    "echo '{a,b}'",
    'echo "{a,b}"',
    "kubectl patch kafka x -n kafka --type merge -p '{\"a\":1,\"b\":2}'",
    "kubectl patch kafka x -n kafka --type merge -p {}",
    "echo {a}",
  ]) {
    assert.notEqual(kind(command), "block", command);
  }
  assert.equal(kind("kubectl patch kafka x -n kafka --type merge -p '{\"a\":1,\"b\":2}'"), "confirm");
});

test("every kafka-* binary is a Kafka admin tool except this harness's own, and a read needs a read flag", () => {
  for (const command of [
    "kafka-delete-records.sh --bootstrap-server x:9092 --offset-json-file f.json",
    "kafka-transactions.sh --bootstrap-server x:9092 abort --topic t --partition 0 --transactional-id id",
    "kafka-leader-election.sh --bootstrap-server x:9092 --election-type preferred --all-topic-partitions",
    "kafka-reassign-partitions.sh --bootstrap-server x:9092 --cancel --reassignment-json-file f.json",
    "kafka-topics.sh --bootstrap-server x:9092",
    "kafka-topics.sh --bootstrap-controller x:9093 --list",
    "kafka-topics.bat --bootstrap-server x:9092 --topic t",
    "kafka-console-consumer.sh --bootstrap-server x:9092 --topic t",
    "KAFKA-DELETE-RECORDS.SH --bootstrap-server x:9092",
    "/opt/kafka/bin/kafka-delete-records.sh --bootstrap-server x:9092",
  ]) {
    assert.equal(klass(command), "destructive", command);
  }
  for (const command of [
    "kafka-topics.sh --bootstrap-server x:9092 --list",
    "kafka-topics.sh --bootstrap-server x:9092 --describe --topic t",
    "kafka-consumer-groups.sh --bootstrap-server x:9092 --describe --group g",
    "kafka-configs.sh --bootstrap-server x:9092 --describe --entity-type topics --entity-name t",
    "kafka-reassign-partitions.sh --bootstrap-server x:9092 --verify --reassignment-json-file f.json",
    "kafka-topics.bat --bootstrap-server x:9092 --list",
    "kafka-sre --help",
    "kafka-sre.sh status",
    "kafka-sre-harness-local-cli status",
  ]) {
    assert.equal(classifyShell(command).allow, true, command);
  }
});

test("rsh and rsync are blocked, and create is a write only from a file", () => {
  for (const command of ["oc rsh my-cluster-broker-0", "oc rsync ./a my-cluster-broker-0:/b", "kubectl rsh x", "oc --context a -n kafka rsh x"]) {
    assert.equal(kind(command), "block", command);
  }
  assert.equal(klass("kubectl create job x --image=busybox -- sh -c id"), "destructive");
  assert.equal(klass("kubectl create job x --image=busybox -- sh -f x"), "destructive", "-f after -- is not kubectl's");
  assert.equal(klass("kubectl create -f job.yaml"), "write");
  assert.equal(klass("kubectl create -Rf ./manifests"), "write");
});

test("an MCP argument that names a Secret or carries a credential is blocked, and an ordinary registry read is not", () => {
  const tool = "mcp__schema_registry__get_schema";
  for (const args of [
    { kind: "Secret", name: "x" },
    { resource: "secrets" },
    { resource: "SECRET" },
    { path: "secret/my-cluster-cluster-ca" },
    { path: "secrets/my-cluster-cluster-ca" },
    { url: "/api/v1/namespaces/kafka/secrets/x" },
    { headers: { Authorization: "Bearer EXAMPLE" } },
    { authorization: "x" },
    { apiKey: "EXAMPLE" },
    { api_key: "EXAMPLE" },
    { "api-key": "EXAMPLE" },
    { nested: [{ passphrase: "EXAMPLE" }] },
    { privateKey: "EXAMPLE" },
    { private_key: "EXAMPLE" },
    { bearer: "EXAMPLE" },
    { config: "password: EXAMPLE" },
    { config: "token = EXAMPLE" },
    { config: "Secret:x" },
    { header: "Bearer abc" },
    { header: "  bearer abc" },
  ]) {
    assert.equal(classifyTool(tool, args).kind, "block", JSON.stringify(args));
  }
  for (const args of [
    { subject: "orders-value" },
    { subject: "orders-value", version: "latest" },
    { subject: "secrets-value" },
    { note: "a token of thanks" },
    { schema: '{"type":"record","name":"R","fields":[{"name":"token","type":"string"}]}' },
    { schema: '{"type":"record","fields":[{"name":"user","type":"string","doc":"the \\"token\\": opaque"}]}' },
  ]) {
    assert.equal(classifyTool(tool, args).allow, true, JSON.stringify(args));
  }
});

test("helm get that prints credential values is blocked", () => {
  for (const sub of ["values", "all", "manifest", "hooks"]) {
    assert.equal(kind(`helm get ${sub} my-release -n kafka`), "block", sub);
    assert.equal(kind(`helm --debug -n kafka get ${sub} my-release`), "block", sub);
    assert.equal(kind(`env helm get ${sub} my-release`), "block", sub);
  }
  assert.equal(kind("helm --profile-output get values my-release"), "block", "an unknown flag does not hide it");
  for (const sub of ["notes", "metadata"]) assert.equal(classifyShell(`helm get ${sub} my-release -n kafka`).allow, true, sub);
  assert.equal(classifyShell("helm list -n kafka").allow, true);
  assert.equal(classifyShell("helm status my-release").allow, true);
});

test("ownership redirect: a file flag in any spelling, and the short names, on a GitOps-managed environment", () => {
  const managed = { gitopsManaged: true };
  for (const command of [
    "kubectl apply -Rf ./manifests -n kafka",
    "kubectl apply -fR ./manifests",
    "kubectl patch -f kafka.yaml --type merge -p {}",
    "kubectl annotate -f kafka.yaml a=b",
    "kubectl label -f kafka.yaml a=b",
    "kubectl scale -f kafka.yaml --replicas=1",
    "kubectl apply -f=kafka.yaml",
    "kubectl apply -fkafka.yaml",
    "kubectl apply -k overlays/lab",
    "kubectl apply --filename kafka.yaml",
    "kubectl apply --kustomize=overlays/lab",
    "kubectl patch kb my-bridge --type merge -p {}",
    "kubectl delete kb my-bridge",
  ]) {
    assert.equal(ownershipRedirect(command, managed)?.invariant, "ksre:ownership-invariant/R3", command);
    assert.equal(ownershipRedirect(command, { gitopsManaged: false }), null, `${command} unmanaged`);
  }
  assert.equal(ownershipRedirect("kubectl annotate pod x a=b", managed), null);
  assert.equal(ownershipRedirect("kubectl label pod x a=b -n kafka", managed), null);
  assert.equal(ownershipRedirect("kubectl annotate kafka my-cluster a=b", managed), null);
  assert.equal(ownershipRedirect("kubectl annotate kafkarebalance r a=b", managed), null);
  assert.equal(ownershipRedirect("kubectl get -f kafka.yaml", managed), null, "a read");
  assert.equal(ownershipRedirect("kubectl get pods -n kafka -l app=x", managed), null);
});

test("a Secret is blocked even where a redirect also matches", () => {
  assert.equal(kind("kubectl delete pvc,secret x -n kafka"), "block");
  assert.equal(kind("kubectl delete secret,pvc x -n kafka"), "block");
  assert.equal(kind("kubectl delete -- pvc secret x"), "block");
  assert.equal(ownershipRedirect("kubectl delete pvc,secret x -n kafka")?.invariant, "ksre:ownership-invariant/R2");
});

test("a get or describe from a file is blocked, because the gate cannot see what the file names", () => {
  for (const command of [
    "kubectl get -f ./thing.yaml -o yaml",
    "kubectl describe -k ./dir",
    "kubectl get --filename ./thing.yaml",
    "kubectl describe --kustomize=./dir",
    "kubectl get -Rf ./dir",
    "kubectl get -f./thing.yaml",
    "oc get -f ./thing.yaml",
  ]) {
    assert.equal(kind(command), "block", command);
    assert.match(classifyShell(command).reason, /name the resource/, command);
  }
  assert.equal(kind("kubectl logs -f my-cluster-broker-0 -n kafka"), "read", "follow, not a file");
  assert.equal(kind("kubectl diff -f ./thing.yaml"), "read");
});

test("a short flag with an attached value is not a file flag", () => {
  for (const command of [
    "kubectl get pods -lapp=kafka -n kafka",
    "kubectl get pods -lkafka=x",
    "kubectl get pods -nkafka",
    "kubectl get pods -ofile",
    "kubectl get pods -lapp=kafka",
  ]) {
    assert.equal(kind(command), "read", command);
  }
  assert.equal(klass("kubectl create -nkafka -f x.yaml"), "write", "-f after an attached value still counts");
  assert.equal(klass("kubectl create -fmanifest.yaml"), "write");
  assert.equal(klass("kubectl create -k ./dir"), "write");
  assert.equal(klass("kubectl create -Rf ./dir"), "write");
  assert.equal(ownershipRedirect("kubectl delete pod -lapp=kafka", { gitopsManaged: true }), null);
  assert.equal(ownershipRedirect("kubectl delete -fmanifest.yaml", { gitopsManaged: true })?.invariant, "ksre:ownership-invariant/R3");
  assert.equal(ownershipRedirect("kubectl delete -Rf ./dir", { gitopsManaged: true })?.invariant, "ksre:ownership-invariant/R3");
});

test("a dollar sign in a gated command is blocked, and in any other command it is not", () => {
  for (const command of [
    "kubectl get $X",
    "kubectl get pods -n $NS",
    "oc get $X",
    "helm list -n $NS",
    "kafka-topics.sh --list --bootstrap-server $B",
    "sudo kubectl get $X",
    "env kubectl get $X",
    "bash -c 'kubectl get $X'",
    "X=$Y kubectl get pods",
  ]) {
    assert.equal(kind(command), "block", command);
  }
  assert.equal(kind("echo $HOME"), "read");
  assert.equal(kind("ls $HOME/work"), "read");
});

test("helm env is blocked, because it prints HELM_KUBETOKEN", () => {
  assert.equal(kind("helm env"), "block");
  assert.equal(kind("helm --debug env"), "block");
  assert.equal(kind("sudo helm env"), "block");
  assert.equal(kind("helm list -n kafka"), "read");
});

test("a variable set in front of a gated command points it somewhere else", () => {
  for (const command of [
    "KUBECONFIG=other.kubeconfig kubectl --context kind-lab -n kafka annotate pod x a=b",
    "env KUBECONFIG=other.kubeconfig kubectl --context kind-lab -n kafka annotate pod x a=b",
    "HELM_KUBECONTEXT=prod helm --kube-context kind-lab upgrade r ./chart",
    "HELM_KUBEAPISERVER=https://x helm upgrade r ./chart",
    "HELM_NAMESPACE=prod helm upgrade r ./chart",
    "FOO=1 KUBECONFIG=x kubectl annotate pod x a=b",
    "sudo env KUBECONFIG=x kubectl annotate pod x a=b",
    "bash -c 'KUBECONFIG=x kubectl annotate pod x a=b'",
  ]) {
    assert.match(commandTarget(command).ambiguous ?? "", /points it at another cluster/, command);
  }
  assert.equal(commandTarget("kubectl --context kind-lab -n kafka annotate pod x a=b").ambiguous, undefined);
  assert.equal(commandTarget("FOO=1 kubectl --context kind-lab annotate pod x a=b").ambiguous, undefined);
  // The read itself is allowed: only a mutation is refused, by decide.
  assert.equal(kind("KUBECONFIG=other.kubeconfig kubectl --context kind-lab -n kafka get pods"), "read");
  // A token in the environment is a credential on the command line, for a read and a change alike.
  for (const command of [
    "HELM_KUBETOKEN=abc helm list",
    "HELM_KUBETOKEN=abc helm upgrade r ./chart",
    "env HELM_KUBETOKEN=abc helm list",
    "TOKEN=abc kubectl get pods",
  ]) {
    assert.equal(kind(command), "block", command);
  }
});

const DELETE = "kubectl --context prod-strimzi -n kafka delete kafka payments";
const isDestructive = (command) => {
  const result = classifyShell(command);
  return result.kind === "confirm" && result.actionClass === "destructive";
};

test("shell flags that take a value do not hide the -c string", () => {
  for (const flags of ["-o posix", "-O extglob", "+o posix", "+O extglob", "--rcfile x", "--init-file x", "--rcfile=x", "-o posix -O extglob"]) {
    assert.ok(isDestructive(`bash ${flags} -c '${DELETE}'`), flags);
  }
  assert.equal(kind("bash -o posix -c 'kubectl --context prod-strimzi -n kafka get pods'"), "read");
  assert.equal(kind("bash -o posix -c 'echo hi'"), "read");
});

test("env -S and --split-string run the command line they hold", () => {
  assert.ok(isDestructive(`env -S '${DELETE}'`));
  assert.ok(isDestructive(`env --split-string='${DELETE}'`));
  assert.ok(isDestructive(`env -S'${DELETE}'`));
  assert.ok(isDestructive(`env FOO=1 -S '${DELETE}'`));
  assert.equal(kind("env -S 'kubectl --context prod-strimzi -n kafka get pods'"), "read");
  assert.match(commandTarget("env -S 'KUBECONFIG=x kubectl annotate pod x a=b'").ambiguous ?? "", /KUBECONFIG/);
});

test("more shells and wrappers are read through", () => {
  for (const prefix of [
    "dash -c", "ksh -c", "fish -c", "pwsh -c", "pwsh -Command", "pwsh -command", "powershell -Command", "powershell -command", "powershell -NoProfile -command",
    "pwsh -ExecutionPolicy Bypass -Command", "busybox sh -c", "sudo bash -c", "zsh -c",
  ]) {
    assert.ok(isDestructive(`${prefix} "${DELETE}"`), prefix);
  }
  for (const prefix of [
    "caffeinate -i", "caffeinate -t 60", "arch -arm64", "arch -x86_64", "ionice -c 3", "ionice -n 7", "flock -x /tmp/lock", "flock /tmp/lock",
    "script -q /dev/null", "chrt 10", "chrt -r 10", "taskset 0x1", "taskset -c 0", "find . -exec", "find . -name x -execdir", "ssh host", "ssh -p 22 host",
    "ssh -i key -l me host",
  ]) {
    const command = prefix.startsWith("find") ? `${prefix} ${DELETE} +` : `${prefix} ${DELETE}`;
    assert.ok(isDestructive(command), command);
  }
  assert.equal(kind("caffeinate -i kubectl --context prod-strimzi -n kafka get pods"), "read");
  assert.equal(kind(`parallel ${DELETE}`), "block", "parallel adds arguments when it runs");
  assert.equal(kind("ssh host kubectl --context prod-strimzi -n kafka get pods"), "read");
  assert.equal(kind("find . -exec kubectl get pods +"), "read");
  assert.equal(kind("find . -name x"), "read");
  assert.equal(kind("flock /tmp/lock kubectl get secret x"), "block", "the wrapped command is classified");
});

test("a shell or wrapper that names a gated binary it cannot line up is destructive, and other commands are left alone", () => {
  for (const command of [
    "sudo python3 helper.py kubectl delete pod x",
    "time python3 helper.py kubectl delete pod x",
    "bash -c 'python3 helper.py kubectl delete pod x'",
    "sh -c 'echo kubectl'",
    "timeout 5 sh -c 'echo kubectl'",
    "nohup make kubectl",
    "env FOO=1 node run.js 'kubectl delete pod x'",
    "xargs echo oc",
    "watch -n 5 echo helm",
    "bash script.sh kafka-topics.sh",
  ]) {
    assert.ok(isDestructive(command), command);
  }
  for (const command of [
    "grep kubectl README.md",
    'git commit -m "kubectl delete handling"',
    "node src/cli.mjs gate -- kubectl delete pod x",
    "echo kubectl delete pod x",
    "command -v kubectl",
    "sudo ls /tmp",
    "bash -c 'echo hi'",
  ]) {
    assert.equal(kind(command), "read", command);
  }
});

test("a variable or a glob in the program word is destructive, for every command", () => {
  for (const command of [
    `$SHELL -c "${DELETE}"`,
    `$BASH -c '${DELETE}'`,
    "/opt/homebrew/bin/kube?tl --context prod-strimzi -n kafka get secret x -o yaml",
    "kubect[l] get pods",
    "kubect* get pods",
    "sudo $X get pods",
    "FOO=1 $X get pods",
    "env $X get pods",
    "echo=1 $HOME/bin/tool",
    "/opt/homebrew/bin/kube?tl get pods",
  ]) {
    assert.ok(isDestructive(command), command);
  }
  for (const command of ["./scripts/start.sh", "node src/cli.mjs triage", "echo $HOME", "ls $HOME/work", "ls *.txt"]) {
    assert.equal(kind(command), "read", command);
  }
});

test("an unquoted ?, * or [ in a gated command is blocked, and a quoted one is not", () => {
  for (const command of [
    "kubectl get secre? x -o yaml",
    "kubectl get secret[s]",
    "kubectl get s*crets",
    "oc get secre? x",
    "helm get val*es r",
    "kafka-topics.sh --list --bootstrap-server b:9092 --topic t*",
    "sudo kubectl get secre? x",
    "bash -c 'kubectl get secre? x'",
    'bash -c "kubectl get s*crets"',
    "kubectl get pods -l app=k?fka",
    "kubectl get pods -o jsonpath={.items[*].metadata.name}",
  ]) {
    assert.equal(kind(command), "block", command);
  }
  for (const command of [
    "kubectl get pods -o jsonpath='{.items[*].metadata.name}'",
    'kubectl get pods -o jsonpath="{.items[*].metadata.name}"',
    "kubectl get pods -o custom-columns='NAME:.metadata.name'",
    "kubectl get pods -o custom-columns=NAME:.metadata.name",
    "bash -c \"kubectl get pods -o jsonpath='{.items[*].metadata.name}'\"",
    "kubectl get pods -n kafka",
    "ls *.txt",
    "echo secre?",
  ]) {
    assert.equal(kind(command), "read", command);
  }
});

test("a credential-like word in a flag name or a name=value pair is blocked on a command line", () => {
  for (const command of [
    "helm --kube-context kind-lab upgrade r ./c -n kafka --set auth.apiKey=EXAMPLE",
    "helm upgrade r ./c --set api_key=x",
    "helm upgrade r ./c --set api-key=x",
    "helm upgrade r ./c --set tls.passphrase=x",
    "helm upgrade r ./c --set a.bearer=x",
    "helm upgrade r ./c --set a.authorization=x",
    "helm upgrade r ./c --set a.privateKey=x",
    "helm upgrade r ./c --api-key x",
    "kubectl get pods --api-key=x",
    "kubectl get pods --passphrase x",
    "kubectl get pods --bearer x",
    "kubectl get pods --authorization x",
    "kubectl get pods --private-key x",
    "kafka-topics.sh --list --bootstrap-server b:9092 --api-key=x",
  ]) {
    assert.equal(kind(command), "block", command);
  }
  assert.equal(kind("helm upgrade r ./c --set replicas=3"), "confirm");
});

test("HOME moves the default kubeconfig, and a percent-encoded word can hide a Secret path", () => {
  assert.match(commandTarget("HOME=/tmp/x kubectl --context kind-lab -n kafka annotate pod x a=b").ambiguous ?? "", /HOME/);
  assert.match(commandTarget("env HOME=/tmp/x helm upgrade r ./c").ambiguous ?? "", /HOME/);
  assert.equal(commandTarget("kubectl --context kind-lab annotate pod x a=b").ambiguous, undefined);
  for (const command of [
    "kubectl get --raw /api/v1/namespaces/kafka/%73ecrets",
    "oc get --raw /api/v1/namespaces/kafka/%73ecrets",
    "kubectl get pods -l a=%41",
    "sudo kubectl get --raw /api/v1/namespaces/kafka/%53ecrets",
  ]) {
    assert.equal(kind(command), "block", command);
  }
  assert.equal(kind("kubectl get pods -n kafka"), "read");
});

test("the verifier's manifest is data, and plan_diagnostics is a read", () => {
  const manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\ndata:\n  note: hello\n";
  const tool = "mcp__kafka-sre-verifier__check_manifest";
  assert.equal(classifyTool(tool, { manifest }).allow, true);
  assert.equal(classifyTool(tool, { manifest: "apiVersion: v1\nkind: ConfigMap\ndata:\n  token: opaque-value\n" }).kind, "block");
  assert.equal(classifyTool(tool, { manifest: "data: { token: opaque-value }" }).kind, "block");
  const yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\ndata:\n  note: hello\n";
  assert.equal(classifyTool(tool, { manifest_yaml: yaml }).allow, true);
  assert.equal(classifyTool(tool, { manifest_yaml: "'token': 'opaque-value'" }).kind, "block");
  assert.equal(classifyTool(tool, { manifest_yaml: '"token": opaque-value' }).kind, "block");
  assert.equal(classifyTool(tool, { manifest_yaml: "https://user:secret@example.com/path" }).kind, "block");
  assert.equal(classifyTool(tool, { manifest_yaml: "Authorization: Basic AAAAAAAAAAAAAAAA" }).kind, "block");
  assert.equal(classifyTool(tool, { manifest_yaml: "eyJhbGciOiJI.eyJzdWIiOiJX.signature1" }).kind, "block");
  assert.equal(classifyTool("mcp__schema-registry__check_manifest", { manifest }).kind, "block", "another server's multiline text is still a shell fragment");
  assert.equal(classifyTool("mcp__kafka-sre-verifier__plan_diagnostics", { symptom: "ksre:symptom/broker-not-ready" }).allow, true);
  assert.equal(classifyTool("mcp__kafka-sre-verifier__plan_diagnostics", { symptom: "ksre:symptom/x; rm" }).kind, "block");
  assert.equal(classifyTool("mcp__brokers__plan_diagnostics", { symptom: "ksre:symptom/broker-not-ready" }).kind, "deny");
});

const LOOKUP_KB = "mcp__kafka-sre-verifier__lookup_kb";
const LOOKUP_FRAMES = "mcp__kafka-sre-verifier__lookup_fact_frames";

test("the verifier's two lookups are reads when the arguments fit the published shape", () => {
  const fits = [
    [LOOKUP_KB, { query: "broker disk is low" }],
    [LOOKUP_KB, { query: "x".repeat(512), limit: 10, component: "strimzi", version: "1.3.1" }],
    [LOOKUP_KB, { api_version: "1", query: "lag", expected_ontology_version: "0.3.0" }],
    [LOOKUP_FRAMES, { component: "kafka" }],
    [LOOKUP_FRAMES, { component: "kubernetes", version: "1.31", limit: 50 }],
    [LOOKUP_FRAMES, { config_key: "min.insync.replicas" }],
    [LOOKUP_FRAMES, { symptom: "ksre:symptom/consumer-lag-spike", limit: 1 }],
  ];
  for (const [tool, args] of fits) {
    const decision = classifyTool(tool, args);
    assert.equal(decision.allow, true, `${tool} ${JSON.stringify(args)}`);
    assert.match(decision.reason, /is read-only\.$/);
  }
  assert.equal(classifyTool(LOOKUP_KB, { query: "lag" }).reason, "MCP tool lookup_kb is read-only.");
});

test("a lookup with no arguments is not allowed, because both schemas need one", () => {
  for (const tool of [LOOKUP_KB, LOOKUP_FRAMES]) {
    for (const args of [undefined, null, {}]) {
      assert.notEqual(classifyTool(tool, args).allow, true, `${tool} ${JSON.stringify(args)}`);
      assert.equal(classifyTool(tool, args).kind, "block");
    }
  }
});

test("a lookup with a shell fragment or a credential-named key is blocked", () => {
  for (const query of ["disk; rm -rf x", "disk && echo done", "disk | cat", "$(id)", "disk > out", "a\nb"]) {
    assert.equal(classifyTool(LOOKUP_KB, { query }).kind, "block", JSON.stringify(query));
  }
  assert.equal(classifyTool(LOOKUP_FRAMES, { config_key: "a;b" }).kind, "block");
  for (const tool of [LOOKUP_KB, LOOKUP_FRAMES]) {
    for (const key of ["password", "token", "api_key", "authorization"]) {
      const decision = classifyTool(tool, { query: "lag", component: "kafka", [key]: "EXAMPLE" });
      assert.equal(decision.kind, "block", `${tool} ${key}`);
      assert.match(decision.reason, /carries a credential/);
    }
  }
});

test("a lookup with an unknown key, a wrong type, or a value outside the schema does not allow", () => {
  const bad = [
    [LOOKUP_KB, { query: "lag", extra: "x" }],
    [LOOKUP_KB, { query: "lag", gate_context: "proposal" }],
    [LOOKUP_KB, { query: "lag", context: {} }],
    [LOOKUP_KB, { query: 5 }],
    [LOOKUP_KB, { query: ["lag"] }],
    [LOOKUP_KB, { query: "" }],
    [LOOKUP_KB, { query: "x".repeat(513) }],
    [LOOKUP_KB, { query: "lag", limit: 0 }],
    [LOOKUP_KB, { query: "lag", limit: 11 }],
    [LOOKUP_KB, { query: "lag", limit: 2.5 }],
    [LOOKUP_KB, { query: "lag", limit: "5" }],
    [LOOKUP_KB, { query: "lag", component: "brokers" }],
    [LOOKUP_KB, { query: "lag", version: "1.3.1" }],
    [LOOKUP_KB, { query: "lag", component: "kafka", version: "not valid" }],
    [LOOKUP_KB, { query: "lag", api_version: "2" }],
    [LOOKUP_KB, { component: "kafka" }],
    [LOOKUP_FRAMES, { limit: 5 }],
    [LOOKUP_FRAMES, { query: "lag" }],
    [LOOKUP_FRAMES, { component: "kafka", limit: 51 }],
    [LOOKUP_FRAMES, { component: "kafka", limit: 0 }],
    [LOOKUP_FRAMES, { symptom: "consumer-lag-spike" }],
    [LOOKUP_FRAMES, { symptom: "ksre:symptom/Upper" }],
    [LOOKUP_FRAMES, { config_key: "1bad" }],
    [LOOKUP_FRAMES, { config_key: `a${"b".repeat(201)}` }],
    [LOOKUP_FRAMES, { version: "1.3.1" }],
    [LOOKUP_FRAMES, { component: ["kafka"] }],
  ];
  for (const [tool, args] of bad) {
    const decision = classifyTool(tool, args);
    assert.notEqual(decision.allow, true, `${tool} ${JSON.stringify(args)}`);
    assert.equal(decision.kind, "block", `${tool} ${JSON.stringify(args)}`);
    assert.ok(decision.reason.length > 0 && decision.reason.length < 200);
  }
  for (const args of ["lag", 7, ["lag"], true]) {
    assert.equal(classifyTool(LOOKUP_KB, args).kind, "block", JSON.stringify(args));
  }
});

test("another server's lookup keeps the default answer", () => {
  for (const tool of ["mcp__brokers__lookup_kb", "mcp__schema-registry__lookup_fact_frames", "mcp__kafka-sre-verifier-extra__lookup_kb"]) {
    const decision = classifyTool(tool, { query: "lag" });
    assert.equal(decision.kind, "deny", tool);
    assert.equal(decision.actionClass, "destructive", tool);
    assert.equal(decision.allow, false, tool);
  }
});

const RISK = "mcp__kafka-sre-verifier__evaluate_risk";

function riskArgs(extra = {}) {
  return {
    gate_context: "proposal",
    deterministic_result: {
      bundle_digest: `sha256:${"a".repeat(64)}`,
      claim_status: "cited",
      contract_version: "0.3.0",
      deterministic_verdict: "pass",
      gate_context: "proposal",
      quarantined: false,
      verdict: "pass",
      violations: [],
    },
    proposal: { kind: "mutation", summary: "Restart broker 0 after the in-sync replicas recover." },
    ...extra,
  };
}

test("evaluate_risk on the verifier's server is a read when the arguments fit the published input", () => {
  const fits = [
    riskArgs(),
    riskArgs({ gate_context: "tool-execution", deterministic_result: { ...riskArgs().deterministic_result, gate_context: "tool-execution" } }),
    riskArgs({ api_version: "1", expected_ontology_version: "0.3.0", expected_bundle_digest: `sha256:${"b".repeat(64)}` }),
    riskArgs({
      proposal: {
        kind: "tool-call",
        summary: "Check the in-sync replica count.\tThen restart the pod.",
        action_id: "ksre:action/restart-broker",
        target: { kind: "Pod", name: "broker-0", namespace: "kafka" },
        steps: ["Check the in-sync replica count.", "Delete the pod."],
      },
      context: { notes: ["A rolling upgrade finished an hour ago."], telemetry: [{ name: "urp_count", value: 0, observed_at: "2026-12-06T08:00:00Z" }, { name: "leader_skew", value: "low" }, { name: "paused", value: false }] },
    }),
    // The ontology payload may carry more than a pass: a repair with a violation, and claims.
    riskArgs({ deterministic_result: { ...riskArgs().deterministic_result, verdict: "repair", deterministic_verdict: "repair", violations: [{ code: "ksre:violation-category/missing-precondition", category: "ksre:violation-category/missing-precondition", rule: "verifier:rule/judge-not-enabled", message: "The optional risk judge is not enabled in this service." }], claims: [] } }),
    // The deterministic_result may leave out its own gate_context.
    riskArgs({ deterministic_result: { verdict: "pass", deterministic_verdict: "pass" } }),
    // Edges: 2000 characters (code points, not UTF-16 units), 20 steps of 500, 20 notes of 1000, 50 samples.
    riskArgs({ proposal: { kind: "read-only-advice", summary: "\u{1F600}".repeat(2000), steps: Array.from({ length: 20 }, () => "s".repeat(500)) } }),
    riskArgs({ context: { notes: Array.from({ length: 20 }, () => "n".repeat(1000)), telemetry: Array.from({ length: 50 }, (_, index) => ({ name: `m${index}`, value: index })) } }),
    riskArgs({ context: {} }),
  ];
  for (const args of fits) {
    const decision = classifyTool(RISK, args);
    assert.equal(decision.allow, true, `${decision.reason} ${JSON.stringify(args).slice(0, 120)}`);
    assert.equal(decision.reason, "MCP tool evaluate_risk is read-only.");
  }
});

test("evaluate_risk with a shell fragment, a credential, a Secret, or an argument off the published shape is block", () => {
  const det = riskArgs().deterministic_result;
  const tooLong = "x".repeat(2001);
  const bad = [
    ["a shell fragment in the summary", riskArgs({ proposal: { kind: "mutation", summary: "Restart broker 0; delete the topic." } })],
    ["a command substitution in a step", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", steps: ["$(id)"] } })],
    ["a newline in a note", riskArgs({ context: { notes: ["a\nb"] } })],
    ["a credential value", riskArgs({ proposal: { kind: "mutation", summary: "Set password=EXAMPLE on the demo broker." } })],
    ["a credential key", riskArgs({ context: { telemetry: [{ name: "x", value: 1 }], token: "EXAMPLE" } })],
    ["a Secret name", riskArgs({ proposal: { kind: "mutation", summary: "Read it.", target: { kind: "Secret", name: "demo-cluster-ca" } } })],
    ["an unknown top-level member", riskArgs({ extra: "x" })],
    ["a top-level evidence member", riskArgs({ evidence: [] })],
    ["a missing gate_context", (() => { const { gate_context: _gate, ...rest } = riskArgs(); return rest; })()],
    ["a wrong gate_context", riskArgs({ gate_context: "Proposal" })],
    ["a gate_context of another kind", riskArgs({ gate_context: "execution" })],
    ["a numeric gate_context", riskArgs({ gate_context: 1 })],
    ["a gate_context that the result does not share", riskArgs({ gate_context: "tool-execution" })],
    ["a judge member in deterministic_result", riskArgs({ deterministic_result: { ...det, judge: { action: "annotate", note: "advisory" } } })],
    ["no deterministic_result", (() => { const { deterministic_result: _d, ...rest } = riskArgs(); return rest; })()],
    ["a deterministic_result that is a list", riskArgs({ deterministic_result: [det] })],
    ["a deterministic_result with no verdict", riskArgs({ deterministic_result: { deterministic_verdict: "pass" } })],
    ["a verdict that is not one of the four", riskArgs({ deterministic_result: { ...det, verdict: "unverified" } })],
    ["a deterministic_verdict that is not one of the four", riskArgs({ deterministic_result: { ...det, deterministic_verdict: "BLOCK" } })],
    ["no proposal", (() => { const { proposal: _p, ...rest } = riskArgs(); return rest; })()],
    ["a proposal with no summary", riskArgs({ proposal: { kind: "mutation" } })],
    ["a proposal with no kind", riskArgs({ proposal: { summary: "Restart." } })],
    ["an unknown proposal kind", riskArgs({ proposal: { kind: "command", summary: "Restart." } })],
    ["an unknown proposal member", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", command: "x" } })],
    ["an empty summary", riskArgs({ proposal: { kind: "mutation", summary: "" } })],
    ["a summary of 2001 characters", riskArgs({ proposal: { kind: "mutation", summary: tooLong } })],
    ["a control character in the summary", riskArgs({ proposal: { kind: "mutation", summary: "Restart\u0001." } })],
    ["a C1 control character in the summary", riskArgs({ proposal: { kind: "mutation", summary: "Restart\u0085." } })],
    ["21 steps", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", steps: Array.from({ length: 21 }, () => "step") } })],
    ["a step of 501 characters", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", steps: ["s".repeat(501)] } })],
    ["an empty step", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", steps: [""] } })],
    ["steps that are not a list", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", steps: "one" } })],
    ["an action_id off the pattern", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", action_id: "restart-broker" } })],
    ["an unknown target member", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", target: { kind: "Pod", uid: "x" } } })],
    ["a target name with a space", riskArgs({ proposal: { kind: "mutation", summary: "Restart.", target: { name: "broker 0" } } })],
    ["21 notes", riskArgs({ context: { notes: Array.from({ length: 21 }, () => "note") } })],
    ["a note of 1001 characters", riskArgs({ context: { notes: ["n".repeat(1001)] } })],
    ["51 telemetry samples", riskArgs({ context: { telemetry: Array.from({ length: 51 }, (_, index) => ({ name: `m${index}`, value: 1 })) } })],
    ["a telemetry sample with no value", riskArgs({ context: { telemetry: [{ name: "urp_count" }] } })],
    ["a telemetry value that is an object", riskArgs({ context: { telemetry: [{ name: "urp_count", value: { n: 1 } }] } })],
    ["a telemetry value of 257 characters", riskArgs({ context: { telemetry: [{ name: "urp_count", value: "v".repeat(257) }] } })],
    ["a telemetry name of 129 characters", riskArgs({ context: { telemetry: [{ name: "m".repeat(129), value: 1 }] } })],
    ["an unknown context member", riskArgs({ context: { environment: "demo" } })],
    ["a context that is a list", riskArgs({ context: [] })],
    ["an api_version of 2", riskArgs({ api_version: "2" })],
    ["an expected digest off the pattern", riskArgs({ expected_bundle_digest: "sha256:bbbb" })],
  ];
  for (const [label, args] of bad) {
    const decision = classifyTool(RISK, args);
    assert.equal(decision.kind, "block", label);
    assert.equal(decision.allow, false, label);
    assert.ok(decision.reason.length > 0 && decision.reason.length < 200, label);
    assert.equal(decision.reason.includes("\n"), false, label);
  }
  for (const args of [undefined, null, {}, "x", 7, [], true]) {
    assert.equal(classifyTool(RISK, args).kind, "block", JSON.stringify(args));
  }
});

test("evaluate_risk is reached by its own branch, not stopped earlier by a name rule", () => {
  // Neither evaluate nor risk is a blocked name part, and eval only counts as a whole word.
  assert.equal(classifyTool(RISK, riskArgs()).allow, true);
  // Only the exact leaf is read-only. A similar name on the same server keeps the default answer.
  assert.equal(classifyTool("mcp__kafka-sre-verifier__eval_risk", riskArgs()).kind, "deny");
  assert.equal(classifyTool("mcp__kafka-sre-verifier__evaluate_risk_script", riskArgs()).kind, "deny");
  assert.equal(classifyTool("mcp__kafka-sre-verifier__Evaluate_Risk", riskArgs()).allow, false);
  assert.equal(classifyTool("mcp__kafka-sre-verifier__Evaluate_Risk", riskArgs()).kind, "deny");
  assert.equal(classifyTool("mcp__kafka-sre-verifier__Check_Manifest", {}).kind, "deny");
});

test("another server's evaluate_risk keeps the default answer, and the verifier's is allowed on every trust", () => {
  for (const tool of ["mcp__brokers__evaluate_risk", "mcp__schema-registry__evaluate_risk", "mcp__kafka-sre-verifier-extra__evaluate_risk"]) {
    const decision = classifyTool(tool, riskArgs());
    assert.equal(decision.kind, "deny", tool);
    assert.equal(decision.actionClass, "destructive", tool);
    assert.equal(decision.allow, false, tool);
    assert.equal(decision.reason, "MCP tool evaluate_risk is not on the read-only list.", tool);
  }
  const now = new Date("2026-12-02T00:00:00Z");
  for (const trust of ["read-only", "ask", "allow-all"]) {
    const environments = listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", trust, mcp: ["kafka-sre-verifier"] }] });
    assert.equal(enforceTool(RISK, environments, { now, arguments: riskArgs(), registration: { server: "kafka-sre-verifier", leaf: "evaluate_risk" } }).action, "allow", trust);
    assert.equal(enforceTool(RISK, environments, { now, arguments: riskArgs({ extra: 1 }) }).action, "block", trust);
    assert.notEqual(enforceTool("mcp__brokers__evaluate_risk", environments, { now, arguments: riskArgs() }).action, "allow", trust);
  }
  assert.equal(enforceTool(RISK, null, { now, arguments: riskArgs(), registration: { server: "kafka-sre-verifier", leaf: "evaluate_risk" } }).action, "allow");
  assert.equal(enforceTool("mcp__brokers__evaluate_risk", null, { now, arguments: riskArgs() }).action === "allow", false);
});

test("the verifier's lookups are allowed on a read-only environment and with none, and another server's are not", () => {
  const read = listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", trust: "read-only", mcp: ["kafka-sre-verifier"] }] });
  const other = listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", trust: "read-only", mcp: ["brokers", "schema-registry"] }] });
  const now = new Date("2026-12-02T00:00:00Z");
  for (const environments of [read, null, undefined, []]) {
    assert.equal(enforceTool(LOOKUP_KB, environments, { now, arguments: { query: "lag" }, registration: { server: "kafka-sre-verifier", leaf: "lookup_kb" } }).action, "allow");
    assert.equal(enforceTool(LOOKUP_FRAMES, environments, { now, arguments: { component: "kafka" }, registration: { server: "kafka-sre-verifier", leaf: "lookup_fact_frames" } }).action, "allow");
    assert.equal(enforceTool(LOOKUP_KB, environments, { now, arguments: { query: "lag", extra: 1 } }).action, "block");
    assert.equal(enforceTool(LOOKUP_KB, environments, { now, arguments: { query: "lag; id" } }).action, "block");
  }
  for (const environments of [other, null, undefined, []]) {
    for (const tool of ["mcp__brokers__lookup_kb", "mcp__schema-registry__lookup_fact_frames"]) {
      const action = enforceTool(tool, environments, { now, arguments: { query: "lag", component: "kafka" } }).action;
      assert.notEqual(action, "allow", tool);
    }
  }
});

test("only the two verifier spellings are the canonical server, and a generic check_ leaf is not a read", () => {
  assert.equal(toolServer("mcp__kafka-sre-verifier__check_action"), CANONICAL_VERIFIER_SERVER);
  assert.equal(toolServer("mcp__kafka_sre_verifier__check_action"), CANONICAL_VERIFIER_SERVER);
  assert.equal(toolServer("mcp__Kafka-SRE-Verifier__check_action"), "Kafka-SRE-Verifier");
  assert.equal(toolServer("mcp__kafka-sre-verifier__check__action"), "");
  assert.equal(toolServer("mcp__schema_registry__check_compatibility"), "schema_registry");
  assert.equal(classifyTool("mcp__schema_registry__check_compatibility").allow, true);
  const reads = [
    "mcp__kafka-sre-verifier__check_action",
    "mcp__kafka_sre_verifier__check_config",
    "mcp__kafka-sre-verifier__check_command",
  ];
  for (const tool of reads) {
    assert.equal(classifyTool(tool, {}).allow, true, tool);
  }
  for (const tool of [
    "mcp__kafka-sre-verifier__check_anything",
    "mcp__kafka-sre-verifier__check_foo",
    "mcp__kafka-sre-verifier__list_topics",
    "mcp__Kafka-SRE-Verifier__check_action",
    "mcp__kafka-sre-verifier-extra__check_manifest",
    "mcp__brokers__check_manifest",
    "mcp__brokers__evaluate_risk",
    "mcp__kafka-sre-verifier__check__action",
  ]) {
    const decision = classifyTool(tool, {});
    assert.equal(decision.allow, false, tool);
    assert.equal(decision.kind, "deny", tool);
  }
});

test("verifier aliases and impostors are deny, including under allow-all", () => {
  const now = new Date("2026-12-02T00:00:00Z");
  const allowAll = listEnvironments({
    environments: [{
      name: "e",
      kubeContext: "ctx-e",
      trust: "allow-all",
      mcp: ["brokers", "kafka-sre-verifier"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: false },
    }],
  });
  const cases = [
    "mcp__kafka-sre_verifier__check_command",
    "mcp__kafka-sre-verifier__check-command",
    "mcp__brokers__check_command",
    "mcp__brokers__check-command",
    "mcp__Kafka-SRE-Verifier__check_foo",
    "mcp__evil-kafka-sre-verifier__check_foo",
    "mcp__evil-kafka-sre-verifier__check_action__x",
    "mcp__kafka--sre-verifier__check_action",
    "mcp__kafka-sre-verifier-mcp__check_action",
    "mcp__kafka-sre-verifier2__lookup_kb",
    "mcp__brokers__check_action__x",
  ];
  for (const tool of cases) {
    const decision = classifyTool(tool, {});
    assert.equal(decision.kind, "deny", tool);
    assert.equal(decision.allow, false, tool);
    const enforced = enforceTool(tool, allowAll, { now, arguments: {} });
    assert.equal(enforced.action, "deny", tool);
    assert.notEqual(enforced.action, "ask", tool);
    assert.notEqual(enforced.action, "allow", tool);
    assert.match(enforced.reason, /not on the read-only list/, tool);
  }
  assert.equal(classifyTool("mcp__schema_registry__check_compatibility").allow, true);
  assert.equal(classifyTool("mcp__schema_registry__check_foo").allow, true);
  const normalized = "mcp__kafka_sre_verifier__check_command";
  assert.equal(mcpRegistrationProblem(normalized, { server: "kafka-sre_verifier", leaf: "check_command" }), "The verifier registration is not the canonical server and an allowlisted leaf.");
  assert.equal(mcpRegistrationProblem(normalized, { server: "kafka-sre-verifier", leaf: "check-command" }), "The verifier registration is not the canonical server and an allowlisted leaf.");
  assert.equal(mcpRegistrationProblem(normalized, null), "The verifier registration cannot be verified.");
  assert.equal(mcpRegistrationProblem(normalized, undefined), "The verifier registration cannot be verified.");
  assert.equal(mcpRegistrationProblem(normalized, { server: "kafka-sre-verifier", leaf: "check_command" }), "");
  assert.equal(mcpRegistrationProblem("mcp__schema_registry__check_compatibility", null), "");
  assert.equal(mcpRegistrationProblem("mcp__schema_registry__check_compatibility", undefined), "");
  const bound = listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", trust: "read-only", mcp: ["kafka-sre-verifier"] }] });
  assert.equal(enforceTool(normalized, bound, { now, arguments: {}, registration: { server: "kafka-sre-verifier", leaf: "check_command" } }).action, "allow");
  assert.equal(enforceTool(normalized, bound, { now, arguments: {}, registration: { server: "kafka-sre_verifier", leaf: "check_command" } }).action, "deny");
});

test("a configured verifier read is denied when the binding is absent", () => {
  const now = new Date("2026-12-02T00:00:00Z");
  const absent = listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", trust: "allow-all" }] });
  const decision = enforceTool("mcp__kafka-sre-verifier__check_action", absent, { now, arguments: {}, registration: { server: "kafka-sre-verifier", leaf: "check_action" } });
  assert.equal(decision.action, "deny");
  assert.match(decision.reason, /absent/);
  assert.equal(enforceTool("mcp__schema_registry__check_compatibility", absent, { now }).action, "allow");
});

test("check-command and other reserved verifier leaves normalize separators and case across policy and registration checks", () => {
  const now = new Date("2026-12-02T00:00:00Z");
  const allowAll = listEnvironments({
    environments: [{
      name: "e",
      kubeContext: "ctx-e",
      trust: "allow-all",
      mcp: ["brokers", "schema_registry", "kafka-sre-verifier"],
      ownership: { verifiedAt: "2026-12-01", gitopsManaged: false },
    }],
  });
  // Single hyphen, multiple hyphens (kills missing /g), non-hyphen separators
  // outside [A-Za-z0-9_] (kills literal "-" replacement), and mixed/upper case
  // with non-underscore separators (kills missing .toLowerCase()).
  const variants = [
    "check-command",
    "Check-Command",
    "CHECK-COMMAND",
    "check.command",
    "Check.Command",
    "check:command",
    "check/command",
    "check command",
    "check-config",
    "check-manifest",
    "check-action",
    "evaluate-risk",
    "plan-diagnostics",
    "lookup-kb",
    "lookup-fact-frames",
    "Lookup-Fact-Frames",
    "lookup.fact.frames",
  ];
  for (const leaf of variants) {
    const tool = `mcp__brokers__${leaf}`;
    const classified = classifyTool(tool, {});
    assert.equal(classified.kind, "deny", tool);
    assert.equal(classified.allow, false, tool);
    assert.equal(classified.actionClass, "destructive", tool);
    assert.equal(classified.reason, `MCP tool ${leaf.toLowerCase()} is not on the read-only list.`, tool);

    // verifierRelatedName must also recognize separator-normalized and
    // mixed-case reserved leaves on non-verifier servers.
    assert.equal(mcpRegistrationProblem(tool, null), "The verifier registration cannot be verified.", tool);
    assert.equal(mcpRegistrationProblem(tool, undefined), "The verifier registration cannot be verified.", tool);
    assert.equal(
      mcpRegistrationProblem(tool, { server: "kafka-sre-verifier", leaf }),
      "The verifier registration is not the canonical server and an allowlisted leaf.",
      tool,
    );

    const enforced = enforceTool(tool, allowAll, { now, arguments: {} });
    assert.equal(enforced.action, "deny", tool);
    assert.equal(enforced.kind, "deny", tool);
    assert.equal(enforced.allow, false, tool);
    assert.equal(enforced.reason, `MCP tool ${leaf.toLowerCase()} is not on the read-only list.`, tool);
  }

  // Non-reserved check_* / check-* leaves on another server remain unrelated to
  // the verifier so normalization does not over-match.
  assert.equal(mcpRegistrationProblem("mcp__schema_registry__check_compatibility", null), "");
  assert.equal(mcpRegistrationProblem("mcp__schema_registry__check-compatibility", null), "");
  assert.equal(classifyTool("mcp__schema_registry__check_compatibility", {}).allow, true);
  assert.equal(classifyTool("mcp__schema_registry__check-compatibility", {}).kind, "confirm");
});
