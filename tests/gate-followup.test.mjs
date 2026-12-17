import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { classifyArgv, classifyShell, classifyTool, commandTarget, ownershipRedirect } from "../src/policy.mjs";
// The module is imported whole, so that on code without enforceArgv each test fails on its own assertion
// and the file still loads.
import * as gateModule from "../src/environments.mjs";

const { enforceShell, enforceTool, listEnvironments } = gateModule;

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// A fixed clock and fixed evidence: nothing here depends on the wall clock or on config/clusters.example.json.
const NOW = new Date("2026-12-02T00:00:00Z");
const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: false };
const MANAGED = { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" };
const STALE = { verifiedAt: "2026-01-01", gitopsManaged: true };

// ownership: an object, or null for an environment that records none (undefined takes the default).
function envWith(trust = "allow-all", ownership = OWNED) {
  return listEnvironments({
    environments: [{ name: "e", kubeContext: "ctx-e", namespace: "kafka", trust, ...(ownership ? { ownership } : {}) }],
  });
}

const gate = (command, environments = envWith()) => enforceShell(command, environments, { now: NOW });
const argvGate = (argv, environments = envWith()) => {
  assert.equal(typeof gateModule.enforceArgv, "function", "enforceArgv is exported");
  return gateModule.enforceArgv(argv, environments, { now: NOW });
};

// ---- remark 1: MCP string values use the shared credential vocabulary -----------------------------------

test("remark 1: an MCP string value that assigns or embeds a credential is a block", () => {
  const tool = "mcp__brokers__get_topic";
  for (const args of [
    { config: "apiKey=EXAMPLE" },
    { header: "Authorization: Bearer EXAMPLE" },
    { config: "api-key: EXAMPLE" },
    { config: '"password": "EXAMPLE"' },
    { config: "private_key=EXAMPLE" },
    { config: "client.secret = EXAMPLE" },
    { config: "passphrase:EXAMPLE" },
    { note: "use --sasl-password EXAMPLE" },
    { note: "--api-key=EXAMPLE" },
    { note: "-credential x" },
    { note: "pass --kube-token EXAMPLE along" },
    { list: [{ inner: "bearer=EXAMPLE" }] },
  ]) {
    const result = classifyTool(tool, args);
    assert.equal(result.kind, "block", JSON.stringify(args));
    assert.equal(result.allow, false, JSON.stringify(args));
  }
});

test("remark 1: a harmless MCP value, and a credential word with no assignment after it, stays a read", () => {
  const tool = "mcp__brokers__get_topic";
  for (const args of [
    { topic: "orders" },
    { note: "a topic that holds payment tokens" },
    { note: "a token of thanks" },
    { note: "the password is not stored here" },
    { note: "secretary" },
    { note: "topic-with-dashes and a - b" },
    { schema: '{"type":"record","name":"R","fields":[{"name":"token","type":"string"}]}' },
  ]) {
    assert.equal(classifyTool(tool, args).allow, true, JSON.stringify(args));
  }
  // The start-of-string and URL checks are kept.
  assert.equal(classifyTool(tool, { h: "Bearer EXAMPLE" }).kind, "block");
  assert.equal(classifyTool(tool, { h: "Basic EXAMPLE" }).kind, "block");
  assert.equal(classifyTool(tool, { u: "https://user:EXAMPLE@example.invalid" }).kind, "block");
  assert.equal(enforceTool(tool, envWith(), { now: NOW, arguments: { config: "apiKey=EXAMPLE" } }).action, "block");
});

// ---- remark 2: every find execution action is classified, the strictest wins ----------------------------

const FIND_GET_DELETE = ["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "delete", "pod", "demo-broker-0", ";"];

test("remark 2: a later find action that mutates is never a read", () => {
  const result = classifyArgv(FIND_GET_DELETE);
  assert.notEqual(result.actionClass, "read");
  assert.equal(result.allow, false);
  assert.equal(result.actionClass, "destructive");
  // The order does not matter.
  const reversed = ["find", ".", "-exec", "kubectl", "delete", "pod", "demo-broker-0", ";", "-exec", "kubectl", "get", "pods", ";"];
  assert.equal(classifyArgv(reversed).actionClass, "destructive");
  // Through the gate, with the words as an argv (a string cannot hold the `;` that ends an action).
  assert.equal(argvGate(FIND_GET_DELETE).action, "deny");
  // An action that names a gated binary it cannot line up is unclear, even when another action resolves.
  const unclear = classifyArgv(["find", ".", "-exec", "kubectl", "--context", "ctx-e", "get", "pods", ";", "-exec", "python3", "h.py", "kubectl", "delete", "pod", "x", ";"]);
  assert.notEqual(unclear.actionClass, "read");
  assert.equal(unclear.actionClass, "destructive");
  assert.equal(argvGate(["find", ".", "-exec", "kubectl", "--context", "ctx-e", "get", "pods", ";", "-exec", "python3", "h.py", "kubectl", "delete", "pod", "x", ";"]).action, "deny");
});

test("remark 2: a find action ends at a ; word, or at a + after {}, and every other word belongs to it", () => {
  // A + that does not follow {} is an ordinary argument, so the flags after it are the action's.
  for (const command of [
    "find . -maxdepth 0 -exec kubectl --context ctx-e get pods + --token=EXAMPLE {} +",
    "find . -maxdepth 0 -exec kubectl --context ctx-e get pods + --server=https://user:pw@evil.invalid {} +",
    "find . -maxdepth 0 -exec kubectl --context ctx-e annotate --cache-dir + --context=prod pod x a=b --cache-dir {} +",
    "find . -maxdepth 0 -exec kubectl --context ctx-e label pod x a=b + --kubeconfig=/other {} +",
    "sh -c 'find . -exec kubectl get pods + --token=EXAMPLE {} +'",
    "find . -maxdepth 0 -exec kubectl --context ctx-e get --cache-dir + secrets --cache-dir {} +",
    "find . -maxdepth 0 -exec kubectl --context ctx-e delete --cache-dir + pvc data-0 --cache-dir {} +",
  ]) {
    assert.equal(classifyShell(command).kind, "block", command);
    assert.equal(gate(command).action, "block", command);
  }
  // A \; word in an argv is an argument, not a terminator: the flag after it is part of the action.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", "\\;", "--token=EXAMPLE", ";"]).kind, "block");
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", "\\;", ";"]).kind, "block");
  // A + that follows no {} is an argument of the one action, which reads.
  assert.equal(classifyShell("find . -exec kubectl get pods + -exec kubectl delete pod demo-broker-0 +").allow, true);
  assert.equal(classifyShell("find . -exec kubectl delete pod x +").actionClass, "destructive");
  // The words after a terminator are not the action's.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-name", "--token=EXAMPLE"]).allow, true);
});

test("remark 2: every action counts, in every find execution flag, and the strictest class wins", () => {
  const find = (flag, ...action) => ["find", ".", "-exec", "kubectl", "get", "pods", ";", flag, ...action, ";"];
  for (const flag of ["-exec", "-execdir", "-ok", "-okdir"]) {
    assert.equal(classifyArgv(find(flag, "kubectl", "annotate", "pod", "x", "a=b")).actionClass, "write", flag);
    assert.equal(classifyArgv(find(flag, "kubectl", "delete", "pod", "x")).actionClass, "destructive", flag);
    assert.equal(classifyArgv(find(flag, "kubectl", "get", "secret", "x")).kind, "block", flag);
  }
  // Write after destructive is still destructive, and block beats both.
  const mixed = ["find", ".", "-exec", "kubectl", "delete", "pod", "x", ";", "-exec", "kubectl", "annotate", "pod", "y", "a=b", ";"];
  assert.equal(classifyArgv(mixed).actionClass, "destructive");
  assert.equal(classifyArgv([...mixed, "-exec", "kubectl", "get", "secrets", ";"]).kind, "block");
  // A Secret in a later action of the string form.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "secret", "x", ";"]).kind, "block");
  // A helm or Kafka action is read too.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "helm", "uninstall", "r", ";"]).actionClass, "destructive");
});

test("remark 2: a single read action with no substitution stays a read", () => {
  assert.equal(classifyArgv(["find", ".", "-name", "x", "-exec", "kubectl", "get", "pods", ";"]).allow, true);
  assert.equal(classifyShell("find . -name x -exec kubectl get pods +").allow, true);
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "nodes", ";"]).allow, true);
  assert.equal(classifyShell("find . -name x").allow, true);
  assert.equal(classifyArgv(["find", ".", "-exec", "ls", ";"]).allow, true);
});

test("remark 2: with more than one gated action the target of a mutation is ambiguous", () => {
  const reason = (command) => commandTarget(command).ambiguous ?? "";
  assert.match(reason(FIND_GET_DELETE), /\S/);
  const twoActions = (...second) => ["find", ".", "-exec", "kubectl", "--context", "ctx-e", "get", "pods", ";", "-exec", "kubectl", "--context", "ctx-e", ...second, ";"];
  assert.match(reason(twoActions("delete", "pod", "x")), /\S/);
  assert.equal(reason(["find", ".", "-exec", "kubectl", "--context", "ctx-e", "get", "pods", ";"]), "");
  // Through the gate: a mutation among several actions is denied even under allow-all with fresh evidence.
  const decision = argvGate(twoActions("annotate", "pod", "x", "a=b"));
  assert.equal(decision.action, "deny");
  assert.match(decision.reason, /cannot be resolved to one environment/);
  // Two reads are fine.
  assert.equal(argvGate(twoActions("get", "nodes")).action, "allow");
  // One mutation alone is judged as before.
  assert.equal(gate("find . -exec kubectl --context ctx-e annotate pod x a=b +").action, "allow");
});

// ---- remark 3: another host, another user, another home -------------------------------------------------

const ANNOTATE = "kubectl --context ctx-e -n kafka annotate pod x a=b";
const DELETE_POD = "kubectl --context ctx-e -n kafka delete pod x";

test("remark 3: a mutation run on another host, as another user or with another home is denied at every trust level", () => {
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = envWith(trust);
    for (const prefix of [
      "ssh remote.invalid",
      "ssh -p 22 -l me remote.invalid",
      "sudo",
      "sudo -H -u root",
      "doas",
      "doas -u root",
      "env -i",
      "env --ignore-environment",
      "env -",
      "env -u KUBECONFIG",
      "env -u HOME",
      "env -uHELM_KUBECONTEXT",
      "env --unset KUBECONFIG",
      "env --unset=HELM_NAMESPACE",
      "env -u helm_kubetoken",
      "env -u HELM_KUBEAPISERVER",
      "bash -c 'ssh remote.invalid",
    ]) {
      const closing = prefix.startsWith("bash") ? "'" : "";
      for (const body of [ANNOTATE, DELETE_POD]) {
        const decision = gate(`${prefix} ${body}${closing}`, environments);
        assert.equal(decision.action, "deny", `${trust}: ${prefix} ${body}`);
        assert.equal(decision.allow, false);
        assert.equal(decision.redirect, undefined);
        assert.match(decision.reason, /cannot be resolved to one environment/, prefix);
      }
    }
  }
});

test("remark 3: the reason says why, and the wording is true for a host as well as for a flag", () => {
  assert.match(commandTarget(`ssh remote.invalid ${ANNOTATE}`).ambiguous ?? "", /another host/);
  assert.match(commandTarget(`sudo -H -u root ${ANNOTATE}`).ambiguous ?? "", /another user/);
  assert.match(commandTarget(`doas ${ANNOTATE}`).ambiguous ?? "", /another user/);
  assert.match(commandTarget(`env -u KUBECONFIG ${ANNOTATE}`).ambiguous ?? "", /KUBECONFIG|environment/);
  assert.match(commandTarget(`env -i ${ANNOTATE}`).ambiguous ?? "", /environment/);
  assert.match(commandTarget(`parallel -S remote.invalid ${ANNOTATE} ::: x`).ambiguous ?? "", /another host/);
  assert.match(commandTarget(`parallel --sshlogin remote.invalid ${ANNOTATE}`).ambiguous ?? "", /another host/);
  assert.match(commandTarget(`bash -c 'ssh remote.invalid ${ANNOTATE}'`).ambiguous ?? "", /another host/);
  assert.match(commandTarget(["ssh", "remote.invalid", "kubectl", "get", "pods"]).ambiguous ?? "", /another host/);
  const decision = gate(`ssh remote.invalid ${ANNOTATE}`);
  assert.match(decision.reason, /another host/);
  assert.doesNotMatch(decision.reason, /Name it with one --context/);
  // The flag case keeps its own advice.
  assert.match(gate("kubectl --context ctx-e --context other annotate pod x a=b").reason, /one --context \(or one --bootstrap-server\) only/);
});

test("remark 3: a read stays allowed and a Secret read stays blocked, through any of them", () => {
  for (const prefix of ["ssh remote.invalid", "sudo -H -u root", "doas", "env -u KUBECONFIG", "env -i", "env -"]) {
    assert.equal(gate(`${prefix} kubectl --context ctx-e -n kafka get pods`).action, "allow", prefix);
    assert.equal(gate(`${prefix} kubectl --context ctx-e -n kafka get secret x`).action, "block", prefix);
    assert.equal(gate(`${prefix} kubectl --context ctx-e -n kafka get pods`, envWith("read-only", null)).action, "allow", prefix);
  }
  // An unrelated unset, or a plain env, does not move the target.
  assert.equal(gate(`env -u FOO ${ANNOTATE}`).action, "allow");
  assert.equal(gate(`env FOO=1 ${ANNOTATE}`).action, "allow");
  assert.equal(gate(ANNOTATE).action, "allow");
});

// remark 3, follow-up: ssh with a quoted remote command, su and runuser, and an unclear command behind them.

const LOCAL_WRITE = "kubectl --context ctx-e -n kafka annotate pod x a=b";
const LOCAL_READ = "kubectl --context ctx-e -n kafka get pods";
const LOCAL_SECRET = "kubectl --context ctx-e -n kafka get secret x";

test("remark 3: ssh joins the words after the destination into one line for a remote shell", () => {
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = envWith(trust);
    for (const command of [
      `ssh remote.invalid "${LOCAL_WRITE}"`,
      `ssh -p 22 remote.invalid "${LOCAL_WRITE}"`,
      `ssh remote.invalid kubectl --context ctx-e -n kafka "annotate pod x" a=b`,
      `ssh remote.invalid "kubectl --context ctx-e -n kafka delete pod x"`,
    ]) {
      const decision = gate(command, environments);
      assert.equal(decision.action, "deny", `${trust}: ${command}`);
      assert.match(decision.reason, /cannot be resolved to one environment/, command);
    }
  }
  assert.match(commandTarget(`ssh remote.invalid "${LOCAL_WRITE}"`).ambiguous ?? "", /another host/);
  assert.equal(gate(`ssh remote.invalid "${LOCAL_READ}"`).action, "allow");
  assert.equal(gate(`ssh remote.invalid "${LOCAL_SECRET}"`).action, "block");
  // The same fragment and glob checks as sh -c, on the joined line.
  assert.equal(gate(`ssh remote.invalid "kubectl --context ctx-e get secre?"`).action, "block");
  assert.equal(classifyArgv(["ssh", "remote.invalid", "kubectl get pods", "x;y"]).kind, "block");
  assert.equal(classifyArgv(["ssh", "remote.invalid", "kubectl", "get", "pods"]).allow, true);
});

test("remark 3: su and runuser change the user and home, in every spelling", () => {
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = envWith(trust);
    for (const prefix of [
      "su -c",
      "su root -c",
      "su - root -c",
      "su -l root -c",
      "su --command",
      "runuser -l root -c",
      "runuser root -c",
    ]) {
      const decision = gate(`${prefix} "${LOCAL_WRITE}"`, environments);
      assert.equal(decision.action, "deny", `${trust}: ${prefix}`);
      assert.match(decision.reason, /cannot be resolved to one environment/, prefix);
    }
    const unquoted = gate(`runuser -u root -- ${LOCAL_WRITE}`, environments);
    assert.equal(unquoted.action, "deny", trust);
    assert.equal(gate(`runuser -u root ${LOCAL_WRITE}`, environments).action, "deny", trust);
  }
  assert.match(commandTarget(`su -c "${LOCAL_WRITE}"`).ambiguous ?? "", /another user/);
  assert.match(commandTarget(`runuser -u root -- ${LOCAL_WRITE}`).ambiguous ?? "", /another user/);
  for (const prefix of ["su -c", "su root -c", "su - root -c", "su -l root -c", "runuser -l root -c", "runuser root -c"]) {
    assert.equal(gate(`${prefix} "${LOCAL_READ}"`).action, "allow", prefix);
    assert.equal(gate(`${prefix} "${LOCAL_SECRET}"`).action, "block", prefix);
  }
  assert.equal(gate(`runuser -u root -- ${LOCAL_READ}`).action, "allow");
  assert.equal(gate(`runuser -u root -- ${LOCAL_SECRET}`).action, "block");
  assert.equal(classifyShell(`su -c "${LOCAL_WRITE}"`).actionClass, "write");
  assert.equal(classifyShell("su -c \"kubectl delete pod x\"").actionClass, "destructive");
  assert.equal(classifyShell("su -c \"kubectl get secre?\"").kind, "block");
  assert.equal(classifyShell("su -c 'echo hi'").allow, true);
});

test("remark 3: a su or runuser spelling that names a gated binary and cannot be lined up is unclear, never not-a-cluster", () => {
  for (const command of [
    "su -x kubectl delete pod x",
    "su root python3 helper.py kubectl delete pod x",
    "runuser -u root python3 helper.py kubectl delete pod x",
    "runuser -u root -- sh -x \"kubectl delete pod x\"",
    "su -s /bin/sh root kubectl delete pod x",
  ]) {
    const result = classifyShell(command);
    assert.equal(result.actionClass, "destructive", command);
    assert.notEqual(result.reason, "Not a cluster or Kafka admin command.", command);
  }
  assert.equal(classifyShell("su root").allow, true);
});

test("remark 3: an unclear command behind an elsewhere wrapper is a deny, not the trust answer", () => {
  for (const command of [
    "sudo python3 helper.py kubectl delete pod x",
    "sudo -u root sh -x \"kubectl --context ctx-e delete pod x\"",
    "doas python3 helper.py kubectl --context ctx-e delete pod x",
    "ssh remote.invalid python3 helper.py kubectl --context ctx-e delete pod x",
    "su root python3 helper.py kubectl --context ctx-e delete pod x",
    "runuser -u root python3 helper.py kubectl --context ctx-e delete pod x",
    "env -i python3 helper.py kubectl --context ctx-e delete pod x",
    "env -u KUBECONFIG python3 helper.py kubectl --context ctx-e delete pod x",
  ]) {
    assert.equal(classifyShell(command).actionClass, "destructive", command);
    assert.match(commandTarget(command).ambiguous ?? "", /\S/, command);
    for (const trust of ["allow-all", "ask"]) {
      const decision = gate(command, envWith(trust));
      assert.equal(decision.action, "deny", `${trust}: ${command}`);
      assert.match(decision.reason, /cannot be resolved to one environment/, command);
    }
  }
  // Without an elsewhere wrapper the unclear command keeps the trust answer, and a plain wrapper adds nothing.
  assert.equal(commandTarget("python3 helper.py kubectl delete pod x").ambiguous, undefined);
  assert.equal(gate("timeout 5 python3 helper.py kubectl --context ctx-e delete pod x").action, "ask");
  assert.equal(gate("nohup make kubectl").action, "ask");
});

// ---- remark 4: arguments that arrive only at runtime ----------------------------------------------------

test("remark 4: a gated command run through xargs or parallel is a block", () => {
  for (const command of [
    "xargs -a resource-list kubectl get",
    "xargs kubectl delete pod",
    "xargs -n 1 kubectl get pods",
    "xargs helm list",
    "xargs kafka-topics.sh --bootstrap-server x:9092 --list",
    "parallel kubectl get pods ::: a b",
    "sudo xargs kubectl get pods",
    "bash -c 'xargs kubectl get pods'",
    "env FOO=1 xargs kubectl get pods",
  ]) {
    const result = classifyShell(command);
    assert.equal(result.kind, "block", command);
    assert.equal(result.actionClass, null, command);
    assert.match(result.reason, /arguments arrive only when it runs/, command);
  }
  assert.equal(gate("xargs kubectl --context ctx-e annotate pod x a=b").action, "block");
});

test("remark 4: a find action with {} is a block, as a word or inside a word", () => {
  for (const command of [
    "find . -name x -exec kubectl get pods {} +",
    "find . -exec kubectl get pod/{} +",
    "find . -exec kubectl get pods --selector=app={} +",
    "find . -execdir kubectl get {} +",
  ]) {
    const result = classifyShell(command);
    assert.equal(result.kind, "block", command);
    assert.match(result.reason, /arguments arrive only when it runs/, command);
  }
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", "{}", ";"]).kind, "block");
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "{}", ";"]).kind, "block");
  // A `{}` that is kubectl's own argument outside find is not a substitution.
  assert.equal(classifyShell("kubectl patch kafka x --type merge -p {}").actionClass, "write");
});

test("remark 4: a program that is not gated under xargs or find is left alone", () => {
  assert.equal(classifyShell("xargs ls").allow, true);
  assert.equal(classifyShell("xargs ls").reason, "Not a cluster or Kafka admin command.");
  assert.equal(classifyShell("find . -name x -exec ls {} +").allow, true);
  assert.equal(classifyShell("find . -name x -exec grep -l foo {} +").reason, "Not a cluster or Kafka admin command.");
  assert.equal(classifyShell("parallel echo ::: a b").allow, true);
  // The old fallback stays: a word that names a gated binary that cannot be lined up is destructive.
  assert.equal(classifyShell("xargs echo oc").actionClass, "destructive");
});

// ---- remark 5: URL with user information on a command line ----------------------------------------------

test("remark 5: a URL with user information in an argument of a gated command is a block", () => {
  for (const command of [
    "kubectl --proxy-url https://user:EXAMPLE@proxy.invalid get pods",
    "kubectl --proxy-url=https://user:EXAMPLE@proxy.invalid get pods",
    "kubectl get pods --server https://user:EXAMPLE@remote.invalid",
    "kubectl get pods -o jsonpath=https://user@remote.invalid/x",
    "oc --proxy-url https://user:EXAMPLE@proxy.invalid get pods",
    "helm repo add demo https://user:EXAMPLE@charts.invalid",
    "helm repo list --repository-config https://user:EXAMPLE@charts.invalid/x",
    "helm --kube-apiserver=https://user:EXAMPLE@remote.invalid list",
    "kafka-topics.sh --bootstrap-server b:9092 --list --command-config https://user:EXAMPLE@cfg.invalid/x",
    "kafka-topics.sh --list --bootstrap-server=https://user:EXAMPLE@b.invalid:9092",
    "sudo kubectl --proxy-url https://user:EXAMPLE@proxy.invalid get pods",
  ]) {
    const result = classifyShell(command);
    assert.equal(result.kind, "block", command);
    assert.match(result.reason, /user information/, command);
  }
  assert.equal(gate("kubectl --context ctx-e --proxy-url https://user:EXAMPLE@proxy.invalid get pods").action, "block");
  assert.equal(classifyArgv(["helm", "repo", "add", "demo", "https://user:EXAMPLE@charts.invalid"]).kind, "block");
});

test("remark 5: a URL without user information is not blocked by this rule", () => {
  assert.equal(classifyShell("kubectl --proxy-url https://proxy.invalid get pods").allow, true);
  assert.equal(classifyShell("kubectl get pods -l owner=a@b.invalid").allow, true);
  assert.notEqual(classifyShell("helm repo add demo https://charts.invalid").kind, "block");
  assert.equal(classifyShell("kafka-topics.sh --list --bootstrap-server b.invalid:9092").allow, true);
  assert.equal(classifyShell("kubectl get pods --server 'https://remote.invalid/a?x=y@z'").allow, true);
  // Another binary is not this gate's business.
  assert.equal(classifyShell("curl https://user:EXAMPLE@charts.invalid").allow, true);
});

// ---- remark 6: a raw mutation follows the ownership rule of the resource it names -----------------------

const PVC_PATH = "/api/v1/namespaces/kafka/persistentvolumeclaims/data-0";
const TOPIC_PATH = "/apis/kafka.strimzi.io/v1beta2/namespaces/kafka/kafkatopics/orders";
const STS_PATH = "/apis/apps/v1/namespaces/kafka/statefulsets/my-cluster-broker";
const PODSET_PATH = "/apis/core.strimzi.io/v1beta2/namespaces/kafka/strimzipodsets/my-cluster-broker";

test("remark 6: a raw delete of a PersistentVolumeClaim is the R2 redirect", () => {
  for (const command of [
    `kubectl --context ctx-e -n kafka delete --raw ${PVC_PATH}`,
    `kubectl --context ctx-e -n kafka delete --raw=${PVC_PATH}`,
    `kubectl --context ctx-e delete --raw '${PVC_PATH}?gracePeriodSeconds=0'`,
    `oc --context ctx-e delete --raw ${PVC_PATH}`,
    "kubectl --context ctx-e delete --raw /api/v1/persistentvolumeclaims/data-0",
    "kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/persistentvolumeclaims",
    `env kubectl --context ctx-e delete --raw ${PVC_PATH}`,
  ]) {
    for (const ownership of [OWNED, MANAGED]) {
      const decision = gate(command, envWith("allow-all", ownership));
      assert.equal(decision.action, "redirect", command);
      assert.equal(decision.redirect.invariant, "ksre:ownership-invariant/R2", command);
    }
  }
  assert.equal(ownershipRedirect(`kubectl delete --raw ${PVC_PATH}`)?.invariant, "ksre:ownership-invariant/R2");
  // Only a delete is the PVC rule: the verb is still read.
  assert.notEqual(gate(`kubectl --context ctx-e replace --raw ${PVC_PATH}`).action, "redirect");
});

test("remark 6: a raw change of a Strimzi custom resource is R3 on a GitOps-managed environment, and a workload is the operator's", () => {
  const managed = envWith("allow-all", MANAGED);
  const unmanaged = envWith("allow-all", OWNED);
  for (const verb of ["delete", "create", "replace"]) {
    const decision = gate(`kubectl --context ctx-e ${verb} --raw ${TOPIC_PATH}`, managed);
    assert.equal(decision.action, "redirect", verb);
    assert.equal(decision.redirect.invariant, "ksre:ownership-invariant/R3", verb);
    assert.notEqual(gate(`kubectl --context ctx-e ${verb} --raw ${TOPIC_PATH}`, unmanaged).action, "redirect", `${verb} unmanaged`);
  }
  assert.equal(gate("kubectl --context ctx-e replace --raw /apis/kafka.strimzi.io/v1beta2/namespaces/kafka/kafkas/my-cluster", managed).redirect?.invariant, "ksre:ownership-invariant/R3");
  assert.equal(gate("kubectl --context ctx-e delete --raw /apis/kafka.strimzi.io/v1beta2/kafkas/my-cluster", managed).redirect?.invariant, "ksre:ownership-invariant/R3");
  for (const environments of [managed, unmanaged]) {
    for (const [verb, apiPath] of [["delete", STS_PATH], ["replace", STS_PATH], ["create", STS_PATH], ["delete", PODSET_PATH], ["replace", PODSET_PATH]]) {
      const decision = gate(`kubectl --context ctx-e ${verb} --raw ${apiPath}`, environments);
      assert.equal(decision.action, "redirect", `${verb} ${apiPath}`);
      // A StatefulSet is R4 and a StrimziPodSet is R5 in the pinned ontology.
      const invariant = apiPath === STS_PATH ? "ksre:ownership-invariant/R4" : "ksre:ownership-invariant/R5";
      assert.equal(decision.redirect.invariant, invariant, `${verb} ${apiPath}`);
    }
  }
});

test("remark 6: a raw mutation whose path names no resource is denied as undetermined, after the evidence check", () => {
  for (const apiPath of [
    "/healthz",
    "https://remote.invalid/api/v1/namespaces/kafka/pods/x",
    "/api",
    "/api/v1",
    "/api/v1/",
    "/apis/apps/v1",
    "/apis/apps",
    "/openapi/v2",
    "api/v1/namespaces/kafka/pods/x",
    "/api/v1//pods",
    "/api/v1/namespaces/kafka/pods/../x",
    "/api/v2/namespaces/kafka/pods/x",
    "",
  ]) {
    const decision = gate(`kubectl --context ctx-e delete --raw ${apiPath}`);
    assert.equal(decision.action, "deny", apiPath);
    assert.equal(decision.redirect, undefined, apiPath);
    assert.match(decision.reason, /ownership/i, apiPath);
    assert.match(decision.reason, /cannot be determined/, apiPath);
  }
  // A second --raw, and a flag with no value.
  assert.equal(gate(`kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x --raw ${PVC_PATH}`).action, "redirect");
  assert.match(gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x --raw /healthz").reason, /cannot be determined/);
  assert.match(gate("kubectl --context ctx-e delete --raw").reason, /cannot be determined/);
  // An ordinary resource path is not a redirect: trust decides.
  assert.equal(gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x").action, "ask");
  assert.equal(gate("kubectl --context ctx-e create --raw /api/v1/namespaces/kafka/configmaps").action, "ask");
  assert.equal(gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka").action, "ask");
  // Read-only trust refuses it anyway.
  assert.equal(gate("kubectl --context ctx-e delete --raw /healthz", envWith("read-only")).action, "deny");
});

test("remark 6: missing or stale evidence is the plain evidence deny, never a redirect or the undetermined deny", () => {
  for (const ownership of [null, STALE]) {
    for (const trust of ["read-only", "ask", "allow-all"]) {
      for (const apiPath of [PVC_PATH, TOPIC_PATH, STS_PATH, "/healthz"]) {
        const decision = gate(`kubectl --context ctx-e -n kafka delete --raw ${apiPath}`, envWith(trust, ownership));
        assert.equal(decision.action, "deny", `${trust} ${apiPath}`);
        assert.equal(decision.redirect, undefined);
        assert.match(decision.reason, /ownership evidence/i);
        assert.match(decision.reason, /recorded or renewed/);
      }
    }
  }
});

test("remark 6: a raw read stays a read and a raw Secret path stays a block", () => {
  assert.equal(gate("kubectl --context ctx-e get --raw /api/v1/namespaces/kafka/pods").action, "allow");
  assert.equal(gate("kubectl --context ctx-e get --raw /healthz").action, "allow");
  assert.equal(gate("kubectl --context ctx-e get --raw /api/v1/namespaces/kafka/secrets/x").action, "block");
  assert.equal(gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/secrets/x").action, "block");
  assert.equal(ownershipRedirect("kubectl get --raw /api/v1/namespaces/kafka/persistentvolumeclaims/data-0"), null);
});

test("remark 6: the namespace of a raw path is the target's namespace, and a different -n makes it ambiguous", () => {
  assert.equal(commandTarget(`kubectl --context ctx-e delete --raw ${PVC_PATH}`).namespace, "kafka");
  assert.equal(commandTarget(`kubectl --context ctx-e delete --raw ${PVC_PATH}`).kubeContext, "ctx-e");
  assert.equal(commandTarget(`kubectl --context ctx-e delete --raw='${TOPIC_PATH}?x=y'`).namespace, "kafka");
  assert.equal(commandTarget(`kubectl --context ctx-e -n kafka delete --raw ${PVC_PATH}`).ambiguous, undefined);
  assert.match(commandTarget(`kubectl --context ctx-e -n other delete --raw ${PVC_PATH}`).ambiguous ?? "", /\S/);
  const decision = gate(`kubectl --context ctx-e -n other delete --raw ${PVC_PATH}`);
  assert.equal(decision.action, "deny");
  assert.match(decision.reason, /cannot be resolved to one environment/);
  // The path's namespace picks the environment when no -n is given.
  const environments = listEnvironments({
    environments: [
      { name: "a", kubeContext: "ctx-e", namespace: "kafka", trust: "ask", ownership: OWNED },
      { name: "b", kubeContext: "ctx-e", namespace: "other", trust: "read-only" },
    ],
  });
  const decided = gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x", environments);
  assert.equal(decided.action, "ask");
  assert.equal(decided.environment, "a");
});

// ---- remark 7: gate keeps argument boundaries ----------------------------------------------------------

async function cli(args) {
  const memory = await mkdtemp(path.join(tmpdir(), "kafka-sre-followup-"));
  // Audit records go to a folder of their own, never into the repo's outbox/.
  const audit = await mkdtemp(path.join(tmpdir(), "kafka-sre-followup-audit-"));
  // --memory goes before `--`, so it is a flag of gate and not a word of the command it judges.
  const split = args.indexOf("--");
  const full = split === -1 ? [...args, "--memory", memory] : [...args.slice(0, split), "--memory", memory, ...args.slice(split)];
  return new Promise((resolve) => {
    const child = spawn(process.execPath, ["src/cli.mjs", ...full], { cwd: root, env: { ...process.env, KAFKA_SRE_AUDIT: audit } });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (code) => resolve({ code, stdout, stderr, memory }));
  });
}

async function configFile() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-followup-config-"));
  const file = path.join(dir, "clusters.json");
  // The CLI uses the real clock, so the evidence is dated today.
  const today = new Date().toISOString();
  await writeFile(file, JSON.stringify({
    environments: [
      { name: "lab", trust: "ask", kubeContext: "kind-lab", namespace: "kafka", ownership: { verifiedAt: today, gitopsManaged: false } },
      { name: "prod", trust: "read-only", kubeContext: "prod-strimzi", namespace: "kafka" },
    ],
  }), "utf8");
  return file;
}

test("remark 7: gate with several words keeps their boundaries, so a quoted jsonpath is allowed", async () => {
  const result = await cli(["gate", "--", "kubectl", "get", "pods", "-o", "jsonpath={.items[*].metadata.name}"]);
  assert.match(result.stdout, /^allow:/);
  assert.equal(result.code, 0, result.stdout);
  // Joined into one string, a jsonpath in braces is a brace expansion with a comma; as separate words it is one argument.
  const braces = "jsonpath={.items[0].metadata.name,.items[1].metadata.name}";
  assert.equal(classifyShell(`kubectl get pods -o ${braces}`).kind, "block");
  const separate = await cli(["gate", "--", "kubectl", "get", "pods", "-o", braces]);
  assert.match(separate.stdout, /^allow:/);
  assert.equal(separate.code, 0, separate.stdout);
});

test("remark 7: gate with one string keeps the string path, so an unquoted glob is still a block", async () => {
  const glob = await cli(["gate", "kubectl get secre?"]);
  assert.match(glob.stdout, /^block:/);
  assert.equal(glob.code, 1);
  const jsonpath = await cli(["gate", "kubectl get pods -o jsonpath={.items[*].metadata.name}"]);
  assert.match(jsonpath.stdout, /^block:/);
  assert.equal(jsonpath.code, 1);
  const quoted = await cli(["gate", "kubectl get pods -o jsonpath='{.items[*].metadata.name}'"]);
  assert.match(quoted.stdout, /^allow:/);
});

test("remark 7: gate with several words still blocks a Secret, a dollar sign and a chaining character in a gated command", async () => {
  for (const words of [
    ["kubectl", "get", "secret", "demo-user"],
    ["kubectl", "get", "pods", "-n", "$NS"],
    ["kubectl", "get", "pods", ";", "rm", "x"],
    ["kubectl", "get", "pods", "-o", "name|cat"],
    ["kubectl", "get", "pods", "-o", "name>out"],
    ["kubectl", "get", "pods", "--token=EXAMPLE"],
    ["kubectl", "get", "pods\n"],
  ]) {
    const result = await cli(["gate", "--", ...words]);
    assert.match(result.stdout, /^block:/, JSON.stringify(words));
    assert.equal(result.code, 1);
  }
  assert.match((await cli(["gate", "--", "ls", "-la"])).stdout, /^allow:/);
});

test("remark 7: gate with several words uses the environment match and the ownership redirect", async () => {
  const config = await configFile();
  // The matched environment is `ask`; losing the match would give the unmatched, read-only answer: deny.
  const mutation = await cli(["gate", "--config", config, "--", "kubectl", "--context", "kind-lab", "-n", "kafka", "annotate", "pod", "x", "a=b"]);
  assert.match(mutation.stdout, /^ask:/);
  assert.equal(mutation.code, 1);
  const pvc = await cli(["gate", "--config", config, "--", "kubectl", "--context", "kind-lab", "-n", "kafka", "delete", "pvc", "data-0"]);
  assert.match(pvc.stdout, /^redirect:/);
  assert.equal(pvc.code, 1);
  const raw = await cli(["gate", "--config", config, "--", "kubectl", "--context", "kind-lab", "delete", "--raw", PVC_PATH]);
  assert.match(raw.stdout, /^redirect:/);
  const read = await cli(["gate", "--config", config, "--", "kubectl", "--context", "prod-strimzi", "get", "pods", "-o", "jsonpath={.items[*].metadata.name}"]);
  assert.match(read.stdout, /^allow:/);
  assert.equal(read.code, 0);
  const prod = await cli(["gate", "--config", config, "--", "kubectl", "--context", "prod-strimzi", "-n", "kafka", "delete", "kafka", "payments"]);
  assert.match(prod.stdout, /^deny:/);
  // The single-string path gives the same answers.
  const single = await cli(["gate", "--config", config, "kubectl --context kind-lab -n kafka delete pvc data-0"]);
  assert.match(single.stdout, /^redirect:/);
});

test("remark 7: enforceArgv classifies words with the same target matching and redirect as the string path", async () => {
  const environments = envWith("ask");
  const mod = await import("../src/environments.mjs");
  assert.equal(typeof mod.enforceArgv, "function", "enforceArgv is exported");
  const run = (argv, envs = environments) => mod.enforceArgv(argv, envs, { now: NOW });
  assert.equal(run(["kubectl", "get", "pods", "-o", "jsonpath={.items[*].metadata.name}"]).action, "allow");
  assert.equal(run(["kubectl", "--context", "ctx-e", "annotate", "pod", "x", "a=b"]).action, "ask");
  assert.equal(run(["kubectl", "--context", "ctx-e", "delete", "pvc", "data-0"]).redirect.invariant, "ksre:ownership-invariant/R2");
  assert.equal(run(["kubectl", "--context", "ctx-e", "delete", "--raw", PVC_PATH]).redirect.invariant, "ksre:ownership-invariant/R2");
  assert.equal(run(["kubectl", "--context", "ctx-e", "delete", "pod", "x"], envWith("ask", null)).action, "deny");
  assert.equal(run(["kubectl", "--context", "ctx-e", "get", "secrets"]).action, "block");
  assert.equal(run(["kubectl", "get", "pods", ";", "rm", "x"]).action, "block");
  assert.equal(run(["kubectl", "--context", "ctx-e", "--context", "other", "delete", "pod", "x"]).action, "deny");
  assert.equal(run(["ssh", "remote.invalid", "kubectl", "--context", "ctx-e", "annotate", "pod", "x", "a=b"]).action, "deny");
  assert.equal(run([]).action, "block");
  assert.equal(run("kubectl get pods").action, "block");
  assert.equal(run(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "nodes", ";"]).action, "allow");
});

test("remark 7: classifyArgv checks the chaining characters in every word of an argv that runs a gated command, and a find ; word is the exception", () => {
  for (const argv of [
    ["kubectl", "get", "pods", ";", "rm"],
    ["kubectl", "get", "pods&"],
    ["helm", "list", "|", "cat"],
    ["kafka-topics.sh", "--list", "--bootstrap-server", "b:9092", "`id`"],
    ["env", "kubectl", "get", "pods", "a>b"],
  ]) {
    assert.equal(classifyArgv(argv).kind, "block", JSON.stringify(argv));
  }
  assert.equal(classifyArgv(["echo", "a;b"]).allow, true);
  assert.equal(classifyArgv(["kubectl", "get", "pods", "-o", "jsonpath={.items[*].metadata.name}"]).allow, true);
  // A find action ends at a lone `;`, which belongs to find and not to the gated command. A `\;` word is
  // an argument of the command, and holds a chaining character.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";"]).allow, true);
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", "\\;"]).kind, "block");
});

test("remark 7: when an argv holds a gated command, a chaining character in any word of it is a block", () => {
  for (const argv of [
    ["nice", "-n", "5;kubectl delete pod x", "kubectl", "get", "pods"],
    ["env", "A=1;rm -rf x", "kubectl", "get", "pods"],
    ["sudo", "-u", "a&b", "kubectl", "get", "pods"],
    ["timeout", "-s", "K|L", "5", "kubectl", "get", "pods"],
    ["find", ".", "-name", "a;b", "-exec", "kubectl", "get", "pods", ";"],
    ["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "nodes", ";", ";"],
  ]) {
    assert.equal(classifyArgv(argv).kind, "block", JSON.stringify(argv));
  }
  // The ; that ends a find action is the one exception, and a word with no gated command is not this gate's business.
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "nodes", ";"]).allow, true);
  assert.equal(classifyArgv(["nice", "-n", "5", "echo", "a;b"]).allow, true);
  assert.equal(classifyArgv(["find", ".", "-name", "a;b", "-exec", "ls", ";"]).allow, true);
});

// ---- follow-up review: remarks 1 to 7 again --------------------------------------------------------------

test("remark 1: a value is judged with the same predicate as a key", () => {
  const tool = "mcp__sr__get_subjects";
  for (const args of [
    { config: "basic.auth.user.info=user:EXAMPLE" },
    { config: "aws_secret_access_key=EXAMPLE" },
    { config: "secret_key=EXAMPLE" },
    { config: "token_value=EXAMPLE" },
    { header: "Cookie: session=EXAMPLE" },
    { header: "X-Auth: EXAMPLE" },
    { header: "creds=EXAMPLE" },
    { header: "set-cookie = a" },
    { headers: [["Authorization", "Token EXAMPLE"]] },
    { headers: [["Proxy-Authorization", "x"]] },
    { headers: ["Cookie"] },
    { header: "  Set-Cookie  " },
    { body: '{"client_secret": "EXAMPLE"}' },
  ]) {
    assert.equal(classifyTool(tool, args).kind, "block", JSON.stringify(args));
  }
  for (const args of [
    { topic: "payment-tokens" },
    { topic: "auth-events" },
    { note: "a topic about cookies" },
    { note: "author: jane" },
    { note: "key: value" },
    { url: "http://example.invalid:8081/subjects" },
  ]) {
    assert.equal(classifyTool(tool, args).allow, true, JSON.stringify(args));
  }
});

test("remark 5: a URL with user information in an assignment, or a scheme-relative one, is a block", () => {
  for (const command of [
    "HTTPS_PROXY=http://u:pw@proxy.invalid kubectl --context ctx-e get pods",
    "env HTTPS_PROXY=http://u:pw@proxy.invalid kubectl --context ctx-e get pods",
    "FOO=1 env BAR=https://u@h.invalid helm list",
    "kubectl --context ctx-e get pods --server=//u:pw@h.invalid",
    "kubectl --context ctx-e get pods --server //u:pw@h.invalid",
  ]) {
    assert.equal(classifyShell(command).kind, "block", command);
    assert.equal(gate(command).action, "block", command);
  }
  assert.equal(classifyShell("HTTPS_PROXY=http://proxy.invalid kubectl --context ctx-e get pods").allow, true);
  assert.equal(classifyShell("kubectl --context ctx-e get pods --server=//h.invalid/a@b").allow, true);
  assert.equal(classifyShell("curl https://user:pw@h.invalid").allow, true);
});

test("remark 6: a raw path is a determined owner only for a resource, a name, and status or scale", () => {
  const proxy = "/api/v1/namespaces/kafka/services/my-connect-api:8083/proxy/connectors";
  for (const trust of ["allow-all", "ask", "read-only"]) {
    for (const command of [
      `kubectl --context ctx-e create --raw ${proxy}/x/restart -f c.json`,
      `kubectl --context ctx-e delete --raw ${proxy}/my-connector`,
      "kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x/proxy/whatever",
      "kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x/exec",
      "kubectl --context ctx-e create --raw /api/v1/namespaces/kafka/pods/x/attach",
      "kubectl --context ctx-e create --raw /api/v1/namespaces/kafka/pods/x/portforward",
      "kubectl --context ctx-e replace --raw /api/v1/namespaces/kafka/pods/x/ephemeralcontainers",
      "kubectl --context ctx-e delete --raw /api/v1/watch/namespaces/kafka/persistentvolumeclaims/data-0",
      "kubectl --context ctx-e delete --raw /api/v1/proxy/namespaces/kafka/pods/x",
      "kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/finalize",
    ]) {
      const decision = gate(command, envWith(trust));
      assert.equal(decision.action, "deny", `${trust}: ${command}`);
      assert.equal(decision.redirect, undefined, command);
      if (trust !== "read-only") assert.match(decision.reason, /cannot be determined/, command);
    }
  }
  assert.equal(gate("kubectl --context ctx-e replace --raw /apis/apps/v1/namespaces/kafka/statefulsets/b/scale").redirect?.invariant, "ksre:ownership-invariant/R4");
  assert.equal(gate("kubectl --context ctx-e replace --raw /apis/apps/v1/namespaces/kafka/statefulsets/b/status").redirect?.invariant, "ksre:ownership-invariant/R4");
  assert.equal(gate("kubectl --context ctx-e replace --raw /apis/core.strimzi.io/v1beta2/namespaces/kafka/strimzipodsets/b/status").redirect?.invariant, "ksre:ownership-invariant/R5");
  assert.equal(gate("kubectl --context ctx-e delete --raw /api/v1/namespaces/kafka/pods/x").action, "ask");
  assert.equal(gate("kubectl --context ctx-e get --raw /api/v1/namespaces/kafka/pods/x/log").action, "allow");
});

test("remark 3: env -S and abbreviated long options are read by the env logic, and exec -c clears the environment", () => {
  for (const command of [
    `env -S '-i ${ANNOTATE}'`,
    `env -S '-u KUBECONFIG ${ANNOTATE}'`,
    `env -S '-u HOME FOO=1 ${DELETE_POD}'`,
    `env -i -S '${ANNOTATE}'`,
    `env --ig ${ANNOTATE}`,
    `env --ignore ${ANNOTATE}`,
    `env --ignore-env ${ANNOTATE}`,
    `env --uns=KUBECONFIG ${ANNOTATE}`,
    `env --unse HOME ${ANNOTATE}`,
    `env --unset=HELM_NAMESPACE ${ANNOTATE}`,
    `exec -c ${ANNOTATE}`,
    `exec -cl ${ANNOTATE}`,
    `exec -a name -c ${ANNOTATE}`,
    `genv -i ${ANNOTATE}`,
    `genv -u KUBECONFIG ${ANNOTATE}`,
  ]) {
    const decision = gate(command);
    assert.equal(decision.action, "deny", command);
    assert.match(decision.reason, /cannot be resolved to one environment/, command);
  }
  assert.equal(gate(`env -S '${ANNOTATE}'`).action, "allow");
  assert.equal(gate(`env -S '-u FOO ${ANNOTATE}'`).action, "allow");
  assert.equal(gate(`env --uns=FOO ${ANNOTATE}`).action, "allow");
  assert.equal(gate(`exec -a name ${ANNOTATE}`).action, "allow");
  assert.equal(gate(`env -S '-i ${LOCAL_READ}'`).action, "allow");
  assert.equal(gate(`env -S '-i ${LOCAL_SECRET}'`).action, "block");
});

test("remark 3: pkexec, run0, setpriv, sg, chroot, autossh and mosh run words as another user or host", () => {
  // The simple form (leading flags, then the gated binary) is read through, with the elsewhere fact.
  for (const prefix of ["pkexec", "run0", "setpriv --reuid=1000", "pkexec --disable-internal-agent"]) {
    for (const body of [ANNOTATE, DELETE_POD]) {
      for (const trust of ["allow-all", "ask"]) {
        const decision = gate(`${prefix} ${body}`, envWith(trust));
        assert.equal(decision.action, "deny", `${trust}: ${prefix} ${body}`);
        assert.match(decision.reason, /cannot be resolved to one environment/, prefix);
      }
    }
    assert.equal(classifyShell(`${prefix} ${LOCAL_READ}`).allow, true, prefix);
    assert.equal(gate(`${prefix} ${LOCAL_READ}`).action, "allow", prefix);
    assert.equal(gate(`${prefix} ${LOCAL_SECRET}`).action, "block", prefix);
    assert.match(commandTarget(`${prefix} ${ANNOTATE}`).ambiguous ?? "", /another (?:user|host)|root/, prefix);
  }
  // Any other form that names a gated binary is unclear and refused, except that a Secret is always a block.
  for (const prefix of ["sg admin -c", "chroot /x", "autossh host", "autossh -M 0 host", "mosh host --", "pkexec --user bob"]) {
    for (const body of [ANNOTATE, DELETE_POD, LOCAL_READ]) {
      const command = prefix.endsWith("-c") ? `${prefix} '${body}'` : `${prefix} ${body}`;
      assert.equal(classifyShell(command).actionClass, "destructive", command);
      assert.notEqual(classifyShell(command).reason, "Not a cluster or Kafka admin command.", command);
      for (const trust of ["allow-all", "ask"]) {
        const decision = gate(command, envWith(trust));
        assert.equal(decision.action, "deny", `${trust}: ${command}`);
        assert.match(decision.reason, /cannot be resolved to one environment/, command);
      }
    }
    const secret = prefix.endsWith("-c") ? `${prefix} '${LOCAL_SECRET}'` : `${prefix} ${LOCAL_SECRET}`;
    assert.equal(gate(secret).action, "block", secret);
    assert.match(commandTarget(`${prefix} ${ANNOTATE}`).ambiguous ?? "", /another (?:user|host)|root/, prefix);
  }
  for (const command of ["pkexec ls", "run0 ls -la", "setpriv --reuid=1000 ls", "sg admin -c ls", "chroot /x ls", "autossh host ls", "mosh host -- ls"]) {
    assert.equal(classifyShell(command).allow, true, command);
    assert.equal(gate(command).action, "allow", command);
  }
});

test("remark 3: ssh -- and clusters of short flags are parsed, so ordinary reads are not refused", () => {
  assert.equal(gate(`ssh remote.invalid -- ${LOCAL_READ}`).action, "allow");
  assert.equal(gate(`ssh remote.invalid -- ${LOCAL_WRITE}`).action, "deny");
  assert.equal(gate(`ssh -tp 22 remote.invalid ${LOCAL_SECRET}`).action, "block");
  assert.equal(gate(`ssh -tp 22 remote.invalid ${LOCAL_READ}`).action, "allow");
  assert.equal(gate(`ssh -tp 22 remote.invalid ${LOCAL_WRITE}`).action, "deny");
  assert.equal(gate(`sudo -iu root ${LOCAL_READ}`).action, "allow");
  assert.equal(gate(`sudo -iu root ${LOCAL_SECRET}`).action, "block");
  assert.equal(gate(`sudo -iu root ${LOCAL_WRITE}`).action, "deny");
  assert.equal(gate(`sudo -u root ${LOCAL_WRITE}`).action, "deny");
});

test("remark 4: parallel -S is a block, because its arguments arrive at run time, and the elsewhere reason is still recorded", () => {
  const command = `parallel -S remote.invalid ${ANNOTATE} ::: x`;
  assert.equal(gate(command).action, "block");
  assert.equal(classifyShell(command).kind, "block");
  assert.match(commandTarget(command).ambiguous ?? "", /another host/);
});

test("remark 2: ordinary work through find, xargs, ssh, sudo, su and the like stays allowed", () => {
  for (const command of [
    "find . -name x -exec grep y {} +",
    "xargs grep y",
    "ssh host ls",
    "sudo ls",
    "su -c ls",
    "parallel echo ::: a",
    "env -i node x.js",
    "git log",
    "node --test tests/",
    "gh pr view 8",
    "curl https://user@example.invalid",
    "pkexec ls",
    "chroot /x ls",
  ]) {
    assert.equal(classifyShell(command).allow, true, command);
    assert.equal(gate(command).action, "allow", command);
  }
});

test("remark 7: gate with a first word that holds spaces is judged as one command line, and --memory stays out of it", async () => {
  const delete_ = await cli(["gate", "--", "kubectl delete ns kafka", "--wait"]);
  assert.match(delete_.stdout, /^(?:deny|ask|block|redirect):/);
  assert.equal(delete_.code, 1);
  const read = await cli(["gate", "--", "kubectl get pods", "-n", "kafka"]);
  assert.match(read.stdout, /^allow:/);
  assert.equal(read.code, 0);
  // The action is recorded in the temporary memory, not in the repository's own.
  const month = new Date().toISOString().slice(0, 7);
  const log = await readFile(path.join(read.memory, "actions", month, "log.jsonl"), "utf8");
  assert.match(log, /allow kubectl get pods -n kafka/);
  assert.equal(log.includes("--memory"), false);
});

// ---- second review: items 1 to 9 ---------------------------------------------------------------------------

test("remark 4: an escaped brace is a brace to the shell, so a find action with it is a block", () => {
  for (const command of [
    "find secrets -maxdepth 0 -exec kubectl --context ctx-e get -o yaml \\{\\} +",
    "find secrets -maxdepth 0 -exec kubectl --context ctx-e get -o yaml {\\} +",
    "find secrets -maxdepth 0 -exec kubectl --context ctx-e get -o yaml \\{} +",
    "find . -exec kubectl --context ctx-e delete pod \\{\\} +",
    "find . -exec kubectl --context ctx-e delete pod x-\\{\\} +",
  ]) {
    assert.equal(classifyShell(command).kind, "block", command);
    assert.equal(gate(command).action, "block", command);
  }
  // An escaped plus or semicolon still is an ordinary argument or a chaining character, as before.
  assert.equal(classifyShell("find . -exec kubectl --context ctx-e get pods +").allow, true);
});

test("remark 3: su and runuser read --command, --session-command and their abbreviations, with = or a separate value", () => {
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = envWith(trust);
    for (const command of [
      "su --session-command='kubectl --context ctx-e annotate pod x a=b'",
      "su --comm='kubectl --context ctx-e annotate pod x a=b'",
      "su --command 'kubectl --context ctx-e annotate pod x a=b'",
      "su --se='kubectl --context ctx-e annotate pod x a=b' root",
      "su --sess 'kubectl --context ctx-e annotate pod x a=b'",
      "su root --session-command='kubectl --context ctx-e annotate pod x a=b'",
      "runuser -l r --comm='kubectl --context ctx-e annotate pod x a=b'",
      "runuser -l r --command='kubectl --context ctx-e annotate pod x a=b'",
      "runuser r --session-command='kubectl --context ctx-e annotate pod x a=b'",
    ]) {
      const decision = gate(command, environments);
      assert.equal(decision.action, "deny", `${trust}: ${command}`);
      assert.match(decision.reason, /cannot be resolved to one environment/, command);
    }
  }
  assert.equal(gate("su --session-command='kubectl --context ctx-e delete pvc d'").action, "deny");
  for (const command of [
    "su --comm='kubectl --context ctx-e get secrets'",
    "runuser -l r --comm='kubectl --context ctx-e get secrets'",
    "su --session-command='kubectl --context ctx-e get secrets'",
  ]) {
    assert.equal(gate(command).action, "block", command);
  }
  assert.equal(gate("su --comm='kubectl --context ctx-e -n kafka get pods'").action, "allow");
  assert.equal(gate("su --command=ls").action, "allow");
});

test("remark 3: flock and script read --command in the = form and abbreviated, and ssh reads -o RemoteCommand", () => {
  for (const command of [
    "flock /tmp/l --command='kubectl --context ctx-e annotate pod x a=b'",
    "flock /tmp/l --comm='kubectl --context ctx-e annotate pod x a=b'",
    "flock --com 'kubectl --context ctx-e annotate pod x a=b' /tmp/l",
    "script -q --command='kubectl --context ctx-e annotate pod x a=b' /dev/null",
    "script -q --comm='kubectl --context ctx-e annotate pod x a=b' /dev/null",
    "script -qc 'kubectl --context ctx-e annotate pod x a=b' /dev/null",
  ]) {
    assert.equal(classifyShell(command).actionClass, "write", command);
    assert.equal(gate(command).action, "allow", command);
  }
  assert.equal(gate("flock /tmp/l --command='kubectl --context ctx-e delete pvc d'").action, "redirect");
  assert.equal(gate("script -q --command='kubectl --context ctx-e get secrets' /dev/null").action, "block");
  for (const command of [
    "ssh -o RemoteCommand='kubectl --context ctx-e annotate pod x a=b' h",
    "ssh -oRemoteCommand='kubectl --context ctx-e annotate pod x a=b' h",
    "ssh -o remotecommand='kubectl --context ctx-e annotate pod x a=b' h",
    "ssh -o 'RemoteCommand kubectl --context ctx-e annotate pod x a=b' h",
    "ssh -o RemoteCommand='kubectl --context ctx-e delete pvc d' h",
  ]) {
    for (const trust of ["allow-all", "ask"]) {
      assert.equal(gate(command, envWith(trust)).action, "deny", `${trust}: ${command}`);
    }
  }
  assert.equal(gate("ssh -o RemoteCommand='kubectl --context ctx-e get secrets' h").action, "block");
  assert.equal(gate("ssh -o RemoteCommand='kubectl --context ctx-e get pods' h").action, "allow");
  assert.equal(gate("ssh -o StrictHostKeyChecking=no h ls").action, "allow");
});

test("remark 3: a gated binary glued to a flag with = makes the call at least unclear, never not-a-cluster", () => {
  for (const command of [
    "sudo --foo=kubectl get pods",
    "su --shell=/bin/sh --weird='kubectl --context ctx-e get pods'",
    "ssh h --opt=kubectl",
    "nohup --x=/usr/bin/kubectl",
  ]) {
    const result = classifyShell(command);
    assert.notEqual(result.reason, "Not a cluster or Kafka admin command.", command);
    assert.equal(result.allow, false, command);
  }
  assert.equal(classifyShell("sudo --foo=bar ls").allow, true);
  assert.equal(classifyShell("env FOO=bar ls").allow, true);
});

test("remark 3: env -S in a cluster of short flags, and nested -S, are read by the env logic", () => {
  for (const command of [
    `env -vS -i ${ANNOTATE}`,
    `env -vS-i ${ANNOTATE}`,
    `env -vS '-u KUBECONFIG' ${ANNOTATE}`,
    `env -S '-vS -i' ${ANNOTATE}`,
    `env -S '-S -i' ${ANNOTATE}`,
    `env -S '-S -S -i' ${ANNOTATE}`,
    `env -iS '${LOCAL_WRITE}'`,
    `env --split-string='-vS -i' ${ANNOTATE}`,
    `genv -vS -i ${ANNOTATE}`,
  ]) {
    for (const trust of ["allow-all", "ask"]) {
      const decision = gate(command, envWith(trust));
      assert.equal(decision.action, "deny", `${trust}: ${command}`);
      assert.match(decision.reason, /cannot be resolved to one environment/, command);
    }
  }
  assert.equal(gate(`env -vS '-u FOO' ${ANNOTATE}`).action, "allow");
  assert.equal(gate(`env -vS-v ${ANNOTATE}`).action, "allow");
  assert.equal(gate(`env -S '-vS -i' ${LOCAL_SECRET}`).action, "block");
  // Past the bound the result is unclear, so a mutation is refused and a call that names nothing is left alone.
  const deep = `env -S '${"-S ".repeat(12)}-v' ${ANNOTATE}`;
  assert.equal(classifyShell(deep).actionClass, "destructive");
  assert.equal(gate(deep).action, "deny");
  assert.equal(classifyShell(`env -S '${"-S ".repeat(12)}-v' ls`).allow, true);
});

test("remark 2: a mixed find takes its class and its trust from the same place, so a mutation is ambiguous", () => {
  const two = listEnvironments({
    environments: [
      { name: "dev", kubeContext: "ctx-dev", namespace: "kafka", trust: "allow-all", ownership: OWNED },
      { name: "prod", kubeContext: "ctx-prod", namespace: "kafka", trust: "read-only", ownership: OWNED },
    ],
  });
  const mixed = ["find", ".", "-exec", "python3", "h.py", "kubectl", "--context", "ctx-prod", "delete", "pod", "x", "{}", "+", "-exec", "kubectl", "--context", "ctx-dev", "get", "pods"];
  assert.match(commandTarget(mixed).ambiguous ?? "", /\S/);
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = listEnvironments({
      environments: [
        { name: "dev", kubeContext: "ctx-dev", namespace: "kafka", trust, ownership: OWNED },
        { name: "prod", kubeContext: "ctx-prod", namespace: "kafka", trust: "read-only", ownership: OWNED },
      ],
    });
    assert.equal(argvGate(mixed, environments).action, "deny", trust);
  }
  assert.equal(argvGate(mixed, two).action, "deny");
  // An unclear action and a dynamic program word count like a gated one.
  const dynamic = ["find", ".", "-exec", "$X", "delete", "pod", "x", ";", "-exec", "kubectl", "--context", "ctx-dev", "get", "pods", ";"];
  assert.match(commandTarget(dynamic).ambiguous ?? "", /\S/);
  // Reads only, or one command alone, stay as they were.
  assert.equal(commandTarget(["find", ".", "-exec", "kubectl", "--context", "ctx-dev", "get", "pods", ";", "-exec", "kubectl", "--context", "ctx-dev", "get", "nodes", ";"]).ambiguous, undefined);
});

test("remark 1: a name is the whole run of characters before : or =, and an x- header name that passes the key test is a block", () => {
  const tool = "mcp__sr__get_subjects";
  for (const args of [
    { a: "headers[cookie]=EXAMPLE" },
    { a: "(auth)=EXAMPLE" },
    { a: "auth/basic=EXAMPLE" },
    { a: "x.cookie.value:EXAMPLE" },
    { a: "{headers[cookie]: x}" },
    { headers: [["X-Auth-Token", "EXAMPLE"]] },
    { h: "x-api-key" },
    { h: "X-Auth" },
    { h: "  X-Amz-Security-Token  " },
    { h: "x-session-cookie" },
  ]) {
    assert.equal(classifyTool(tool, args).kind, "block", JSON.stringify(args));
  }
  for (const args of [
    { topic: "payment-tokens" },
    { topic: "auth-events" },
    { h: "x-request-id" },
    { h: "x-forwarded-for" },
    { note: "note, author: jane" },
    { note: "X-Auth Header: EXAMPLE" },
  ]) {
    assert.equal(classifyTool(tool, args).allow, true, JSON.stringify(args));
  }
});

test("remark 3: a command behind a wrapper whose flags are not parsed is read through only in the simple form, and a Secret is a block however it is wrapped", () => {
  for (const command of [
    `pkexec ${LOCAL_SECRET}`,
    "chroot /x kubectl get secrets",
    "autossh -M 0 host kubectl --context ctx-e get secrets",
    "runuser -u r -s /bin/sh -- kubectl --context ctx-e get secrets",
    "runuser -u r -g wheel kubectl --context ctx-e get secrets",
    "sudo python3 h.py kubectl get secret x",
    "sg admin -c 'kubectl get secrets'",
    "sudo nice -n 5 kubectl --context ctx-e -n kafka get --token=EXAMPLE pods",
  ]) {
    assert.equal(classifyShell(command).kind, "block", command);
    assert.equal(gate(command).action, "block", command);
  }
  assert.equal(gate(`pkexec ${LOCAL_READ}`).action, "allow");
  assert.equal(gate(`pkexec ${LOCAL_WRITE}`).action, "deny");
  assert.equal(gate(`pkexec -- ${LOCAL_READ}`).action, "allow");
  // A tail that is only the program name is not a Secret read: it stays unclear and refused.
  assert.equal(classifyShell("ssh host which kubectl").actionClass, "destructive");
  assert.equal(classifyShell("sudo cp kubectl /usr/local/bin/").actionClass, "destructive");
});

test("remark 5: a user-information URL glued to a short flag, or anywhere in a word of a gated command, is a block", () => {
  for (const command of [
    "kubectl --context ctx-e get pods -s//u:pw@h.invalid",
    "kubectl --context ctx-e get pods -sx//u:pw@h.invalid",
    "kubectl --context ctx-e get pods --proxy-url=x//u:pw@h.invalid",
    "kubectl --context ctx-e get pods -o jsonpath=a//u@b",
  ]) {
    assert.equal(classifyShell(command).kind, "block", command);
  }
  assert.equal(classifyShell("kubectl --context ctx-e get pods -s//h.invalid/a@b").allow, true);
  assert.equal(classifyShell("curl -s//u:pw@h.invalid").allow, true);
});

test("remark 7: only a ; word that a real find consumed as the end of an action is exempt in an argv", () => {
  const tail = ["kubectl", "--context", "ctx-e", "delete", "ns", "kafka"];
  for (const argv of [
    ["sh", "-c", "kubectl --context ctx-e get pods", "-exec", ";", ...tail],
    ["sh", "-c", "kubectl --context ctx-e get pods", "find", "-exec", ";", ...tail],
    ["kubectl", "--context", "ctx-e", "get", "pods", "-exec", ";"],
    ["find", ".", "-exec", "kubectl", "get", "pods", ";", ";"],
    ["env", "-exec", "kubectl", "get", "pods", ";"],
  ]) {
    assert.equal(classifyArgv(argv).kind, "block", JSON.stringify(argv));
  }
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";"]).allow, true);
  assert.equal(classifyArgv(["find", ".", "-exec", "kubectl", "get", "pods", ";", "-exec", "kubectl", "get", "nodes", ";"]).allow, true);
  assert.equal(classifyArgv(["nice", "find", ".", "-exec", "kubectl", "get", "pods", ";"]).allow, true);
});

// ---- third review: items 1 to 5 ------------------------------------------------------------------------------

test("remark 3: in flock and script a letter that takes a value ends the command flag, and every command flag counts", () => {
  const READ = "kubectl --context ctx-e get pods";
  const PVC = "kubectl --context ctx-e delete pvc d";
  for (const command of [
    `script -Tc '${READ}' -c '${PVC}'`,
    `script -Bc '${READ}' -c '${PVC}'`,
    `script -Ic '${READ}' -c '${PVC}'`,
    `script -Oc '${READ}' -c '${PVC}'`,
    `script -qTc '${READ}' -c '${PVC}'`,
    `flock -wc '${READ}' -c '${PVC}'`,
    `flock -w 5 /tmp/l -c '${READ}' -c '${PVC}'`,
    `script -c '${READ}' -c '${PVC}' /dev/null`,
    `script -c '${PVC}' --command='${READ}' /dev/null`,
  ]) {
    for (const trust of ["allow-all", "ask", "read-only"]) {
      const action = gate(command, envWith(trust)).action;
      assert.ok(["deny", "redirect"].includes(action), `${trust}: ${command}: ${action}`);
    }
  }
  assert.equal(gate(`script -qc '${READ}' /dev/null`).action, "allow");
  assert.equal(gate(`script -q -c '${READ}' /dev/null`).action, "allow");
  assert.equal(gate(`flock -w 5 /tmp/l -c '${READ}'`).action, "allow");
  assert.equal(gate(`flock -nc '${READ}' /tmp/l`).action, "allow");
  // A glued value is the flag's value, not a command: -Tc is a timing file named c.
  assert.equal(classifyShell("script -Tc /dev/null").allow, true);
});

test("remark 3: a gated binary after a NAME=value word is not split, only one glued to a flag is", () => {
  for (const command of [
    "sudo make TOOL=kubectl install",
    "sudo make KUBECTL=kubectl",
    "ssh h make KUBECTL=kubectl deploy",
    "timeout 5 make TOOL=kubectl",
    "timeout 5 env KUBECTL=kubectl make",
  ]) {
    assert.equal(classifyShell(command).allow, true, command);
    assert.equal(gate(command).action, "allow", command);
  }
  for (const command of [
    "su --session-command=kubectl --context ctx-e get pods",
    "sudo --foo=kubectl get pods",
    "ssh h --opt=kubectl",
  ]) {
    assert.equal(classifyShell(command).allow, false, command);
  }
});

test("remark 1: a name stops at ?, & and #, so a URL or path is judged by its parameter, and an x- header must end in a credential word", () => {
  const tool = "mcp__sr__get_subjects";
  for (const value of [
    "http://sr:8081/subjects/auth-events-value/versions?deleted=true",
    "subjects/token-service-value/versions/latest?x=1",
    "/api/auth?page=1",
    "https://grafana/d/auth-events?var-x=1",
    "dashboards/credentials-rotation?from=now-1h",
    "x-auth-events",
    "x-request-id",
  ]) {
    assert.equal(classifyTool(tool, { v: value }).allow, true, value);
  }
  for (const value of [
    "https://sr.invalid/x?token=EXAMPLE",
    "a=1&password=EXAMPLE",
    "page#cookie=EXAMPLE",
    "headers[cookie]=EXAMPLE",
    "(auth)=EXAMPLE",
    "auth/basic=EXAMPLE",
    "X-Auth-Token",
    "x-api-key",
    "X-Auth",
    "x-amz-security-token",
    "x-session-cookie",
  ]) {
    assert.equal(classifyTool(tool, { v: value }).kind, "block", value);
  }
});

test("remark 3: env -S reads \\_ and the other escapes as a space, so the line is split as env splits it", () => {
  const plain = "kubectl --context ctx-e delete pvc d";
  const escaped = "kubectl\\_--context\\_ctx-e\\_delete\\_pvc\\_d";
  for (const trust of ["allow-all", "ask", "read-only"]) {
    const environments = envWith(trust);
    for (const separator of ["\\_", "\\t", "\\n", "\\f", "\\r", "\\v"]) {
      const line = plain.split(" ").join(separator);
      const decision = gate(`env -S '${line}'`, environments);
      assert.equal(decision.action, gate(plain, environments).action, `${trust}: ${separator}`);
      assert.notEqual(decision.action, "allow", `${trust}: ${separator}`);
    }
    assert.equal(gate(`env -S '${escaped}'`, environments).action, gate(plain, environments).action, trust);
  }
  assert.equal(gate("env -S 'kubectl\\_--context\\_ctx-e\\_-n\\_kafka\\_get\\_pods'").action, "allow");
  assert.equal(gate("env -S 'kubectl\\_--context\\_ctx-e\\_get\\_secrets'").action, "block");
  assert.equal(gate("env -S '-i\\_kubectl\\_--context\\_ctx-e\\_annotate\\_pod\\_x\\_a=b'").action, "deny");
});

test("remark 3: only pkexec, run0 and setpriv are read through; for sg, chroot, autossh and mosh the first word is not the program", () => {
  for (const command of [
    "chroot kubectl get --context ctx-e delete pvc d",
    "sg kubectl get pods",
    "mosh -- kubectl --context ctx-e get pods",
    "chroot -- kubectl --context ctx-e get pods",
    "autossh kubectl get pods",
    "mosh host kubectl --context ctx-e get pods",
    "sg staff kubectl --context ctx-e get pods",
  ]) {
    assert.equal(classifyShell(command).allow, false, command);
    for (const trust of ["allow-all", "ask", "read-only"]) {
      assert.equal(gate(command, envWith(trust)).action, "deny", `${trust}: ${command}`);
    }
  }
  for (const command of ["chroot /x kubectl get secrets", "autossh -M 0 host kubectl --context ctx-e get secrets", "sg staff kubectl get secrets", "mosh -- kubectl get secrets"]) {
    assert.equal(gate(command).action, "block", command);
  }
  assert.equal(gate("pkexec kubectl --context ctx-e get pods").action, "allow");
  assert.equal(gate("run0 -u r kubectl --context ctx-e get pods").action, "deny");
  for (const command of ["chroot /x ls", "sg staff ls", "mosh host ls", "autossh -M 0 host ls"]) {
    assert.equal(gate(command).action, "allow", command);
  }
});
