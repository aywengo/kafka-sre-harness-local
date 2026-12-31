import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { decide, enforceShell, enforceTool, listEnvironments } from "../src/environments.mjs";

async function example() {
  return listEnvironments(await loadJson(new URL("../config/clusters.example.json", import.meta.url)));
}

test("the example file has a trust level on every environment", async () => {
  const environments = await example();
  assert.deepEqual(environments.map((env) => [env.name, env.trust]), [
    ["lab", "allow-all"],
    ["demo", "ask"],
    ["prod", "read-only"],
  ]);
});

// The clock for every test that uses the example file: its evidence is dated 2026-12-01.
const NOW = new Date("2026-12-02T00:00:00Z");
const OWNED = { verifiedAt: "2026-12-01", gitopsManaged: false };

test("trust follows the kube context and never unlocks a hard block", async () => {
  const environments = await example();
  const lab = enforceShell("kubectl --context kind-lab -n kafka annotate pod lab-broker-0 example=true", environments, { now: NOW });
  assert.equal(lab.kind, "allow");
  assert.equal(lab.allow, true);
  assert.equal(lab.action, "allow");
  assert.equal(lab.actionClass, "write");
  assert.equal(lab.ownership, "fresh");
  const labDelete = enforceShell("kubectl --context kind-lab -n kafka delete pod lab-broker-0", environments, { now: NOW });
  assert.equal(labDelete.kind, "confirm", "a destructive call needs approval even under allow-all");
  assert.equal(labDelete.action, "ask");
  assert.equal(labDelete.allow, false);
  assert.match(labDelete.reason, /approval for each call/);
  const demo = enforceShell("kubectl --context kind-strimzi -n kafka delete pod demo-broker-0", environments, { now: NOW });
  assert.equal(demo.kind, "confirm");
  assert.equal(demo.action, "ask");
  assert.equal(demo.trust, "ask");
  const prod = enforceShell("kubectl --context prod-strimzi -n kafka delete kafka payments", environments, { now: NOW });
  assert.equal(prod.kind, "deny");
  assert.equal(prod.action, "deny");
  assert.equal(prod.ownership, "missing", "the example prod environment records no ownership");
  assert.match(prod.reason, /ownership evidence/i);
  const secret = enforceShell("kubectl --context kind-lab -n kafka get secret lab-user", environments, { now: NOW });
  assert.equal(secret.kind, "block");
  assert.equal(secret.action, "block");
  const chained = enforceShell("kubectl --context kind-lab get kafka && true", environments, { now: NOW });
  assert.equal(chained.kind, "block");
});

test("a command with no context uses the strictest trust and the worst evidence", async () => {
  const environments = await example();
  const decision = enforceShell("kubectl delete pod demo-broker-0", environments, { now: NOW });
  assert.equal(decision.kind, "deny");
  assert.equal(decision.trust, "read-only");
  assert.equal(decision.ownership, "missing");
  assert.match(decision.environment, /unmatched/);
});

test("read-only trust refuses a mutation even with fresh evidence", () => {
  const environments = listEnvironments({
    environments: [{ name: "ro", kubeContext: "ctx-ro", trust: "read-only", ownership: OWNED }],
  });
  const decision = enforceShell("kubectl --context ctx-ro annotate pod x a=b", environments, { now: NOW });
  assert.equal(decision.kind, "deny");
  assert.equal(decision.action, "deny");
  assert.equal(decision.ownership, "fresh");
  assert.match(decision.reason, /read-only/);
});

test("kafka bootstrap servers and mcp servers select the environment", async () => {
  const environments = await example();
  const reset = enforceShell(
    "kafka-consumer-groups.sh --bootstrap-server payments-kafka-bootstrap.kafka.svc:9092 --group orders --reset-offsets --to-earliest",
    environments,
    { now: NOW },
  );
  assert.equal(reset.kind, "deny");
  assert.equal(reset.environment, "prod");
  const labCreate = enforceShell(
    "kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --create --topic orders",
    environments,
    { now: NOW },
  );
  assert.equal(labCreate.kind, "allow");
  assert.equal(labCreate.environment, "lab");
  const labDelete = enforceShell(
    "kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --delete --topic orders",
    environments,
    { now: NOW },
  );
  assert.equal(labDelete.action, "ask");
  const register = enforceTool("mcp__schema_registry__register_schema", environments, { now: NOW });
  assert.equal(register.trust, "ask");
  assert.equal(register.action, "ask");
  const labRegister = enforceTool("mcp__schema_registry_lab__register_schema", environments, { now: NOW });
  assert.equal(labRegister.kind, "allow");
  const labDeleteSubject = enforceTool("mcp__schema_registry_lab__delete_subject", environments, { now: NOW });
  assert.equal(labDeleteSubject.action, "ask");
  const prodList = enforceTool("mcp__schema_registry_prod__list_subjects", environments, { now: NOW });
  assert.equal(prodList.allow, true);
  const prodRegister = enforceTool("mcp__schema_registry_prod__register_schema", environments, { now: NOW });
  assert.equal(prodRegister.action, "deny");
  assert.equal(prodRegister.ownership, "missing");
});

test("kafkaConnect defaults to an empty list, accepts bare names, and accepts a different namespace per entry", () => {
  const environments = listEnvironments({
    environments: [
      { name: "a", kubeContext: "ctx-a" },
      { name: "b", kubeContext: "ctx-b", namespace: "kafka", kafkaConnect: "connect-cluster" },
      { name: "c", kubeContext: "ctx-c", namespace: "kafka", kafkaConnect: ["connect-1", { name: "connect-2", namespace: "strimzi-connect-2" }] },
    ],
  });
  assert.deepEqual(environments[0].kafkaConnect, []);
  assert.deepEqual(environments[1].kafkaConnect, [{ name: "connect-cluster", namespace: "kafka" }]);
  assert.deepEqual(environments[2].kafkaConnect, [
    { name: "connect-1", namespace: "kafka" },
    { name: "connect-2", namespace: "strimzi-connect-2" },
  ]);
  assert.throws(
    () => listEnvironments({ environments: [{ name: "d", kubeContext: "ctx-d", kafkaConnect: [{ namespace: "ns" }] }] }),
    /missing a name/,
  );
});

test("healthEvery defaults to 15m, accepts 15m/1h/1d, and rejects a typo when the config is read", () => {
  const environments = listEnvironments({
    environments: [
      { name: "a", kubeContext: "ctx-a" },
      { name: "b", kubeContext: "ctx-b", healthEvery: "1h" },
      { name: "c", kubeContext: "ctx-c", healthEvery: "1d" },
    ],
  });
  assert.deepEqual(environments.map((env) => env.healthEvery), ["15m", "1h", "1d"]);
  for (const bad of ["fifteen", "15", "15 minutes", "0.5h", "15s"]) {
    assert.throws(
      () => listEnvironments({ environments: [{ name: "x", kubeContext: "ctx", healthEvery: bad }] }),
      /Environment x has an invalid healthEvery/,
      bad,
    );
  }
});

test("connect defaults to null, accepts a command and args, and rejects a bad shape", () => {
  const environments = listEnvironments({
    environments: [
      { name: "a", kubeContext: "ctx-a" },
      {
        name: "b",
        kubeContext: "ctx-b",
        connect: { command: "/opt/activate-connection/activate_connection.sh", args: ["-project", "stg-example-123456"] },
      },
      { name: "c", kubeContext: "ctx-c", connect: { command: "/bin/true", timeoutMs: 5000 } },
    ],
  });
  assert.equal(environments[0].connect, null);
  assert.deepEqual(environments[1].connect, {
    command: "/opt/activate-connection/activate_connection.sh",
    args: ["-project", "stg-example-123456"],
    timeoutMs: 120_000,
  });
  assert.deepEqual(environments[2].connect, { command: "/bin/true", args: [], timeoutMs: 5000 });

  assert.throws(
    () => listEnvironments({ environments: [{ name: "d", kubeContext: "ctx-d", connect: "activate.sh" }] }),
    /invalid connect value/,
  );
  assert.throws(
    () => listEnvironments({ environments: [{ name: "e", kubeContext: "ctx-e", connect: { args: ["-x"] } }] }),
    /no command/,
  );
});

test("trust aliases and the clusters key still load", () => {
  const environments = listEnvironments({
    clusters: [
      { name: "a", kubeContext: "ctx-a", trust: "allow_all", mcp: "schema-registry", ownership: OWNED },
      { name: "b", kubeContext: "ctx-a", namespace: "other", trust: "ask for approval", ownership: OWNED },
    ],
  });
  assert.equal(environments[0].trust, "allow-all");
  assert.equal(environments[1].trust, "ask");
  assert.equal(environments[0].namespace, "kafka");
  const shared = enforceShell("kubectl --context ctx-a delete pod x", environments, { now: NOW });
  assert.equal(shared.kind, "confirm");
  assert.throws(
    () => listEnvironments({ environments: [{ name: "a", kubeContext: "ctx", trust: "yolo" }] }),
    /unknown trust/,
  );
});

test("diskFreeMinPercent defaults to 20, accepts 1 to 99, and rejects anything else when the config is read", () => {
  const load = (value) => listEnvironments({ environments: [{ name: "x", kubeContext: "c", ...(value === undefined ? {} : { diskFreeMinPercent: value }) }] })[0].diskFreeMinPercent;
  assert.equal(load(undefined), 20);
  assert.equal(load(25), 25);
  assert.equal(load("30"), 30);
  assert.equal(load(1), 1);
  assert.equal(load(99), 99);
  for (const bad of [0, 100, -5, "lots", NaN, 20.5e9]) {
    assert.throws(() => load(bad), /Environment x has an invalid diskFreeMinPercent/, String(bad));
  }
});

test("monitoring is null (derive it), false (off), or a project and cluster; anything else is refused", () => {
  const load = (value) => listEnvironments({ environments: [{ name: "x", kubeContext: "c", ...(value === undefined ? {} : { monitoring: value }) }] })[0].monitoring;
  assert.equal(load(undefined), null);
  assert.equal(load(false), false);
  assert.deepEqual(load({ project: "p-123456", cluster: "c1" }), { project: "p-123456", cluster: "c1" });
  assert.deepEqual(load({ cluster: "only" }), { cluster: "only" });
  assert.deepEqual(load({}), {});
  for (const bad of [true, "yes", 5, ["a"]]) assert.throws(() => load(bad), /Environment x has an invalid monitoring value/, JSON.stringify(bad));
});

test("diskForecastHours defaults to 24, accepts whole hours from 0 to 168 (0 is off), and rejects anything else", () => {
  const load = (value) => listEnvironments({ environments: [{ name: "x", kubeContext: "c", ...(value === undefined ? {} : { diskForecastHours: value }) }] })[0].diskForecastHours;
  assert.equal(load(undefined), 24);
  assert.equal(load(0), 0);
  assert.equal(load(48), 48);
  assert.equal(load("12"), 12);
  assert.equal(load(168), 168);
  for (const bad of [-1, 169, 1.5, "soon", NaN, 1e9]) {
    assert.throws(() => load(bad), /Environment x has an invalid diskForecastHours/, String(bad));
  }
});

test("ownership is null when absent, normalized when present, and a bad shape is refused when the config is read", () => {
  const load = (ownership) => listEnvironments({ environments: [{ name: "x", kubeContext: "c", ...(ownership === undefined ? {} : { ownership }) }] })[0].ownership;
  assert.equal(load(undefined), null);
  assert.equal(load(null), null);
  assert.deepEqual(load({ verifiedAt: "2026-12-01", gitopsManaged: false }), {
    verifiedAt: "2026-12-01",
    gitopsManaged: false,
    gitopsController: "",
    maxAgeDays: 30,
  });
  assert.deepEqual(load({ verifiedAt: "2026-12-01T08:30:00Z", gitopsManaged: true, gitopsController: " argocd ", maxAgeDays: "365" }), {
    verifiedAt: "2026-12-01T08:30:00Z",
    gitopsManaged: true,
    gitopsController: "argocd",
    maxAgeDays: 365,
  });
  assert.equal(load({ verifiedAt: "2026-12-01", gitopsManaged: false, maxAgeDays: 1 }).maxAgeDays, 1);
  const bad = (ownership, pattern) => assert.throws(() => load(ownership), pattern, JSON.stringify(ownership));
  for (const value of [true, "yes", 5, ["a"]]) bad(value, /Environment x has an invalid ownership value/);
  for (const verifiedAt of [undefined, "", "yesterday", "2026-13-45", "12/01/2026", 20261201, "2026-12"]) {
    bad({ verifiedAt, gitopsManaged: false }, /Environment x has an invalid ownership\.verifiedAt/);
  }
  for (const gitopsManaged of [undefined, null, "true", 1, 0, "false"]) {
    bad({ verifiedAt: "2026-12-01", gitopsManaged }, /Environment x has an invalid ownership\.gitopsManaged/);
  }
  for (const gitopsController of ["", "  ", 5, true]) {
    bad({ verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController }, /Environment x has an invalid ownership\.gitopsController/);
  }
  for (const maxAgeDays of [0, 366, 1.5, "soon", -3, NaN]) {
    bad({ verifiedAt: "2026-12-01", gitopsManaged: false, maxAgeDays }, /Environment x has an invalid ownership\.maxAgeDays/);
  }
});

function envWith(trust, ownership, extra = {}) {
  return listEnvironments({
    environments: [{ name: "e", kubeContext: "ctx-e", trust, ...(ownership ? { ownership } : {}), ...extra }],
  });
}

const WRITE = "kubectl --context ctx-e annotate pod x a=b";
const DESTRUCTIVE = "kubectl --context ctx-e delete pod x";
const PVC = "kubectl --context ctx-e delete pvc data-0";
const PATCH_KAFKA = "kubectl --context ctx-e patch kafka my-cluster --type merge -p {}";

test("missing or stale evidence holds a write and a destructive call at every trust level, and no redirect is offered", () => {
  const stale = { verifiedAt: "2026-10-01", gitopsManaged: true };
  const cases = [
    ["missing", undefined],
    ["stale", stale],
    ["stale (past maxAgeDays)", { verifiedAt: "2026-11-20", gitopsManaged: true, maxAgeDays: 5 }],
    ["stale (far in the future)", { verifiedAt: "2027-06-01", gitopsManaged: true }],
  ];
  for (const [label, ownership] of cases) {
    for (const trust of ["read-only", "ask", "allow-all"]) {
      for (const command of [WRITE, DESTRUCTIVE, PVC, PATCH_KAFKA, "kubectl --context ctx-e apply -f kafka.yaml"]) {
        const decision = enforceShell(command, envWith(trust, ownership), { now: NOW });
        const where = `${label} ${trust} ${command}`;
        assert.equal(decision.action, "deny", where);
        assert.equal(decision.kind, "deny", where);
        assert.equal(decision.allow, false, where);
        assert.equal(decision.ownership, label.startsWith("missing") ? "missing" : "stale", where);
        assert.equal(decision.redirect, undefined, where);
        assert.match(decision.reason, /ownership evidence/i, where);
        assert.match(decision.reason, /recorded or renewed/, where);
      }
    }
  }
  for (const tool of ["mcp__schema_registry__register_schema", "mcp__schema_registry__delete_subject"]) {
    for (const trust of ["read-only", "ask", "allow-all"]) {
      const decision = enforceTool(tool, envWith(trust, undefined, { mcp: ["schema-registry"] }), { now: NOW });
      assert.equal(decision.action, "deny", `${tool} ${trust}`);
      assert.equal(decision.ownership, "missing");
    }
  }
});

test("with no environment configured there is no evidence, so a mutation is refused and a read is not", () => {
  for (const environments of [null, undefined, []]) {
    for (const command of [WRITE, DESTRUCTIVE, PVC]) {
      const decision = enforceShell(command, environments, { now: NOW });
      assert.equal(decision.action, "deny", command);
      assert.equal(decision.kind, "deny");
      assert.equal(decision.ownership, "missing");
      assert.equal(decision.redirect, undefined);
      assert.match(decision.reason, /no environment is configured/i);
    }
    assert.equal(enforceTool("mcp__schema_registry__register_schema", environments, { now: NOW }).action, "deny");
    assert.equal(enforceShell("kubectl get pods", environments, { now: NOW }).action, "allow");
    assert.equal(enforceShell("kubectl get secret x", environments, { now: NOW }).action, "block");
    assert.equal(enforceTool("mcp__schema_registry__list_subjects", environments, { now: NOW }).action, "allow");
  }
});

test("evidence is fresh up to maxAgeDays and stale after, a day ahead is tolerated and more is not", () => {
  const at = (verifiedAt, extra = {}, now = NOW) => enforceShell(WRITE, envWith("allow-all", { verifiedAt, gitopsManaged: false, ...extra }), { now }).ownership;
  assert.equal(at("2026-12-01"), "fresh");
  assert.equal(at("2026-11-02"), "fresh", "30 days to the hour");
  assert.equal(at("2026-11-01"), "stale", "31 days");
  // Exact millisecond boundaries around the default 30-day limit and 1-day-ahead tolerance.
  assert.equal(at("2026-12-01", {}, new Date("2026-12-31T00:00:00.000Z")), "fresh", "exact 30-day boundary");
  assert.equal(at("2026-12-01", {}, new Date("2026-12-31T00:00:00.001Z")), "stale", "1ms past 30-day boundary");
  assert.equal(at("2026-11-26", { maxAgeDays: 5 }), "stale");
  assert.equal(at("2026-11-28", { maxAgeDays: 5 }), "fresh");
  assert.equal(at("2026-12-02T23:00:00Z"), "fresh", "23 hours ahead");
  assert.equal(at("2026-12-03T00:00:00.000Z"), "fresh", "exact 24 hours ahead");
  assert.equal(at("2026-12-03T00:00:00.001Z"), "stale", "1ms past 24 hours ahead");
  assert.equal(at("2026-12-03T01:00:00Z"), "stale", "25 hours ahead");
  assert.equal(at("2027-12-01"), "stale", "a year ahead");
});

test("several chosen environments take the worst evidence, and gitopsManaged if any says so", () => {
  const environments = listEnvironments({
    environments: [
      { name: "a", kubeContext: "ctx-s", trust: "allow-all", ownership: OWNED },
      { name: "b", kubeContext: "ctx-s", namespace: "other", trust: "allow-all" },
      { name: "c", kubeContext: "ctx-s", namespace: "third", trust: "allow-all", ownership: { verifiedAt: "2026-01-01", gitopsManaged: false } },
      { name: "d", kubeContext: "ctx-d", trust: "allow-all", ownership: { verifiedAt: "2026-12-01", gitopsManaged: true } },
      { name: "e", kubeContext: "ctx-d", namespace: "other", trust: "allow-all", ownership: OWNED },
    ],
  });
  const run = (command) => enforceShell(command, environments, { now: NOW });
  // a (fresh) and b (missing) both match no namespace: missing wins over fresh.
  assert.equal(run("kubectl --context ctx-s annotate pod x a=b").ownership, "missing");
  // a (fresh) alone is fresh.
  assert.equal(run("kubectl --context ctx-s -n kafka annotate pod x a=b").ownership, "fresh");
  // c (stale) alone is stale.
  assert.equal(run("kubectl --context ctx-s -n third annotate pod x a=b").ownership, "stale");
  // d is managed and e is not: they share a context and no namespace names one, so the call is redirected as managed.
  const both = run("kubectl --context ctx-d patch kafka my-cluster --type merge -p {}");
  assert.equal(both.ownership, "fresh");
  assert.equal(both.action, "redirect");
  assert.equal(both.redirect.invariant, "ksre:ownership-invariant/R3");
  // The same call against e alone is not managed, so it is a write that allow-all lets through.
  assert.equal(run("kubectl --context ctx-d -n other patch kafka my-cluster --type merge -p {}").action, "allow");
});

test("fresh evidence and an owner elsewhere redirects the call, with the target in the reason", async () => {
  const environments = await example();
  const demo = (command) => enforceShell(`kubectl --context kind-strimzi -n kafka ${command}`, environments, { now: NOW });
  const patch = demo("patch kafka demo --type merge -p {}");
  assert.equal(patch.action, "redirect");
  assert.equal(patch.kind, "deny");
  assert.equal(patch.allow, false);
  assert.equal(patch.trust, "ask", "a redirect comes before the trust table");
  assert.equal(patch.ownership, "fresh");
  assert.equal(patch.actionClass, "write");
  assert.deepEqual(Object.keys(patch.redirect).sort(), ["invariant", "target"]);
  assert.equal(patch.redirect.invariant, "ksre:ownership-invariant/R3");
  assert.match(patch.redirect.target, /GitOps repository reconciled by argocd/);
  assert.match(patch.reason, /pull request in the GitOps repository reconciled by argocd/);
  assert.equal(demo("apply -f kafka.yaml").action, "redirect");
  assert.equal(demo("annotate kafka demo strimzi.io/pause-reconciliation=true").action, "ask", "annotate is not redirected");
  assert.equal(demo("delete pod demo-broker-0").action, "ask");

  const pvc = demo("delete pvc data-0-demo-broker-0");
  assert.equal(pvc.action, "redirect");
  assert.equal(pvc.redirect.invariant, "ksre:ownership-invariant/R2");
  assert.equal(pvc.actionClass, "destructive");
  assert.match(pvc.redirect.target, /KafkaNodePool or Kafka custom resource/);

  const sts = demo("delete statefulset demo-broker");
  assert.equal(sts.action, "redirect");
  assert.equal(sts.redirect.invariant, "ksre:ownership-invariant/R4");
  assert.match(sts.redirect.target, /owning Strimzi Kafka custom resource/);
  const podSet = demo("delete strimzipodset demo-broker");
  assert.equal(podSet.action, "redirect");
  assert.equal(podSet.redirect.invariant, "ksre:ownership-invariant/R5");
  assert.match(podSet.redirect.target, /owning Strimzi KafkaNodePool custom resource/);

  // The lab environment is not managed: R3 does not apply, R2 and the workload rule do.
  const lab = (command) => enforceShell(`kubectl --context kind-lab -n kafka ${command}`, environments, { now: NOW });
  assert.equal(lab("patch kafka lab --type merge -p {}").action, "allow");
  assert.equal(lab("apply -f kafka.yaml").action, "allow");
  assert.equal(lab("delete pvc data-0").action, "redirect");
  assert.equal(lab("rollout restart statefulset lab-broker").action, "redirect");

  // A GitOps-managed environment with no named controller says "the GitOps controller".
  const unnamed = enforceShell(PATCH_KAFKA, envWith("ask", { verifiedAt: "2026-12-01", gitopsManaged: true }), { now: NOW });
  assert.match(unnamed.redirect.target, /reconciled by the GitOps controller/);
});

test("a forbidden call is a block at every trust level, even when a redirect also matches", () => {
  const managed = { verifiedAt: "2026-12-01", gitopsManaged: true, gitopsController: "argocd" };
  for (const trust of ["read-only", "ask", "allow-all"]) {
    for (const ownership of [undefined, managed, { verifiedAt: "2026-01-01", gitopsManaged: true }]) {
      const environments = envWith(trust, ownership);
      for (const command of [
        "kubectl --context ctx-e patch secret my-cluster-cluster-ca -n kafka --type merge -p {}",
        "kubectl --context ctx-e patch kafka my-cluster -n kafka --type merge -p {} --token=EXAMPLE",
        "kubectl --context ctx-e delete secret my-cluster-cluster-ca",
        "kubectl --context ctx-e create token my-service-account",
        "kubectl --context ctx-e exec my-cluster-broker-0 -- ls",
        "helm --kube-context ctx-e upgrade r ./chart --set auth.password=EXAMPLE",
      ]) {
        const decision = enforceShell(command, environments, { now: NOW });
        assert.equal(decision.action, "block", `${trust} ${command}`);
        assert.equal(decision.kind, "block");
        assert.equal(decision.allow, false);
        assert.equal(decision.redirect, undefined);
      }
    }
  }
});

test("under allow-all with fresh evidence a write is allowed and a destructive call is asked about", () => {
  const environments = envWith("allow-all", OWNED, { mcp: ["schema-registry"], bootstrapServers: ["127.0.0.1:9092"] });
  const write = enforceShell(WRITE, environments, { now: NOW });
  assert.deepEqual([write.action, write.kind, write.allow, write.actionClass], ["allow", "allow", true, "write"]);
  const destructive = enforceShell(DESTRUCTIVE, environments, { now: NOW });
  assert.deepEqual([destructive.action, destructive.kind, destructive.allow, destructive.actionClass], ["ask", "confirm", false, "destructive"]);
  assert.match(destructive.reason, /destructive call needs the operator's approval for each call even under allow-all/);
  const kafkaWrite = enforceShell("kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic t", environments, { now: NOW });
  assert.equal(kafkaWrite.action, "allow");
  const kafkaDelete = enforceShell("kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic t", environments, { now: NOW });
  assert.equal(kafkaDelete.action, "ask");
  const helmUpgrade = enforceShell("helm --kube-context ctx-e upgrade r ./chart", environments, { now: NOW });
  assert.equal(helmUpgrade.action, "allow");
  const helmUninstall = enforceShell("helm --kube-context ctx-e uninstall r", environments, { now: NOW });
  assert.equal(helmUninstall.action, "ask");
  assert.equal(enforceTool("mcp__schema_registry__register_schema", environments, { now: NOW }).action, "allow");
  const deleteTool = enforceTool("mcp__schema_registry__delete_subject", environments, { now: NOW });
  assert.deepEqual([deleteTool.action, deleteTool.kind, deleteTool.allow], ["ask", "confirm", false]);
  // Under ask and read-only the same calls are asked about and refused.
  assert.equal(enforceShell(WRITE, envWith("ask", OWNED), { now: NOW }).action, "ask");
  assert.equal(enforceShell(WRITE, envWith("read-only", OWNED), { now: NOW }).action, "deny");
});

test("mcp tool arguments reach the gate and a forbidden argument is a block at every level", () => {
  const environments = envWith("allow-all", OWNED, { mcp: ["schema-registry"] });
  const tool = "mcp__schema_registry__get_schema";
  assert.equal(enforceTool(tool, environments, { now: NOW, arguments: { subject: "orders-value" } }).action, "allow");
  assert.equal(enforceTool(tool, environments, { now: NOW }).action, "allow");
  for (const args of [{ password: "EXAMPLE" }, { nested: { token: "EXAMPLE" } }, { subject: "orders-value; echo done" }]) {
    const decision = enforceTool(tool, environments, { now: NOW, arguments: args });
    assert.equal(decision.action, "block", JSON.stringify(args));
  }
  // Even a tool with no environment and a missing one is a block, not a hold.
  assert.equal(enforceTool(tool, null, { now: NOW, arguments: { password: "EXAMPLE" } }).action, "block");
  // A tool is never redirected: its target cannot be read from its name.
  assert.equal(enforceTool("mcp__schema_registry__patch_kafka_resource", envWith("allow-all", { ...OWNED, gitopsManaged: true }, { mcp: ["schema-registry"] }), { now: NOW }).action, "ask");
});

test("a mutation with an ambiguous target is refused at every trust level and with no environment, and a read is not", () => {
  const lab = { name: "lab", kubeContext: "kind-lab", namespace: "kafka", ownership: OWNED };
  const prod = { name: "prod", kubeContext: "prod-strimzi", namespace: "kafka", trust: "read-only" };
  const mutations = [
    "kubectl --context kind-lab --context prod-strimzi -n kafka annotate pod x a=b",
    "kubectl --context=kind-lab --context=prod-strimzi -n kafka annotate pod x a=b",
    "kubectl --context kind-lab -n kafka -n other annotate pod x a=b",
    "kubectl --context kind-lab -n kafka --server https://127.0.0.1:6443 annotate pod x a=b",
    "kubectl --context kind-lab -n kafka --cluster prod annotate pod x a=b",
    "kubectl --context kind-lab -n kafka --kubeconfig other.yaml delete pod x",
    "helm --kube-context kind-lab --kube-context prod-strimzi -n kafka upgrade r ./chart",
    "helm --kube-context kind-lab --kube-apiserver https://127.0.0.1:6443 -n kafka upgrade r ./chart",
    "kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --bootstrap-server 127.0.0.1:9094 --create --topic t",
    "kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --bootstrap-controller 127.0.0.1:9094 --create --topic t",
  ];
  for (const trust of ["read-only", "ask", "allow-all"]) {
    const environments = listEnvironments({ environments: [{ ...lab, trust, bootstrapServers: ["127.0.0.1:9093"] }, prod] });
    for (const command of mutations) {
      const decision = enforceShell(command, environments, { now: NOW });
      assert.equal(decision.action, "deny", `${trust} ${command}`);
      assert.equal(decision.kind, "deny");
      assert.equal(decision.allow, false);
      assert.match(decision.reason, /cannot be resolved to one environment/);
      assert.match(decision.reason, /one --context \(or one --bootstrap-server\) only/);
    }
  }
  for (const environments of [null, []]) {
    for (const command of mutations) assert.equal(enforceShell(command, environments, { now: NOW }).action, "deny", command);
  }
  // The same command with a single target is fine, and a read with a repeated target is unaffected.
  const environments = listEnvironments({ environments: [{ ...lab, trust: "allow-all" }] });
  assert.equal(enforceShell("kubectl --context kind-lab -n kafka annotate pod x a=b", environments, { now: NOW }).action, "allow");
  assert.equal(enforceShell("kubectl --context kind-lab --context prod-strimzi -n kafka get pods", environments, { now: NOW }).action, "allow");
  // A forbidden call is still a block.
  assert.equal(enforceShell("kubectl --context kind-lab --context prod-strimzi get secret x", environments, { now: NOW }).action, "block");
});

test("wrapped commands, other spellings and an unlocated verb take the same decision as the plain command", () => {
  const environments = envWith("allow-all", { ...OWNED, gitopsManaged: true });
  const run = (command) => enforceShell(command, environments, { now: NOW });
  assert.equal(run("env kubectl --context ctx-e annotate pod x a=b").action, "allow");
  assert.equal(run("env kubectl --context ctx-e delete pod x").action, "ask");
  assert.equal(run("Kubectl --context ctx-e annotate pod x a=b").action, "allow");
  assert.equal(run("kubectl --context ctx-e -n kafka patch --type merge -p {} -- kafka my-cluster").action, "redirect");
  assert.equal(run("kubectl --context ctx-e apply -Rf ./manifests -n kafka").action, "redirect");
  assert.equal(run("env kubectl --context ctx-e delete pvc data-0").redirect.invariant, "ksre:ownership-invariant/R2");
  // sudo runs it as another user, with that user's home and evidence: a mutation is denied, not redirected.
  assert.equal(run("sudo kubectl --context ctx-e delete pvc data-0").action, "deny");
  assert.equal(run("kubectl --context ctx-e scale --replicas=0 -- sts/my-cluster-broker").action, "redirect");
  assert.equal(run("kubectl --context ctx-e --profile-output get delete pod x").action, "ask");
  assert.equal(run("kubectl --context ctx-e --profile-output delete pvc data-0").action, "redirect");
  const readOnly = envWith("read-only", OWNED);
  assert.equal(enforceShell("kubectl --context ctx-e --profile-output get delete pod x -n kafka", readOnly, { now: NOW }).action, "deny");
  assert.equal(enforceShell("helm --kube-context ctx-e --kube-tls-server-name status uninstall r -n kafka", readOnly, { now: NOW }).action, "deny");
  // The workload rule applies whatever the trust, and a redirect is a refusal too.
  assert.equal(enforceShell("kubectl --context ctx-e rollout --profile-output status restart sts/x -n kafka", readOnly, { now: NOW }).action, "redirect");
  assert.equal(enforceShell("kubectl --context ctx-e rollout --profile-output status restart deployment/x -n kafka", readOnly, { now: NOW }).action, "deny");
  assert.equal(enforceShell("kubectl --context ctx-e -n kafka get -o yaml -- secret x", readOnly, { now: NOW }).action, "block");
});

test("a mutation behind a variable that points elsewhere is denied, a read is allowed, and a token is blocked", () => {
  const environments = envWith("allow-all", OWNED, { namespace: "kafka" });
  const run = (command) => enforceShell(command, environments, { now: NOW });
  for (const command of [
    "KUBECONFIG=other.kubeconfig kubectl --context ctx-e -n kafka annotate pod x a=b",
    "env KUBECONFIG=other.kubeconfig kubectl --context ctx-e -n kafka annotate pod x a=b",
  ]) {
    const decision = run(command);
    assert.equal(decision.action, "deny", command);
    assert.match(decision.reason, /cannot be resolved to one environment/, command);
  }
  assert.equal(run("kubectl --context ctx-e -n kafka annotate pod x a=b").action, "allow");
  assert.equal(run("KUBECONFIG=other.kubeconfig kubectl --context ctx-e -n kafka get pods").action, "allow");
  assert.equal(run("HELM_KUBETOKEN=abc helm list").action, "block");
  assert.equal(run("HELM_KUBETOKEN=abc helm --kube-context ctx-e upgrade r ./chart").action, "block");
  assert.equal(run("kubectl get -f ./thing.yaml -o yaml").action, "block");
  assert.equal(run("kubectl --context ctx-e get $X").action, "block");
  assert.equal(run("HOME=/tmp/x kubectl --context ctx-e -n kafka annotate pod x a=b").action, "deny");
  assert.equal(run("kubectl --context ctx-e get --raw /api/v1/namespaces/kafka/%73ecrets").action, "block");
  assert.equal(run("kubectl --context ctx-e get secre? x -o yaml").action, "block");
});

test("a command hidden behind shell flags, env -S, another wrapper or a variable program is not allowed against read-only", () => {
  const readOnly = envWith("read-only", undefined, { namespace: "kafka" });
  const del = "kubectl --context prod-strimzi -n kafka delete kafka payments";
  for (const command of [
    `bash -o posix -c '${del}'`,
    `bash -O extglob -c '${del}'`,
    `bash --rcfile x -c '${del}'`,
    `env -S '${del}'`,
    `env --split-string='${del}'`,
    `busybox sh -c '${del}'`,
    `pwsh -Command "${del}"`,
    `find . -exec ${del} +`,
    `ssh host ${del}`,
    `$SHELL -c "${del}"`,
    `$BASH -c '${del}'`,
    "/opt/homebrew/bin/kube?tl --context prod-strimzi -n kafka get secret x -o yaml",
    "kubect[l] get pods",
    "sudo python3 helper.py kubectl delete pod x",
  ]) {
    const action = enforceShell(command, readOnly, { now: NOW }).action;
    assert.ok(action === "deny" || action === "block", `${command}: ${action}`);
  }
});

test("a verifier read binds to one canonical server and rejects an absent, conflicting, or ambiguous binding", () => {
  const tool = "mcp__kafka-sre-verifier__lookup_kb";
  const args = { query: "lag" };
  const owned = (mcp, name = "e") => ({ name, kubeContext: `ctx-${name}`, trust: "read-only", mcp, ownership: OWNED });
  const one = listEnvironments({ environments: [owned(["kafka_sre_verifier"])] });
  const trusted = { server: "kafka-sre-verifier", leaf: "lookup_kb" };
  const trustedConfig = { server: "kafka-sre-verifier", leaf: "check_config" };
  assert.equal(one[0].mcp.includes("kafka-sre-verifier"), true);
  assert.equal(enforceTool(tool, one, { now: NOW, arguments: args, registration: trusted }).action, "allow");
  assert.equal(enforceTool("mcp__kafka_sre_verifier__check_config", one, { now: NOW, arguments: {}, registration: trustedConfig }).action, "allow");
  const absent = listEnvironments({ environments: [owned(["schema-registry"])] });
  assert.match(enforceTool(tool, absent, { now: NOW, arguments: args, registration: trusted }).reason, /absent/);
  const collision = listEnvironments({ environments: [owned(["kafka-sre-verifier", "kafka_sre_verifier"])] });
  assert.match(enforceTool(tool, collision, { now: NOW, arguments: args, registration: trusted }).reason, /registration collision/);
  const conflict = listEnvironments({ environments: [owned(["kafka-sre-verifier", "Kafka-SRE-Verifier"])] });
  assert.match(enforceTool(tool, conflict, { now: NOW, arguments: args, registration: trusted }).reason, /conflicts/);
  const ambiguous = listEnvironments({ environments: [owned(["kafka-sre-verifier"], "a"), owned(["kafka-sre-verifier"], "b")] });
  assert.match(enforceTool(tool, ambiguous, { now: NOW, arguments: args, registration: trusted }).reason, /ambiguous/);
  assert.equal(enforceTool(tool, null, { now: NOW, arguments: args, registration: trusted }).action, "allow");
  assert.equal(enforceTool(tool, [], { now: NOW, arguments: args, registration: trusted }).action, "allow");
  assert.equal(enforceTool("mcp__schema_registry__list_subjects", absent, { now: NOW }).action, "allow");
});

test("decide returns deny before trust, ownership, redirect, ambiguity, or allow flags", () => {
  const fresh = (trust, extra = {}) => listEnvironments({
    environments: [{ name: "e", kubeContext: "ctx-e", trust, mcp: ["brokers", "kafka-sre-verifier"], ownership: OWNED, ...extra }],
  });
  const missing = (trust) => listEnvironments({
    environments: [{ name: "e", kubeContext: "ctx-e", trust, mcp: ["brokers", "kafka-sre-verifier"] }],
  });
  const stale = listEnvironments({
    environments: [{
      name: "e",
      kubeContext: "ctx-e",
      trust: "read-only",
      mcp: ["brokers", "kafka-sre-verifier"],
      ownership: { verifiedAt: "2026-01-01", gitopsManaged: true },
    }],
  });
  const policyDeny = (actionClass, extra = {}) => ({
    allow: false,
    kind: "deny",
    actionClass,
    reason: "MCP tool check_command is not on the read-only list.",
    ...extra,
  });

  // Across every trust level and actionClass, deny returns directly before trust,
  // ownership, redirect, or target ambiguity checks.
  for (const trust of ["allow-all", "ask", "read-only"]) {
    for (const actionClass of ["write", "destructive"]) {
      const result = decide(policyDeny(actionClass), fresh(trust), { mcp: "brokers" }, {
        now: NOW,
        redirectFor: () => ({ invariant: "ksre:ownership-invariant/R3", target: "gitops", reason: "Managed." }),
      });
      assert.equal(result.action, "deny", `${trust} ${actionClass}`);
      assert.equal(result.kind, "deny", `${trust} ${actionClass}`);
      assert.equal(result.allow, false, `${trust} ${actionClass}`);
      assert.equal(result.actionClass, actionClass, `${trust} ${actionClass}`);
      assert.equal(result.reason, "MCP tool check_command is not on the read-only list.", `${trust} ${actionClass}`);
      assert.equal(result.trust, undefined, `${trust} ${actionClass}`);
      assert.equal(result.ownership, undefined, `${trust} ${actionClass}`);
      assert.equal(result.redirect, undefined, `${trust} ${actionClass}`);
    }
  }

  // Missing ownership, stale ownership, empty environments, and ambiguous targets
  // must not rewrite the policy deny or attach ownership/trust metadata.
  for (const [label, envs, target] of [
    ["missing ownership", missing("allow-all"), { mcp: "brokers" }],
    ["stale ownership", stale, { mcp: "brokers" }],
    ["no environments", [], { mcp: "brokers" }],
    ["null environments", null, { mcp: "brokers" }],
    ["ambiguous target", fresh("allow-all"), { ambiguous: "repeated --context" }],
  ]) {
    const result = decide(policyDeny("write"), envs, target, { now: NOW });
    assert.equal(result.action, "deny", label);
    assert.equal(result.kind, "deny", label);
    assert.equal(result.allow, false, label);
    assert.equal(result.reason, "MCP tool check_command is not on the read-only list.", label);
    assert.equal(result.ownership, undefined, label);
    assert.equal(result.trust, undefined, label);
  }

  // Even a contradictory allow: true on a deny decision is forced to allow: false
  // before the decision.allow branch runs.
  const forced = decide(policyDeny("read", { allow: true }), fresh("allow-all"), { mcp: "kafka-sre-verifier" }, { now: NOW });
  assert.equal(forced.action, "deny");
  assert.equal(forced.kind, "deny");
  assert.equal(forced.allow, false);
  assert.equal(forced.reason, "MCP tool check_command is not on the read-only list.");

  // End-to-end through enforceTool across ask, allow-all, and read-only (fresh and missing ownership).
  for (const [label, envs] of [
    ["allow-all fresh", fresh("allow-all")],
    ["ask fresh", fresh("ask")],
    ["read-only fresh", fresh("read-only")],
    ["read-only missing", missing("read-only")],
  ]) {
    const enforced = enforceTool("mcp__brokers__check_command", envs, { now: NOW, arguments: {} });
    assert.equal(enforced.action, "deny", label);
    assert.equal(enforced.kind, "deny", label);
    assert.equal(enforced.allow, false, label);
    assert.equal(enforced.reason, "MCP tool check_command is not on the read-only list.", label);
    assert.equal(enforced.trust, undefined, label);
    assert.equal(enforced.ownership, undefined, label);
  }
});
