import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { enforceShell, enforceTool, listEnvironments } from "../src/environments.mjs";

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

test("trust follows the kube context and never unlocks a hard block", async () => {
  const environments = await example();
  const lab = enforceShell("kubectl --context kind-lab -n kafka delete pod lab-broker-0", environments);
  assert.equal(lab.kind, "allow");
  assert.equal(lab.allow, true);
  const demo = enforceShell("kubectl --context kind-strimzi -n kafka delete pod demo-broker-0", environments);
  assert.equal(demo.kind, "confirm");
  assert.equal(demo.trust, "ask");
  const prod = enforceShell("kubectl --context prod-strimzi -n kafka delete kafka payments", environments);
  assert.equal(prod.kind, "deny");
  assert.match(prod.reason, /read-only/);
  const secret = enforceShell("kubectl --context kind-lab -n kafka get secret lab-user", environments);
  assert.equal(secret.kind, "block");
  const chained = enforceShell("kubectl --context kind-lab get kafka && true", environments);
  assert.equal(chained.kind, "block");
});

test("a command with no context uses the strictest trust", async () => {
  const environments = await example();
  const decision = enforceShell("kubectl delete pod demo-broker-0", environments);
  assert.equal(decision.kind, "deny");
  assert.match(decision.environment, /unmatched/);
});

test("kafka bootstrap servers and mcp servers select the environment", async () => {
  const environments = await example();
  const reset = enforceShell(
    "kafka-consumer-groups.sh --bootstrap-server payments-kafka-bootstrap.kafka.svc:9092 --group orders --reset-offsets --to-earliest",
    environments,
  );
  assert.equal(reset.kind, "deny");
  const labReset = enforceShell(
    "kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --delete --topic orders",
    environments,
  );
  assert.equal(labReset.kind, "allow");
  const register = enforceTool("mcp__schema_registry__register_schema", environments);
  assert.equal(register.trust, "ask");
  const labRegister = enforceTool("mcp__schema_registry_lab__register_schema", environments);
  assert.equal(labRegister.kind, "allow");
  const prodList = enforceTool("mcp__schema_registry_prod__list_subjects", environments);
  assert.equal(prodList.allow, true);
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
      { name: "a", kubeContext: "ctx-a", trust: "allow_all", mcp: "schema-registry" },
      { name: "b", kubeContext: "ctx-a", namespace: "other", trust: "ask for approval" },
    ],
  });
  assert.equal(environments[0].trust, "allow-all");
  assert.equal(environments[1].trust, "ask");
  assert.equal(environments[0].namespace, "kafka");
  const shared = enforceShell("kubectl --context ctx-a delete pod x", environments);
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
