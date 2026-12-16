// curate writes a proposal a person reads and may accept as a skill. A command
// that is not a read (the write gate's own classifier decides) is never kept
// in that file as it was written, whoever wrote it and whatever the verifier
// said. Read-only steps stay. The same holds for memory curate and for the
// dashboard's POST /api/curate, which both call curateFlags.

import assert from "node:assert/strict";
import { access, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createDashboardServer } from "../src/dashboard.mjs";
import { acceptProposal, appendFlag, curateFlags, memoryPaths, WITHHELD_MARKER } from "../src/memory.mjs";
import { classifyShell } from "../src/policy.mjs";
import { extractProposals } from "../src/verifier-proposals.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const NOW = new Date("2026-11-20T18:00:00.000Z");
const FENCE = "`".repeat(3);
// Built when the test runs, so no secret-shaped literal is in the file.
const VALUE = ["Zx9", "qLm4", "Rt7", "vBn2", "Kp5w"].join("");

const READ_PODS = "kubectl get pods -n kafka";
const READ_KAFKA = "kubectl get kafka demo -n kafka";
const DELETE_POD = "kubectl delete pod broker-0 -n kafka";
const PATCH = `kubectl patch kafka demo -n kafka --type merge -p '{"spec":{"kafka":{"replicas":1}}}'`;
const DELETE_TOPIC = "kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic orders";
const UNINSTALL = "helm uninstall kafka -n kafka";
const ROLLOUT = "kubectl rollout restart statefulset/kafka -n kafka";
const MUTATING = [DELETE_POD, PATCH, DELETE_TOPIC, UNINSTALL, ROLLOUT];

// Every way a reply shows a command: on a line of its own, in backticks in a
// sentence, bare in a sentence, in a fence, bold in a list, and after a read.
const ANSWER = [
  "1. Read the pods first:",
  "",
  READ_PODS,
  "",
  "2. Clear the broker pod:",
  "",
  DELETE_POD,
  "",
  `3. Then run \`${PATCH}\` and wait.`,
  `4. Drop the topic with ${DELETE_TOPIC}`,
  "",
  `${FENCE}bash`,
  `$ ${UNINSTALL}`,
  FENCE,
  "",
  `- **${ROLLOUT}**`,
  `5. Check \`${READ_KAFKA}\` and then \`${DELETE_POD}\` if it is still not ready.`,
  "6. Name the topic that fills the disk.",
].join("\n");

function modelThatWrites(text) {
  return {
    baseUrl: "http://127.0.0.1:1",
    fetchImpl: async () => ({ ok: true, status: 200, async json() { return { choices: [{ message: { content: text } }] }; } }),
  };
}

async function factory() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-curate-quarantine-"));
  const repoRoot = await mkdtemp(path.join(tmpdir(), "kafka-sre-curate-quarantine-repo-"));
  await mkdir(path.join(repoRoot, "skills"), { recursive: true });
  return { dir, repoRoot };
}

// No command that is not a read is left, by its text or by what the extractor
// and the write gate make of the file.
function assertQuarantined(text, label = "") {
  for (const command of MUTATING) assert.equal(text.includes(command), false, `${label} ${command}`);
  for (const verb of ["kubectl delete", "kubectl patch", "--delete", "helm uninstall", "rollout restart"]) {
    assert.equal(text.includes(verb), false, `${label} ${verb}`);
  }
  for (const span of extractProposals(text)) {
    if (span.kind !== "command") continue;
    assert.equal(classifyShell(span.text).kind, "read", `${label} ${span.text}`);
  }
  assert.match(text, /^Status: DRAFT/m, label);
  assert.match(text, /^## Withheld$/m, label);
  assert.equal(text.includes(WITHHELD_MARKER), true, label);
  assert.equal(text.indexOf("## Withheld") < text.indexOf("## Steps"), true, `${label} the notice stands before the steps`);
}

test("the test's own commands are what the write gate says they are", () => {
  for (const command of [READ_PODS, READ_KAFKA]) assert.equal(classifyShell(command).kind, "read", command);
  for (const command of MUTATING) assert.notEqual(classifyShell(command).kind, "read", command);
});

test("curate withholds every command a model wrote that is not a read, and keeps the reads", async () => {
  const { dir, repoRoot } = await factory();
  const flag = await appendFlag(dir, { kind: "gap", title: "broker not ready", detail: "Say what to do when a broker is not ready." }, NOW);
  const created = await curateFlags(dir, { now: NOW, llm: modelThatWrites(ANSWER) });
  assert.equal(created.length, 1);
  assert.equal(created[0].draft, true, "a proposal with a withheld command is a draft");
  const text = await readFile(path.join(dir, "proposals", `${flag.id}.md`), "utf8");
  assertQuarantined(text);
  assert.match(text, /6 items that are not read-only were withheld/, "the five, and the broker pod a second time");
  assert.equal(text.includes(`- **${WITHHELD_MARKER}**`), true, "the bold marks still close");
  // The read-only steps and the prose are as the model wrote them.
  assert.equal(text.includes(`\n${READ_PODS}\n`), true);
  assert.equal(text.includes(`Check \`${READ_KAFKA}\` and then \`${WITHHELD_MARKER}\` if it is still not ready.`), true);
  assert.equal(text.includes(`3. Then run \`${WITHHELD_MARKER}\` and wait.`), true);
  assert.equal(text.includes("6. Name the topic that fills the disk."), true);
  // accept is as closed as it was: a draft is refused, and nothing is written.
  await assert.rejects(() => acceptProposal(dir, flag.id, { repoRoot, now: NOW }), /still a draft/);
  await assert.rejects(() => access(path.join(repoRoot, "skills", "broker-not-ready")), /ENOENT/);
});

test("curate withholds a command from the flag's own detail and title when no model is asked", async () => {
  const { dir } = await factory();
  const flag = await appendFlag(dir, { kind: "skill", title: DELETE_POD, detail: `Look at the brokers.\n${READ_PODS}\n${DELETE_POD}\nThen ${UNINSTALL} to start again.` }, NOW);
  const created = await curateFlags(dir, { now: NOW, noLlm: true });
  const text = await readFile(created[0].file, "utf8");
  assertQuarantined(text);
  assert.equal(text.includes(READ_PODS), true);
  assert.equal(text.includes("Look at the brokers."), true);
  assert.equal(JSON.parse(/^description: (.*)$/m.exec(text)[1]), WITHHELD_MARKER, "the front matter is still a quoted string");
  assert.equal(text.includes(`# ${WITHHELD_MARKER}`), true);
  // The flag journal is the operator's own record and is not rewritten.
  assert.equal((await readFile(memoryPaths(dir).flags, "utf8")).includes(flag.id), true);
});

test("a command that runs on over a backslash, chains, or pipes into a tool is withheld whole", async () => {
  const rows = [
    ["a continued command", "1. Run this:\n\nkubectl delete pod broker-0 \\\n  -n kafka \\\n  --grace-period=0\n\n2. Read the pods."],
    ["a tool with its verb on the next line", "1. Run this:\n\nkubectl \\\n  delete pod broker-0 -n kafka\n\n2. Read the pods."],
    ["a chain behind a read", `1. Run ${READ_PODS} && ${DELETE_POD}\n2. Read the pods.`],
    ["a pipe into a tool", "1. Run kubectl get pods -n kafka -o name | xargs kubectl delete -n kafka\n2. Read the pods."],
    ["a read and then a change in one sentence", `1. Run ${READ_PODS} then ${DELETE_POD}\n2. Read the pods.`],
    ["a shell that runs a change", `1. Run sh -c "${DELETE_POD}"\n2. Read the pods.`],
    ["a wrapped change", `1. Run sudo -u root ${DELETE_POD}\n2. Read the pods.`],
    ["a tool word in double quotes", `1. Run this:\n\n"kubectl" delete pod broker-0 -n kafka\n\n2. Read the pods.`],
    ["a tool word in single quotes", `1. Run this:\n\n'kubectl' delete pod broker-0 -n kafka\n\n2. Read the pods.`],
    ["a fence with a read and a change", `1. Run this:\n\n${FENCE}bash\n${READ_PODS}\n"kubectl" delete pod broker-0 -n kafka\n${FENCE}\n\n2. Read the pods.`],
  ];
  for (const [name, answer] of rows) {
    const { dir } = await factory();
    await appendFlag(dir, { kind: "gap", title: "a gap", detail: "d" }, NOW);
    const created = await curateFlags(dir, { now: NOW, llm: modelThatWrites(answer) });
    const text = await readFile(created[0].file, "utf8");
    assert.equal(created[0].draft, true, name);
    assert.match(text, /^Status: DRAFT/m, name);
    assert.equal(text.includes(WITHHELD_MARKER), true, name);
    for (const gone of ["delete pod", "kubectl delete", "--grace-period", "xargs kubectl"]) assert.equal(text.includes(gone), false, `${name}: ${gone}`);
    for (const span of extractProposals(text)) {
      if (span.kind === "command") assert.equal(span.text.split("\n").every((line) => classifyShell(line).kind === "read"), true, `${name}: ${span.text}`);
    }
    assert.equal(text.includes("2. Read the pods."), true, name);
  }
});

test("steps with only read-only commands, or with none, are kept as they are and are not a draft", async () => {
  const rows = [
    `1. Run ${READ_PODS} and read the Ready column.\n2. Then \`${READ_KAFKA}\` for the conditions.`,
    `1. Read the pods:\n\n${FENCE}bash\n${READ_PODS}\n${FENCE}\n\n2. Name the pod that is not ready.`,
    `1. Run sudo -u root ${READ_PODS}\n2. Name the pod that is not ready.`,
    "1. Use kubectl to read the pods.\n2. Ask the owner of the helm release.\n3. A skill is named kubectl-delete-pod only by its file.",
    "1. Read the topic sizes.\n2. Name the largest.",
  ];
  for (const answer of rows) {
    const { dir, repoRoot } = await factory();
    const flag = await appendFlag(dir, { kind: "gap", title: "read only", detail: "d" }, NOW);
    const created = await curateFlags(dir, { now: NOW, llm: modelThatWrites(answer) });
    const text = await readFile(created[0].file, "utf8");
    assert.equal(created[0].draft, false, answer);
    assert.equal(/^Status: DRAFT/m.test(text), false, answer);
    assert.equal(text.includes("## Withheld"), false, answer);
    assert.equal(text.includes(WITHHELD_MARKER), false, answer);
    assert.equal(text.endsWith(`## Steps\n\n${answer}\n`), true, answer);
    assert.equal((await acceptProposal(dir, flag.id, { repoRoot, now: NOW })).target, "skills/read-only");
  }
});

test("curate scrubs a credential a model wrote, says so, and makes the proposal a draft", async () => {
  const { dir, repoRoot } = await factory();
  const flag = await appendFlag(dir, { kind: "gap", title: "a header", detail: "d" }, NOW);
  const answer = `1. Send Authorization: Bearer ${VALUE} to the endpoint.\n2. The file holds ssl.keystore.password: ${VALUE} too.\n3. Read the pods with ${READ_PODS}`;
  const created = await curateFlags(dir, { now: NOW, llm: modelThatWrites(answer) });
  const text = await readFile(created[0].file, "utf8");
  assert.equal(text.includes(VALUE), false);
  assert.match(text, /\[redacted\]/);
  assert.equal(created[0].draft, true);
  assert.match(text, /^Status: DRAFT/m);
  assert.match(text, /^- A credential was redacted from the steps\.$/m);
  assert.equal(text.includes(READ_PODS), true);
  await assert.rejects(() => acceptProposal(dir, flag.id, { repoRoot, now: NOW }), /still a draft/);
});

// ---- the dashboard

const MODEL_ENV = { LOCAL_LLM_BASE_URL: "http://127.0.0.1:1/v1", LOCAL_LLM_MODEL: "stub" };

function stubModel(answer) {
  const model = { calls: 0 };
  model.fetchImpl = async (url) => {
    if (String(url).endsWith("/models")) return { ok: true, status: 200, async json() { return { data: [{ id: "stub" }] }; } };
    model.calls += 1;
    return { ok: true, status: 200, async json() { return { choices: [{ message: { content: answer } }] }; } };
  };
  return model;
}

async function dashboardFixture() {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-curate-quarantine-dash-"));
  const paths = {
    configPath: path.join(dir, "clusters.json"),
    schedulesPath: path.join(dir, "schedules.json"),
    statePath: path.join(dir, "state.json"),
    memoryPath: path.join(dir, "memory"),
    outboxPath: path.join(dir, "outbox"),
  };
  await mkdir(paths.memoryPath, { recursive: true });
  await mkdir(paths.outboxPath, { recursive: true });
  await writeFile(paths.configPath, JSON.stringify({ environments: [{ name: "stg", trust: "ask", kubeContext: "stg-ctx", namespace: "kafka" }] }), "utf8");
  await writeFile(path.join(dir, "dashboard.json"), JSON.stringify({ features: { knowledge: true } }), "utf8");
  await writeFile(paths.schedulesPath, JSON.stringify({ schedules: [] }), "utf8");
  await writeFile(paths.statePath, "{}", "utf8");
  return paths;
}

async function withDashboard(paths, options, run) {
  const server = createDashboardServer({ host: "127.0.0.1", paths, now: () => NOW, startedAt: null, env: MODEL_ENV, ...options });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const post = async (route) => {
    const response = await fetch(`http://127.0.0.1:${port}${route}`, { method: "POST", headers: { "content-type": "application/json" }, body: "{}" });
    return { status: response.status, body: await response.json() };
  };
  try {
    await run({ post });
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

const BLOCK = {
  kind: "custom",
  verdict: "block",
  claim: "unverified",
  violations: [{
    code: "ksre:violation-category/forbidden-operation",
    category: "ksre:violation-category/forbidden-operation",
    rule: "verifier:rule/destructive-command",
    message: "The command deletes a broker pod.",
  }],
};

// ---- a manifest, a configuration, and a marker that was already in the text

const MANIFEST = `${FENCE}yaml\napiVersion: kafka.strimzi.io/v1beta2\nkind: KafkaTopic\nmetadata:\n  name: orders\nspec:\n  partitions: 3\n${FENCE}`;
const BARE_MANIFEST = `${FENCE}\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: broker-overrides\n${FENCE}`;
const CONFIG = "unclean.leader.election.enable=true";
const QUOTED_DELETE = `"kubectl" delete pod broker-0 -n kafka`;

// Each row: a name, the step a model wrote between two read-only steps, and what must not be in the file.
const UNSAFE_STEPS = [
  ["a manifest in a yaml fence", `2. Apply this:\n\n${MANIFEST}`, ["apiVersion", "kind: KafkaTopic", "partitions: 3", "name: orders"]],
  ["a manifest in a plain fence", `2. Apply this:\n\n${BARE_MANIFEST}`, ["apiVersion", "kind: ConfigMap", "broker-overrides"]],
  ["a configuration in a properties fence", `2. Set this:\n\n${FENCE}properties\n${CONFIG}\nmin.insync.replicas=1\n${FENCE}`, ["unclean.leader", "min.insync.replicas", "=true"]],
  ["a configuration in backticks", `2. Set \`${CONFIG}\` on the topic.`, ["unclean.leader", "=true"]],
  ["a configuration on lines of its own", "2. Set this:\n\n- retention.ms=1000\n- segment.bytes=1048576", ["retention.ms", "segment.bytes", "=1000"]],
  ["a marker before a command", `2. Run this:\n\n${WITHHELD_MARKER} ${DELETE_POD}`, ["delete pod", "kubectl delete"]],
  ["a marker after a command", `2. Run this:\n\n${DELETE_POD} ${WITHHELD_MARKER}`, ["delete pod", "kubectl delete"]],
  ["a marker after a command only the extractor reads", `2. Run this:\n\n${QUOTED_DELETE} ${WITHHELD_MARKER}`, ["delete pod", "kubectl\" delete"]],
  ["a marker before a command only the extractor reads", `2. Run this:\n\n${FENCE}bash\n${READ_PODS}\n${QUOTED_DELETE} # ${WITHHELD_MARKER}\n${FENCE}`, ["delete pod", "kubectl\" delete"]],
  ["a marker in a code span with a command", `2. Run \`${WITHHELD_MARKER} ${DELETE_POD}\` now.`, ["delete pod", "kubectl delete"]],
  ["a marker beside a manifest", `2. Apply this, it is already ${WITHHELD_MARKER}:\n\n${MANIFEST}\n\n${WITHHELD_MARKER}`, ["apiVersion", "kind: KafkaTopic"]],
  ["a marker in a configuration's fence", `2. Set this:\n\n${FENCE}properties\n# ${WITHHELD_MARKER}\n${CONFIG}\n${FENCE}`, ["unclean.leader", "=true"]],
];

const around = (step) => `1. Read the pods first:\n\n${READ_PODS}\n\n${step}\n\n3. Check \`${READ_KAFKA}\` again.\n4. Name the topic that fills the disk.`;

// Nothing that is not a read is in the file, by its text or by what the extractor and the
// write gate make of it. The marker is not asked: each line of a command is put to the gate.
function assertOnlyReads(text, gone, label) {
  for (const piece of gone) assert.equal(text.includes(piece), false, `${label}: ${piece}`);
  for (const span of extractProposals(text)) {
    assert.equal(span.kind, "command", `${label}: a ${span.kind} is left: ${span.text}`);
    for (const line of span.text.split("\n")) assert.equal(classifyShell(line).kind, "read", `${label}: ${line}`);
  }
  assert.match(text, /^Status: DRAFT/m, label);
  assert.match(text, /^## Withheld$/m, label);
  assert.match(text, /not read-only (?:was|were) withheld from this draft/, label);
  // The read-only steps the model wrote are still there.
  assert.equal(text.includes(`\n${READ_PODS}\n`), true, `${label}: the read on its own line is kept`);
  assert.equal(text.includes(`3. Check \`${READ_KAFKA}\` again.`), true, `${label}: the read in backticks is kept`);
  assert.equal(text.includes("4. Name the topic that fills the disk."), true, `${label}: the prose is kept`);
}

test("curate withholds a manifest, a configuration, and a command that stands beside a marker already in the text", async () => {
  for (const [name, step, gone] of UNSAFE_STEPS) {
    // With a model, and with the same text as the flag's own detail and no model.
    for (const source of ["model", "flag"]) {
      const label = `${name} (${source})`;
      const { dir, repoRoot } = await factory();
      const flag = await appendFlag(dir, { kind: "gap", title: "broker not ready", detail: source === "flag" ? around(step) : "d" }, NOW);
      const created = await curateFlags(dir, source === "flag" ? { now: NOW, noLlm: true } : { now: NOW, llm: modelThatWrites(around(step)) });
      assert.equal(created[0].draft, true, label);
      assertOnlyReads(await readFile(created[0].file, "utf8"), gone, label);
      await assert.rejects(() => acceptProposal(dir, flag.id, { repoRoot, now: NOW }), /still a draft/, label);
    }
  }
});

test("POST /api/curate withholds a manifest, a configuration, and a command beside a marker, also when the verifier passes them", async () => {
  for (const [name, step, gone] of UNSAFE_STEPS) {
    for (const [verdict, reply] of [["pass", { kind: "pass" }], ["block", BLOCK]]) {
      const label = `${name} (${verdict})`;
      const paths = await dashboardFixture();
      await appendFlag(paths.memoryPath, { kind: "gap", title: "broker not ready", detail: "Say what to do when a broker is not ready.", environment: "stg" }, NOW);
      const model = stubModel(around(step));
      const verifier = await startFixture(reply);
      try {
        await withDashboard(paths, { fetchImpl: model.fetchImpl, verifierUrl: verifier.url }, async ({ post }) => {
          const result = await post("/api/curate");
          assert.equal(result.status, 200, `${label}: ${JSON.stringify(result.body)}`);
          assert.deepEqual([result.body.created.length, result.body.drafts, result.body.created[0].draft], [1, 1, true], label);
          assertOnlyReads(await readFile(path.join(paths.memoryPath, "proposals", `${result.body.created[0].id}.md`), "utf8"), gone, label);
        });
      } finally {
        await verifier.close();
      }
      assert.equal(verifier.requests.length >= 1, true, `${label}: the verifier read the steps as they were written`);
    }
  }
});

test("a marker a model wrote with nothing unsafe beside it changes nothing", async () => {
  const { dir } = await factory();
  await appendFlag(dir, { kind: "gap", title: "a gap", detail: "d" }, NOW);
  const answer = `1. A step was ${WITHHELD_MARKER} last time.\n2. Run ${READ_PODS}`;
  const created = await curateFlags(dir, { now: NOW, llm: modelThatWrites(answer) });
  const text = await readFile(created[0].file, "utf8");
  assert.equal(created[0].draft, false);
  assert.equal(text.endsWith(`## Steps\n\n${answer}\n`), true);
});

test("POST /api/curate never keeps a command that is not a read, whether the verifier passes it, blocks it, or cannot be reached", async () => {
  for (const [name, reply] of [["pass", { kind: "pass" }], ["block", BLOCK], ["unreachable", null]]) {
    const paths = await dashboardFixture();
    await appendFlag(paths.memoryPath, { kind: "gap", title: "broker not ready", detail: "Say what to do when a broker is not ready.", environment: "stg" }, NOW);
    const model = stubModel(ANSWER);
    const verifier = reply ? await startFixture(reply) : null;
    try {
      await withDashboard(paths, { fetchImpl: model.fetchImpl, verifierUrl: verifier ? verifier.url : "http://127.0.0.1:1" }, async ({ post }) => {
        const result = await post("/api/curate");
        assert.equal(result.status, 200, `${name}: ${JSON.stringify(result.body)}`);
        assert.deepEqual([result.body.created.length, result.body.drafts, result.body.created[0].draft], [1, 1, true], name);
        const text = await readFile(path.join(paths.memoryPath, "proposals", `${result.body.created[0].id}.md`), "utf8");
        assertQuarantined(text, name);
        assert.equal(text.includes(`\n${READ_PODS}\n`), true, `${name}: the read on its own line is kept`);
        assert.equal(text.includes(`\`${READ_KAFKA}\``), true, `${name}: the read in backticks is kept`);
        assert.equal(text.includes("6. Name the topic that fills the disk."), true, name);
        if (name !== "pass") assert.match(text, /^## Verifier findings$/m, `${name}: the findings are still written`);
        assert.equal(JSON.stringify(result.body).includes("kubectl"), false, `${name}: the reply holds no command`);
      });
    } finally {
      if (verifier) await verifier.close();
    }
    assert.equal(model.calls, 1, name);
    // The verifier was asked about the steps as the model wrote them.
    if (verifier) assert.equal(verifier.requests.some((request) => request.url === "/v1/check-command"), true, name);
  }
});
