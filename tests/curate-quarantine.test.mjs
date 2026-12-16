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
import { acceptProposal, appendFlag, curateFlags, memoryPaths, WITHHELD_COMMAND } from "../src/memory.mjs";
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
  assert.equal(text.includes(WITHHELD_COMMAND), true, label);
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
  assert.match(text, /6 commands that are not read-only were withheld/, "the five, and the broker pod a second time");
  assert.equal(text.includes(`- **${WITHHELD_COMMAND}**`), true, "the bold marks still close");
  // The read-only steps and the prose are as the model wrote them.
  assert.equal(text.includes(`\n${READ_PODS}\n`), true);
  assert.equal(text.includes(`Check \`${READ_KAFKA}\` and then \`${WITHHELD_COMMAND}\` if it is still not ready.`), true);
  assert.equal(text.includes(`3. Then run \`${WITHHELD_COMMAND}\` and wait.`), true);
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
  assert.equal(JSON.parse(/^description: (.*)$/m.exec(text)[1]), WITHHELD_COMMAND, "the front matter is still a quoted string");
  assert.equal(text.includes(`# ${WITHHELD_COMMAND}`), true);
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
    assert.equal(text.includes(WITHHELD_COMMAND), true, name);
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
    assert.equal(text.includes(WITHHELD_COMMAND), false, answer);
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
