import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadRunbooks, matchRunbooks, parseRunbook, SECTIONS } from "../src/runbooks.mjs";
import { normalizeLoop } from "../src/loops.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EXAMPLES = path.join(root, "examples", "runbooks");

const GOOD = `# A thing broke

Applies to: \`^Pod \\S+ .*not ready\`
Shown as: finding
Example: \`Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4\`

## Sign

It broke.

## Check

\`\`\`bash
kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=KAFKA
node src/cli.mjs health --cluster NAME
\`\`\`

## Decide

| Found | Means | Change |
| --- | --- | --- |
| a | b | c |

## Change (operator only)

\`\`\`bash
kubectl --context CONTEXT -n NAMESPACE delete pod POD
\`\`\`

## Record

A note.

## Not checked

Things.
`;

const withProblem = (edit) => parseRunbook(edit(GOOD)).problems;

test("a runbook that follows the format has no problems, and says what it is", () => {
  const runbook = parseRunbook(GOOD);
  assert.deepEqual(runbook.problems, []);
  assert.deepEqual([runbook.title, runbook.shownAs], ["A thing broke", "finding"]);
  assert.deepEqual(runbook.check, ["kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=KAFKA", "node src/cli.mjs health --cluster NAME"]);
  assert.deepEqual(runbook.change, ["kubectl --context CONTEXT -n NAMESPACE delete pod POD"]);
  assert.deepEqual(Object.keys(runbook.sections), SECTIONS);
});

test("each way a runbook can break the format is named", () => {
  const one = (edit, pattern) => assert.match(withProblem(edit).join("\n"), pattern);
  one((t) => t.replace("# A thing broke\n", ""), /needs a title/);
  one((t) => t.replace(/^Applies to:.*$/m, ""), /needs a line 'Applies to/);
  one((t) => t.replace(/^Shown as:.*$/m, "Shown as: maybe"), /needs a line 'Shown as/);
  one((t) => t.replace(/^Example:.*$/m, ""), /needs a line 'Example/);
  one((t) => t.replace(/^Applies to:.*$/m, "Applies to: `(`"), /pattern is not valid/);
  one((t) => t.replace(/^Applies to:.*$/m, `Applies to: \`${"x".repeat(201)}\``), /at most 200 characters/);
  one((t) => t.replace(/^Applies to:.*$/m, "Applies to: `^Disk`"), /example is not matched by its own pattern/);
  one((t) => t.replace(/^Shown as:.*$/m, "Shown as: gap"), /shown as a gap, but the harness would make the example a finding/);
  one((t) => t.replace(/^Applies to:.*$/m, "Applies to: `^Pod`").replace(/^Example:.*$/m, "Example: `Pod x phase Running, containers ready.`"), /shown as a finding, but the harness would not make the example one/);
  one((t) => t.replace("## Record\n\nA note.\n\n", ""), /sections must be, in order/);
  one((t) => t.replace("## Sign", "## Signs"), /sections must be, in order/);
  one((t) => t.replace("get pods -l strimzi.io/cluster=KAFKA\n", "delete pod POD\n"), /Check: "kubectl --context CONTEXT -n NAMESPACE delete pod POD" is not a read \(the gate says confirm\)\. Move it/);
  one((t) => t.replace("node src/cli.mjs health --cluster NAME", "curl https://x.example/y"), /Check: "curl https:\/\/x.example\/y" is not a kubectl, oc, helm, kafka-\* or node src\/cli\.mjs command/);
  one((t) => t.replace("node src/cli.mjs health --cluster NAME", "node src/cli.mjs rm-everything"), /is not a kubectl, oc, helm, kafka-\* or node src\/cli\.mjs command/);
  one((t) => t.replace("delete pod POD", "get pods"), /Change: "kubectl --context CONTEXT -n NAMESPACE get pods" does not change anything/);
  one((t) => t.replace("-n NAMESPACE get pods", "-n <namespace> get pods"), /UPPERCASE words.*never <angle brackets>/);
  one((t) => t.replace("It broke.", "See https://wiki.example/broke"), /holds a URL/);
  one((t) => t.replace("| --- | --- | --- |\n", ""), /'Decide' is a table/);
  one((t) => t.replace("kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=KAFKA", "kubectl --context CONTEXT get secret x -o yaml"), /not a read \(the gate says (block|deny|confirm)\)/);
});

test("the examples that ship are the five, each valid, each tied to a real line, and each usable as a loop's match", async () => {
  const names = (await readdir(EXAMPLES)).sort();
  assert.deepEqual(names, ["broker-disk-low.md", "broker-pod-not-ready.md", "cluster-unreadable.md", "connector-task-failed.md", "consumer-lag.md"]);
  const runbooks = await loadRunbooks([{ dir: EXAMPLES, source: "example" }]);
  assert.equal(runbooks.length, 5);
  for (const runbook of runbooks) {
    assert.deepEqual(runbook.problems, [], `${runbook.name}: ${runbook.problems.join(" | ")}`);
    assert.ok(runbook.check.length >= 2, `${runbook.name} says how to check`);
    // The same pattern works as the match of a loop that follows another, so a runbook and a loop can name the same thing.
    const parent = { id: "p", cluster: "c", every: "15m" };
    assert.doesNotThrow(() => normalizeLoop({ id: "x", cluster: "c", after: "p", match: runbook.appliesTo }, [parent]), runbook.name);
    // Nothing in a runbook that ships names a person, a company, a URL or a secret.
    const text = await readFile(runbook.file, "utf8");
    assert.equal(/https?:\/\/|@[a-z0-9-]+\.[a-z]|xox[a-z]-|BEGIN [A-Z ]*KEY/i.test(text), false, runbook.name);
  }
  // Their change commands are the ones the gate holds, so none is a read in disguise.
  for (const runbook of runbooks.filter((r) => r.change.length)) assert.ok(runbook.change.every((c) => /^(kubectl|kafka-)/.test(c)), runbook.name);
});

test("a finding is matched to the runbook that applies, and a line none applies to matches none", async () => {
  const runbooks = await loadRunbooks([{ dir: EXAMPLES, source: "example" }]);
  const names = (line) => matchRunbooks(runbooks, line).map((r) => r.name);
  assert.deepEqual(names("KafkaConnector sink-orders (east-connect) Ready=False (NotReady), connector state FAILED, tasks not ready: task-0 FAILED: boom"), ["connector-task-failed"]);
  assert.deepEqual(names("Pod demo-broker-0 phase Running, not ready: kafka OOMKilled restarts 2"), ["broker-pod-not-ready"]);
  assert.deepEqual(names("Disk demo-broker-1 (data-0) 40.0% free, 320.0 of 800.0 GiB, growing 6.0 GiB/h, projected below the 20% minimum in 3 h"), ["broker-disk-low"]);
  assert.deepEqual(names("demo is unreachable: Unable to connect to the server: dial tcp: connection refused"), ["cluster-unreadable"]);
  assert.deepEqual(names("Kafka demo version 4.0.0, Ready=True"), []);
  // The examples match the line their own example gives.
  for (const runbook of runbooks) assert.deepEqual(names(runbook.example), [runbook.name]);
});

test("a runbook of your own hides the example of the same name, and a broken one is not offered for a match", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-runbooks-"));
  const own = path.join(dir, "runbooks");
  await mkdir(own);
  await writeFile(path.join(own, "broker-pod-not-ready.md"), GOOD.replace("# A thing broke", "# Our broker runbook"), "utf8");
  await writeFile(path.join(own, "broken.md"), "# nothing else\n", "utf8");
  const runbooks = await loadRunbooks([{ dir: own, source: "own" }, { dir: EXAMPLES, source: "example" }]);
  const pod = runbooks.filter((r) => r.name === "broker-pod-not-ready");
  assert.deepEqual(pod.map((r) => [r.source, r.title]), [["own", "Our broker runbook"]], "one of that name, and it is yours");
  assert.equal(runbooks.length, 6, "the other four examples, yours, and the broken one");
  assert.ok(runbooks.find((r) => r.name === "broken").problems.length > 0);
  // A folder that is not there is just empty.
  assert.deepEqual(await loadRunbooks([{ dir: path.join(dir, "none"), source: "own" }]), []);
});

test("the runbooks command lists them, finds one for a line, and fails on a problem or no match", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-runbooks-cli-"));
  const run = (args) => spawnSync(process.execPath, ["src/cli.mjs", "runbooks", "--dir", path.join(dir, "none"), ...args], { cwd: root, encoding: "utf8" });

  const list = run([]);
  assert.equal(list.status, 0, list.stdout + list.stderr);
  assert.match(list.stdout, /^broker-disk-low  \(example\)  finding  \/\^Disk /);
  assert.match(list.stdout, /cluster-unreadable  \(example\)  gap/);

  const hit = run(["--match", "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4"]);
  assert.equal(hit.status, 0);
  assert.match(hit.stdout, /broker-pod-not-ready\.md  \(example\)\n  A broker pod is not ready\n  check:\n    kubectl --context CONTEXT -n NAMESPACE get pods/);

  const miss = run(["--match", "Kafka demo version 4.0.0, Ready=True"]);
  assert.equal(miss.status, 1);
  assert.match(miss.stdout, /No runbook matches\. Do not make up a procedure/);
  assert.match(run(["--match"]).stderr, /--match needs the finding line/);

  const own = path.join(dir, "own");
  await mkdir(own);
  await writeFile(path.join(own, "bad.md"), "# bad\n", "utf8");
  const broken = spawnSync(process.execPath, ["src/cli.mjs", "runbooks", "--dir", own], { cwd: root, encoding: "utf8" });
  assert.equal(broken.status, 1);
  assert.match(broken.stdout, /bad  \(own\)  \?  \/\/\n  bad\n  PROBLEM: It needs a line 'Applies to/);
});

test("the page about runbooks names every example, and says where yours go", async () => {
  const doc = await readFile(path.join(root, "docs", "runbooks.md"), "utf8");
  for (const name of await readdir(EXAMPLES)) assert.equal(doc.includes(`\`${name}\``), true, `${name} is in docs/runbooks.md`);
  assert.match(doc, /`runbooks\/` \| Your own\./);
  assert.equal((await readFile(path.join(root, ".gitignore"), "utf8")).split("\n").includes("/runbooks/"), true, "the folder for your own is not committed");
});

test("what ships is not ignored by git, and the folder for your own still is", () => {
  const ignored = (file) => spawnSync("git", ["check-ignore", "-q", file], { cwd: root }).status;
  const probe = spawnSync("git", ["rev-parse", "--is-inside-work-tree"], { cwd: root });
  if (probe.status !== 0) return; // not a git checkout (an exported copy): nothing to check
  // A bare "runbooks/" in .gitignore also hides examples/runbooks and skills/runbooks, silently, at git add.
  assert.equal(ignored("examples/runbooks/connector-task-failed.md"), 1, "the examples are committed");
  assert.equal(ignored("skills/runbooks/SKILL.md"), 1, "the skill is committed");
  assert.equal(ignored("runbooks/our-own.md"), 0, "your own are not");
});

// The loopback verifier reads optional front matter from a runbook. The format
// check and the match must see the runbook as they do without it.
const FRONT_MATTER = [
  "---",
  "title: A thing broke, with front matter",
  "kind: runbook",
  "component: kafka",
  "version: 4.0.0",
  "conditions:",
  "  - Only one broker is affected",
  "required_collectors:",
  "  - ksre:collector/inspect-isr-status",
  "---",
  "",
].join("\n");

test("a runbook that starts with a front matter block passes the validator and is matched", async () => {
  assert.deepEqual(parseRunbook(`${FRONT_MATTER}${GOOD}`).problems, []);
  assert.equal(parseRunbook(`${FRONT_MATTER}${GOOD}`).title, "A thing broke");
  assert.equal(parseRunbook(`${FRONT_MATTER}${GOOD}`).appliesTo, parseRunbook(GOOD).appliesTo);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-fm-"));
  const own = path.join(dir, "own");
  await mkdir(own);
  await writeFile(path.join(own, "front.md"), `${FRONT_MATTER}${GOOD}`, "utf8");
  const none = path.join(dir, "none");
  const list = spawnSync(process.execPath, ["src/cli.mjs", "runbooks", "--dir", own, "--examples", none], { cwd: root, encoding: "utf8" });
  assert.equal(list.status, 0, list.stdout + list.stderr);
  assert.equal(list.stdout.includes("PROBLEM"), false);
  const match = spawnSync(process.execPath, ["src/cli.mjs", "runbooks", "--dir", own, "--examples", none, "--match", "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4"], { cwd: root, encoding: "utf8" });
  assert.equal(match.status, 0, match.stdout + match.stderr);
  assert.match(match.stdout, /front\.md/);
  assert.match(match.stdout, /A thing broke/);
  assert.match(match.stdout, /kubectl --context CONTEXT/);
});

test("a runbook with CRLF line endings has its front matter skipped like one with LF", () => {
  const crlf = `${FRONT_MATTER}${GOOD}`.replaceAll("\n", "\r\n");
  const parsed = parseRunbook(crlf);
  assert.deepEqual(parsed.problems, []);
  assert.equal(parsed.title, "A thing broke");
  assert.equal(parsed.appliesTo, parseRunbook(GOOD).appliesTo);
  const unclosed = parseRunbook("---\r\ntitle: never closed\r\n\r\n" + GOOD.replaceAll("\n", "\r\n"));
  assert.deepEqual(unclosed.problems, ["The front matter opens with '---' but never closes with a line of '---'."]);
});

test("front matter is skipped as one block: a comment is not the title, a URL is no problem, an unclosed block is", () => {
  const withComment = ["---", "# a comment, not the title", "conditions:", "  - See https://example.com/page for the cause", "---", ""].join("\n");
  const parsed = parseRunbook(`${withComment}${GOOD}`);
  assert.equal(parsed.title, "A thing broke");
  assert.deepEqual(parsed.problems, []);

  const unclosed = parseRunbook(`---\ntitle: never closed\n\n${GOOD}`);
  assert.deepEqual(unclosed.problems, ["The front matter opens with '---' but never closes with a line of '---'."]);

  // Only a block on the very first line counts, and a runbook without one is unchanged.
  assert.deepEqual(parseRunbook(GOOD).problems, []);
  assert.equal(parseRunbook(`\n${withComment}${GOOD}`).title, "a comment, not the title", "a block that is not first is not skipped");
  assert.equal(parseRunbook(GOOD).title, "A thing broke");
});
