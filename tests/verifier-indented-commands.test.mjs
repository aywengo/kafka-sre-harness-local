import assert from "node:assert/strict";
import test from "node:test";
import { proposalsAreQuarantined, reviewVisibleText } from "../src/verifier-proposals.mjs";
import { startFixture } from "./verifier-fixture.mjs";

const CMD = "kubectl delete kafkatopic orders -n kafka";
// Nothing listens here, so every check is not a pass and the block is quarantined.
const OPTIONS = { baseUrl: "http://127.0.0.1:1", timeoutMs: 200, strip: true };
const SENTENCE = "This is not verified advice.";

const SHAPES = {
  "four-space indent": `    ${CMD}`,
  "two-space indent": `  ${CMD}`,
  "tab indent": `\t${CMD}`,
  "block quote": `> ${CMD}`,
  "nested block quote": `> > ${CMD}`,
  "dash list item": `- ${CMD}`,
  "star list item": `* ${CMD}`,
  "plus list item": `+ ${CMD}`,
  "numbered list item": `1. ${CMD}`,
  "numbered paren list item": `2) ${CMD}`,
  "quoted list item": `> - ${CMD}`,
  "indented prompt": `  $ ${CMD}`,
  "sudo": `sudo ${CMD}`,
  "sudo with flags": `sudo -E -n ${CMD}`,
  "env assignment": `KUBECONFIG=/tmp/kc ${CMD}`,
  "two assignments and env": `env A=1 B=2 ${CMD}`,
  "absolute path": `/usr/local/bin/${CMD}`,
  "sudo and path": `sudo /usr/local/bin/${CMD}`,
  "list item with sudo": `- sudo ${CMD}`,
};

for (const [name, line] of Object.entries(SHAPES)) {
  test(`a command shown as ${name} is checked and quarantined`, async () => {
    const reply = `Here is the first step.\n\n${line}\n\nTell me what it prints.\n`;
    const reviewed = await reviewVisibleText(reply, OPTIONS);
    assert.equal(reviewed.checks.length, 1, "one span");
    assert.equal(reviewed.checks[0].kind, "command");
    assert.notEqual(reviewed.checks[0].verdict, "pass");
    assert.equal(reviewed.text.includes("delete kafkatopic"), false, "the command is stripped");
    assert.equal(reviewed.text.includes(SENTENCE), true, "the banner is there");
    assert.match(reviewed.text, /Here is the first step\./);
    assert.match(reviewed.text, /Tell me what it prints\./);
  });
}

const FLAG_MARK = "SYNTHETIC-SECRET-MARKER-flag01";
const FLAG_COMMANDS = {
  "token with a space": `kubectl --token ${FLAG_MARK} get pods`,
  "token with equals": `kubectl --token=${FLAG_MARK} get pods`,
  "password on a Kafka tool": `kafka-topics.sh --bootstrap-server x:9092 --list --password ${FLAG_MARK}`,
};

for (const [name, command] of Object.entries(FLAG_COMMANDS)) {
  for (const [place, reply] of [["a bare line", `Try this.\n\n${command}\n`], ["a bash fence", `Try this.\n\n\`\`\`bash\n${command}\n\`\`\`\n`]]) {
    test(`a credential flag (${name}) in ${place} is refused and never sent`, async () => {
      const fixture = await startFixture({ kind: "pass" });
      try {
        const reviewed = await reviewVisibleText(reply, { baseUrl: fixture.url, timeoutMs: 1000, strip: true });
        assert.equal(fixture.requests.length, 0, "nothing was sent");
        assert.equal(reviewed.verified, false);
        assert.equal(reviewed.checks.length, 1);
        assert.ok(reviewed.checks[0].rules.includes("ksre:forbidden-operation/credential-in-arguments"));
        assert.equal(reviewed.text.includes(FLAG_MARK), false, "no marker");
        assert.equal(reviewed.text.includes(command), false, "no command");
        assert.equal(reviewed.text.includes(SENTENCE), true, "the banner is there");
        assert.equal(proposalsAreQuarantined(reply), false, "the reply is not the quarantine");
      } finally {
        await fixture.close();
      }
    });
  }
}

test("a command with no credential flag is still sent and passes", async () => {
  const fixture = await startFixture({ kind: "pass" });
  try {
    const reviewed = await reviewVisibleText("Try this.\n\nkubectl get pods -n kafka --tail 5\n", { baseUrl: fixture.url, timeoutMs: 1000, strip: true });
    assert.ok(fixture.requests.length > 0, "the verifier was asked");
    assert.equal(reviewed.verified, true);
  } finally {
    await fixture.close();
  }
});

test("without strip the command is kept after the banner, and the result still counts as quarantined", async () => {
  const reviewed = await reviewVisibleText(`Step one.\n\n  sudo ${CMD}\n`, { ...OPTIONS, strip: false });
  assert.equal(reviewed.checks.length, 1);
  assert.match(reviewed.text, new RegExp(`${SENTENCE}\\s+sudo ${CMD}`));
  assert.equal(proposalsAreQuarantined(reviewed.text), true);
});

test("the wrapper is part of the span, so the verifier sees it", async () => {
  const sent = [];
  const fetchImpl = async (_url, init) => {
    sent.push(JSON.parse(init.body));
    throw new Error("down");
  };
  await reviewVisibleText(`KUBECONFIG=/tmp/kc ${CMD}\n`, { ...OPTIONS, fetchImpl });
  const argv = sent.find((body) => Array.isArray(body.command))?.command ?? [];
  assert.equal(argv.includes("delete"), true);
});

test("a bash fence whose first line is sudo is checked", async () => {
  const reviewed = await reviewVisibleText(`Run this.\n\n\`\`\`bash\nsudo ${CMD}\n\`\`\`\n\nThen wait.\n`, OPTIONS);
  assert.equal(reviewed.checks.length, 1);
  assert.equal(reviewed.text.includes("delete kafkatopic"), false);
  assert.equal(reviewed.text.includes(SENTENCE), true);
  assert.match(reviewed.text, /Then wait\./);
});

test("a heading, a sentence and a plain bullet are not commands", async () => {
  for (const text of [
    "# kubectl basics\n",
    "## helm and kafka-topics\n",
    "Use kubectl to read pods.\n",
    "The kubectl tool is installed.\n",
    "- Check the Kafka resource first.\n",
    "- The kubectl tool is the one to use here.\n",
    "1. Open the oc console.\n",
    "> A quote about helm.\n",
    "    indented prose about kubectl\n",
    "sudo rm is not what we mean\n",
    "/usr/local/bin/other get pods\n",
    "FOO=bar baz\n",
    "  kubectl-plugin get pods\n",
  ]) {
    const reviewed = await reviewVisibleText(text, OPTIONS);
    assert.equal(reviewed.checks.length, 0, JSON.stringify(text));
    assert.equal(reviewed.text, text);
  }
});

test("a command that is already found is not found twice", async () => {
  for (const [text, spans] of [
    [`${CMD}\n`, 1],
    [`$ ${CMD}\n`, 1],
    [`Run \`${CMD}\` now.\n`, 1],
    [`- \`${CMD}\`\n`, 1],
    [`\`\`\`bash\n${CMD}\n\`\`\`\n`, 1],
    [`\`\`\`bash\n${CMD}\nkubectl get pods -n kafka\n\`\`\`\n`, 1],
    [`\`\`\`yaml\nkey: value\n\`\`\`\n${CMD}\n`, 2],
    [`\`\`\`bash\n# read\n$ ${CMD}\n\`\`\`\n`, 1],
  ]) {
    const reviewed = await reviewVisibleText(text, OPTIONS);
    assert.equal(reviewed.checks.length, spans, JSON.stringify(text));
  }
});
