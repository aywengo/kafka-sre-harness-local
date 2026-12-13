import assert from "node:assert/strict";
import test from "node:test";
import { loadJson } from "../src/clusters.mjs";
import { PREVIEW_CAP_PREFIX, PREVIEW_HOSTED_LEAD, PREVIEW_LOCAL_LEAD } from "../src/report.mjs";
import { triage } from "../src/triage.mjs";

const LOCAL_LEAD = "A local model restated the facts below. The sections above stay authoritative.";
const HOSTED_LEAD = "A hosted model restated the facts below. The sections above stay authoritative.";
const CAP_NOTE = "The reply stopped at the token cap.";
const CAP_ONLY = "The reply stopped at the token cap. The sections above stay authoritative.";

const INCIDENT = {
  cluster: "demo",
  text: "Health check for the demo cluster.",
  playbook: "strimzi-health",
  observed: { kafka: { items: [] }, pods: { items: [] }, events: { items: [] } },
};

function modelSection(markdown) {
  const marker = "## Model\n\n";
  const at = markdown.indexOf(marker);
  assert.notEqual(at, -1);
  const body = markdown.slice(at + marker.length);
  assert.equal(body.endsWith("\n"), true);
  return body.slice(0, -1);
}

function openaiReply(text, finishReason) {
  return { choices: [{ message: { content: text }, finish_reason: finishReason }] };
}

function anthropicReply(text, stopReason) {
  return { stop_reason: stopReason, content: [{ type: "text", text }] };
}

// `ok` says whether a call succeeds. A call that does not answers HTTP 503, a provider error.
async function healthReport(llm, reply, ok = () => true) {
  const seen = [];
  const report = await triage(INCIDENT, {
    config: await loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    noLlm: false,
    llm: {
      ...llm,
      fetchImpl: async (url, init) => {
        seen.push({ url: String(url), body: JSON.parse(init.body) });
        if (!ok(seen.length)) return { ok: false, status: 503 };
        const payload = typeof reply === "function" ? reply(seen.length) : reply;
        return { ok: true, json: async () => payload };
      },
    },
    execImpl: async () => {
      throw new Error("kubectl should not run");
    },
  });
  return { report, seen };
}

test("a local endpoint keeps the local sentence", async () => {
  const text = "Alpha is ready.";
  for (const baseUrl of ["http://127.0.0.1:9/v1", "http://[::1]:9/v1"]) {
    const { report, seen } = await healthReport({ baseUrl }, openaiReply(text, "stop"));
    assert.equal(seen.length, 1);
    assert.equal(seen[0].url, `${baseUrl}/chat/completions`);
    assert.equal(seen[0].body.max_tokens, 600);
    assert.equal(seen[0].body.temperature, 0);
    assert.equal(modelSection(report.markdown), `${LOCAL_LEAD}\n\n${text}`);
    assert.equal(report.model.text, text);
  }
});

test("a hosted endpoint does not say local, and a complete answer matches aside from the label", async () => {
  assert.equal(HOSTED_LEAD.includes("local"), false);
  const text = "Alpha is ready.";
  const local = await healthReport({ baseUrl: "http://127.0.0.1:9/v1" }, openaiReply(text, "stop"));
  const hosted = await healthReport(
    { baseUrl: "https://api.example.com/v1", allowRemote: true },
    openaiReply(text, "stop"),
  );
  const claude = await healthReport(
    { api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true },
    anthropicReply(text, "end_turn"),
  );

  const localSection = modelSection(local.report.markdown);
  const hostedSection = modelSection(hosted.report.markdown);
  const claudeSection = modelSection(claude.report.markdown);
  assert.equal(localSection, `${LOCAL_LEAD}\n\n${text}`);
  assert.equal(hostedSection.slice(HOSTED_LEAD.length), localSection.slice(LOCAL_LEAD.length));
  assert.equal(claudeSection.slice(HOSTED_LEAD.length), localSection.slice(LOCAL_LEAD.length));
  assert.equal(hostedSection.startsWith(HOSTED_LEAD), true);
  assert.equal(claudeSection.startsWith(HOSTED_LEAD), true);
  assert.equal(hostedSection.includes("local"), false);
  assert.equal(claudeSection.includes("local"), false);
  assert.equal(hosted.report.model.text, text);
  assert.equal(claude.report.model.text, text);

  assert.equal(hosted.seen[0].url, "https://api.example.com/v1/chat/completions");
  assert.equal(hosted.seen[0].body.max_tokens, 600);
  assert.equal(hosted.seen[0].body.temperature, 0);
  assert.equal(claude.seen[0].url, "https://api.example.com/v1/messages");
  assert.equal(claude.seen[0].body.max_tokens, 600);
  assert.equal("temperature" in claude.seen[0].body, false);
  assert.equal(hosted.seen.length, 1);
  assert.equal(claude.seen.length, 1);
});

test("a length stop ending mid-sentence drops that fragment", async () => {
  const text = "Alpha is ready. Beta is still";
  const question = "Is Alpha ready? Beta is still";
  const cases = [
    {
      llm: { baseUrl: "https://api.example.com/v1", allowRemote: true },
      reply: openaiReply(text, "length"),
      url: "https://api.example.com/v1/chat/completions",
    },
    {
      llm: { api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true },
      reply: anthropicReply(text, "max_tokens"),
      url: "https://api.example.com/v1/messages",
    },
    {
      llm: { baseUrl: "http://127.0.0.1:9/v1" },
      reply: openaiReply(question, "length"),
      url: "http://127.0.0.1:9/v1/chat/completions",
    },
  ];
  for (const item of cases) {
    const { report, seen } = await healthReport(item.llm, item.reply);
    const section = modelSection(report.markdown);
    const kept = item.reply === cases[2].reply ? "Is Alpha ready?" : "Alpha is ready.";
    const lead = item.llm.baseUrl.startsWith("http://127.0.0.1") ? LOCAL_LEAD : HOSTED_LEAD;
    assert.equal(section, `${lead}\n\n${kept}\n\n${CAP_NOTE}`);
    assert.equal(report.markdown.includes("Beta is still"), false);
    assert.equal(section.includes("The sections above stay authoritative."), true);
    assert.equal(seen.length, 1);
    assert.equal(seen[0].url, item.url);
    assert.equal(seen[0].body.max_tokens, 600);
    if (item.llm.api === "anthropic") assert.equal("temperature" in seen[0].body, false);
    else assert.equal(seen[0].body.temperature, 0);
  }
});

test("a length stop inside a dotted config key or a version keeps only a finished sentence", async () => {
  const samples = [
    ["Alpha is ready. Check min.insync.replicas", "Alpha is ready.", "min.insync"],
    ["Check min.insync.replicas", "", "min.insync"],
    ["Alpha is ready. Check Kafka 4.3 before", "Alpha is ready.", "4.3"],
    ["Check Kafka 4.3 before", "", "4.3"],
  ];
  const callers = [
    {
      llm: { baseUrl: "https://api.example.com/v1", allowRemote: true },
      reply: (text) => openaiReply(text, "length"),
      lead: HOSTED_LEAD,
      url: "https://api.example.com/v1/chat/completions",
    },
    {
      llm: { api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true },
      reply: (text) => anthropicReply(text, "max_tokens"),
      lead: HOSTED_LEAD,
      url: "https://api.example.com/v1/messages",
    },
    {
      llm: { baseUrl: "http://127.0.0.1:9/v1" },
      reply: (text) => openaiReply(text, "length"),
      lead: LOCAL_LEAD,
      url: "http://127.0.0.1:9/v1/chat/completions",
    },
  ];
  for (const [text, kept, absent] of samples) {
    for (const caller of callers) {
      const { report, seen } = await healthReport(caller.llm, caller.reply(text));
      const section = modelSection(report.markdown);
      const expected = kept === "" ? CAP_ONLY : `${caller.lead}\n\n${kept}\n\n${CAP_NOTE}`;
      assert.equal(section, expected);
      assert.equal(section.includes(absent), false);
      assert.equal(report.model.text, text);
      assert.equal(seen.length, 1);
      assert.equal(seen[0].url, caller.url);
      assert.equal(seen[0].body.max_tokens, 600);
      if (caller.llm.api === "anthropic") assert.equal("temperature" in seen[0].body, false);
      else assert.equal(seen[0].body.temperature, 0);
      if (kept === "") assert.equal(section.includes("local"), false);
    }
  }
});

test("a length stop ignores a dot in an address or a kubernetes name, and keeps a closing mark", async () => {
  const samples = [
    ["min.insync.replicas stays 2. Beta is still", "min.insync.replicas stays 2.", "Beta is still"],
    ["Kafka 4.3 is current. Beta is still", "Kafka 4.3 is current.", "Beta is still"],
    ["Alpha is ready. Reach 10.1.2.3 before", "Alpha is ready.", "10.1.2.3"],
    ["Reach 10.1.2.3 before", "", "10.1.2.3"],
    ["Alpha is ready. See demo-broker-0.kafka.svc before", "Alpha is ready.", "kafka.svc"],
    ["See demo-broker-0.kafka.svc before", "", "kafka.svc"],
    ["Alpha is ready.\nCheck min.insync.replicas", "Alpha is ready.", "min.insync"],
    ['Alpha is ready." Check min.insync.replicas', 'Alpha is ready."', "min.insync"],
    ["Ready?) Check Kafka 4.3 before", "Ready?)", "4.3"],
    ['Go.") Check Kafka 4.3 before', 'Go.")', "4.3"],
    ["Use `ok.` Check Kafka 4.3 before", "Use `ok.`", "4.3"],
  ];
  for (const [text, kept, absent] of samples) {
    const { report } = await healthReport(
      { baseUrl: "https://api.example.com/v1", allowRemote: true },
      openaiReply(text, "length"),
    );
    const section = modelSection(report.markdown);
    const expected = kept === "" ? CAP_ONLY : `${HOSTED_LEAD}\n\n${kept}\n\n${CAP_NOTE}`;
    assert.equal(section, expected, text);
    assert.equal(section.includes(absent), false, text);
    assert.equal(report.model.text, text);
  }
});

test("a length stop with nothing complete does not print the fragment", async () => {
  const text = "Beta is still";
  const cases = [
    [{ baseUrl: "https://api.example.com/v1", allowRemote: true }, openaiReply(text, "length")],
    [{ api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true }, anthropicReply(text, "max_tokens")],
  ];
  for (const [llm, reply] of cases) {
    const { report, seen } = await healthReport(llm, reply);
    const section = modelSection(report.markdown);
    assert.equal(section, CAP_ONLY);
    assert.equal(section.includes("local"), false);
    assert.equal(report.markdown.includes("Beta"), false);
    assert.equal(seen.length, 1);
    assert.equal(seen[0].body.max_tokens, 600);
  }
});

test("a reply that stopped for another reason is unchanged, including a short complete answer", async () => {
  const text = "Fine";
  const mid = "Beta is still";
  const cases = [
    [{ baseUrl: "http://127.0.0.1:9/v1" }, openaiReply(text, "stop"), LOCAL_LEAD],
    [{ baseUrl: "https://api.example.com/v1", allowRemote: true }, openaiReply(text, "stop"), HOSTED_LEAD],
    [{ api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true }, anthropicReply(text, "end_turn"), HOSTED_LEAD],
    [{ baseUrl: "https://api.example.com/v1", allowRemote: true }, openaiReply(mid, "stop"), HOSTED_LEAD],
    [{ api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true }, anthropicReply(mid, "end_turn"), HOSTED_LEAD],
  ];
  for (const [llm, reply, lead] of cases) {
    const answer = reply.content ? reply.content[0].text : reply.choices[0].message.content;
    const { report } = await healthReport(llm, reply);
    const section = modelSection(report.markdown);
    assert.equal(section, `${lead}\n\n${answer}`);
    assert.equal(section.includes(CAP_NOTE), false);
    assert.equal(report.model.text, answer);
    if (lead === HOSTED_LEAD) assert.equal(section.includes("local"), false);
  }
});

test("hybrid labels the endpoint that answered and still calls remote first", async () => {
  const text = "Alpha is ready.";
  const remote = { baseUrl: "https://api.example.com/v1", model: "writer", allowRemote: true };
  const local = { baseUrl: "http://127.0.0.1:9/v1", model: "writer" };
  let calls = 0;
  const seen = [];
  const report = await triage(INCIDENT, {
    config: await loadJson(new URL("../config/clusters.example.json", import.meta.url)),
    noLlm: false,
    llm: {
      mode: "hybrid",
      remote,
      local,
      fetchImpl: async (url) => {
        calls += 1;
        seen.push(String(url));
        if (calls === 1) return { ok: false, status: 503 };
        return { ok: true, json: async () => openaiReply(text, "stop") };
      },
    },
    execImpl: async () => {
      throw new Error("kubectl should not run");
    },
  });
  assert.deepEqual(seen, [
    "https://api.example.com/v1/chat/completions",
    "http://127.0.0.1:9/v1/chat/completions",
  ]);
  assert.equal(modelSection(report.markdown), `${LOCAL_LEAD}\n\n${text}`);

  const hosted = await healthReport(
    { mode: "hybrid", remote, local },
    () => openaiReply(text, "stop"),
  );
  assert.deepEqual(hosted.seen.map((call) => call.url), ["https://api.example.com/v1/chat/completions"]);
  assert.equal(modelSection(hosted.report.markdown), `${HOSTED_LEAD}\n\n${text}`);
  assert.equal(modelSection(hosted.report.markdown).includes("local"), false);
});

test("a preview model gets the preview sentence, local or hosted, and the answer is unchanged", async () => {
  assert.equal(PREVIEW_LOCAL_LEAD, "A preview local model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.");
  assert.equal(PREVIEW_HOSTED_LEAD, "A preview hosted model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.");
  assert.equal(PREVIEW_HOSTED_LEAD.includes("local"), false);
  const text = "Alpha is ready.";
  const local = await healthReport({ baseUrl: "http://127.0.0.1:9/v1", preview: true }, openaiReply(text, "stop"));
  const hosted = await healthReport({ baseUrl: "https://api.example.com/v1", allowRemote: true, preview: true }, openaiReply(text, "stop"));
  const claude = await healthReport({ api: "anthropic", baseUrl: "https://api.example.com", allowRemote: true, preview: true }, anthropicReply(text, "end_turn"));
  assert.equal(modelSection(local.report.markdown), `${PREVIEW_LOCAL_LEAD}\n\n${text}`);
  assert.equal(modelSection(hosted.report.markdown), `${PREVIEW_HOSTED_LEAD}\n\n${text}`);
  assert.equal(modelSection(claude.report.markdown), `${PREVIEW_HOSTED_LEAD}\n\n${text}`);
  for (const { report } of [local, hosted, claude]) {
    assert.equal(report.model.preview, true);
    assert.equal(report.model.text, text);
    assert.equal(report.markdown.split("\n").filter((line) => line.startsWith("## ")).length, 7, "the seven headings, and no new one");
  }

  // Anything but true is not a preview: the sentence is the usual one and the report holds no preview key.
  for (const preview of [undefined, false, "true", 1]) {
    const plain = await healthReport({ baseUrl: "http://127.0.0.1:9/v1", preview }, openaiReply(text, "stop"));
    assert.equal(modelSection(plain.report.markdown), `${LOCAL_LEAD}\n\n${text}`, String(preview));
    assert.equal("preview" in plain.report.model, false, String(preview));
  }
});

test("a preview answer cut at the token cap still says preview", async () => {
  const cut = await healthReport({ baseUrl: "http://127.0.0.1:9/v1", preview: true }, openaiReply("Alpha is ready. Beta is still", "length"));
  assert.equal(modelSection(cut.report.markdown), `${PREVIEW_LOCAL_LEAD}\n\nAlpha is ready.\n\n${CAP_NOTE}`);
  const nothing = await healthReport({ baseUrl: "https://api.example.com/v1", allowRemote: true, preview: true }, openaiReply("Beta is still", "length"));
  assert.equal(modelSection(nothing.report.markdown), `${PREVIEW_CAP_PREFIX}${CAP_ONLY}`);
  assert.equal(modelSection(nothing.report.markdown), "Preview model: The reply stopped at the token cap. The sections above stay authoritative.");
  assert.equal(nothing.report.markdown.includes("Beta"), false);
});

test("hybrid says preview only when the preview model is the one that answered", async () => {
  const text = "Alpha is ready.";
  const remote = { baseUrl: "https://api.example.com/v1", model: "writer", allowRemote: true };
  const local = { baseUrl: "http://127.0.0.1:9/v1", model: "writer", preview: true };
  const fellBack = await healthReport(
    { mode: "hybrid", remote, local },
    (call) => (call === 1 ? null : openaiReply(text, "stop")),
    (call) => call !== 1,
  );
  assert.deepEqual(fellBack.seen.map((call) => call.url), ["https://api.example.com/v1/chat/completions", "http://127.0.0.1:9/v1/chat/completions"]);
  assert.equal(modelSection(fellBack.report.markdown), `${PREVIEW_LOCAL_LEAD}\n\n${text}`);
  assert.equal(fellBack.report.model.preview, true);

  const answered = await healthReport({ mode: "hybrid", remote, local }, () => openaiReply(text, "stop"));
  assert.deepEqual(answered.seen.map((call) => call.url), ["https://api.example.com/v1/chat/completions"]);
  assert.equal(modelSection(answered.report.markdown), `${HOSTED_LEAD}\n\n${text}`);
  assert.equal("preview" in answered.report.model, false);
});
