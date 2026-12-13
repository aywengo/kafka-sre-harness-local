import assert from "node:assert/strict";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { deliver, externalReportMarkdown } from "../src/channels.mjs";

function report() {
  return {
    at: "2026-11-20T17:00:00.000Z",
    cluster: "demo",
    playbook: "strimzi-health",
    markdown: "# Triage demo\n\nReady=False\n",
  };
}

test("local delivery writes a file and does not call the network", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-"));
  let called = false;
  const results = await deliver(report(), {
    targets: ["local"],
    outbox: dir,
    fetchImpl: async () => {
      called = true;
      throw new Error("network");
    },
  });
  assert.equal(called, false);
  assert.equal(results[0].status, "written");
  const text = await readFile(results[0].file, "utf8");
  assert.match(text, /Ready=False/);
});

test("slack is skipped until a webhook is set", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-"));
  const previous = process.env.SLACK_WEBHOOK_URL;
  delete process.env.SLACK_WEBHOOK_URL;
  let called = false;
  const results = await deliver(report(), {
    targets: ["slack", "email"],
    outbox: dir,
    fetchImpl: async () => {
      called = true;
      return { ok: true };
    },
  });
  if (previous === undefined) delete process.env.SLACK_WEBHOOK_URL;
  else process.env.SLACK_WEBHOOK_URL = previous;
  assert.equal(called, false);
  assert.equal(results.find((item) => item.target === "slack").status, "skipped");
  const email = results.find((item) => item.target === "email");
  assert.equal(email.status, "drafted-without-address");
  const eml = await readFile(email.file, "utf8");
  assert.match(eml, /Subject: \[kafka-sre\] demo strimzi-health/);
});

test("a loopback webhook receives the report", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-"));
  process.env.SLACK_WEBHOOK_URL = "http://127.0.0.1:9/hook";
  let body = "";
  let redirect;
  try {
    const results = await deliver(report(), {
      targets: ["slack"],
      outbox: dir,
      fetchImpl: async (_url, init) => {
        body = init.body;
        redirect = init.redirect;
        return { ok: true };
      },
    });
    assert.equal(results.find((item) => item.target === "slack").status, "sent");
    assert.match(body, /Ready=False/);
    assert.equal(redirect, "error");
  } finally {
    delete process.env.SLACK_WEBHOOK_URL;
  }
});

test("loopback includes ::1 and public http is skipped", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-"));
  process.env.SLACK_WEBHOOK_URL = "http://[::1]:9/hook";
  let called = false;
  try {
    const sent = await deliver(report(), {
      targets: ["slack"],
      outbox: dir,
      fetchImpl: async () => {
        called = true;
        return { ok: true };
      },
    });
    assert.equal(called, true);
    assert.equal(sent.find((item) => item.target === "slack").status, "sent");
    called = false;
    process.env.SLACK_WEBHOOK_URL = "http://example.com/hook";
    const skipped = await deliver(report(), {
      targets: ["slack"],
      outbox: dir,
      fetchImpl: async () => {
        called = true;
        return { ok: true };
      },
    });
    assert.equal(called, false);
    assert.equal(skipped.find((item) => item.target === "slack").status, "skipped");
  } finally {
    delete process.env.SLACK_WEBHOOK_URL;
  }
});

test("two reports with the same name never overwrite each other, and the first keeps the usual name", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-same-"));
  const make = (text) => ({ ...report(), markdown: `# Triage demo\n\n${text}\n` });
  // Two schedules for one environment that fall due in the same tick.
  const first = await deliver(make("Morning Strimzi check."), { targets: ["local"], outbox: dir });
  const second = await deliver(make("Scheduled strimzi-health check."), { targets: ["local"], outbox: dir });
  const third = await deliver(make("A third."), { targets: ["local"], outbox: dir });

  assert.equal(path.basename(first[0].file), "demo-strimzi-health-2026-11-20T17-00-00-000Z.md", "the usual name is unchanged");
  assert.equal(path.basename(second[0].file), "demo-strimzi-health-2026-11-20T17-00-00-000Z-2.md");
  assert.equal(path.basename(third[0].file), "demo-strimzi-health-2026-11-20T17-00-00-000Z-3.md");
  assert.match(await readFile(first[0].file, "utf8"), /Morning Strimzi check\./, "the first report survives");
  assert.match(await readFile(second[0].file, "utf8"), /Scheduled strimzi-health check\./);
  assert.match(await readFile(third[0].file, "utf8"), /A third\./);
});

test("an email draft follows its report's final name", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-eml-"));
  await deliver(report(), { targets: ["local"], outbox: dir });
  const second = await deliver(report(), { targets: ["local", "email"], outbox: dir });
  const eml = second.find((result) => result.target === "email");
  assert.equal(path.basename(eml.file), "demo-strimzi-health-2026-11-20T17-00-00-000Z-2.eml");
});

const FACTS = "# Triage demo\n\n## Findings\n\n- Pod demo-broker-0 is not ready\n\n";
const MODEL_TEXT = "A local model restated the facts below. The sections above stay authoritative.\n\nMODEL-PROSE-ZZ says all is well.";
const notice = (...reasons) => `Withheld from external delivery (${reasons.join(", ")}). The deterministic sections above are authoritative; see the local outbox report for full review details.\n`;

function modelReport(extra = {}) {
  return {
    ...report(),
    markdown: `${FACTS}## Model\n\n${MODEL_TEXT}\n`,
    model: { used: true, text: "MODEL-PROSE-ZZ says all is well.", endpoint: "http://127.0.0.1:1/v1" },
    ...extra,
  };
}

test("a clean report, a report with no model text and a report with no model are returned byte for byte", () => {
  const untouched = [
    report(),
    modelReport(),
    modelReport({ verification: { outcome: "verified" } }),
    modelReport({ verification: { outcome: "repaired" } }),
    modelReport({ verification: { outcome: "nothing-to-check" } }),
    modelReport({ modelContradictions: [], modelOmitted: [] }),
    modelReport({ model: { used: true, preview: false, text: "x" } }),
    // The model did not answer, so nothing it wrote is in the report, whatever else is set.
    modelReport({ model: { used: false, preview: true, text: "", reason: "Skipped with --no-llm." }, verification: { outcome: "fail-closed" }, modelContradictions: ["x"], modelOmitted: ["y"] }),
  ];
  for (const item of untouched) {
    assert.equal(externalReportMarkdown(item, {}), item.markdown);
    assert.equal(externalReportMarkdown(item, { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "0" }), item.markdown);
    assert.equal(externalReportMarkdown(item, { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "true" }), item.markdown);
  }
});

test("each reason withholds the Model section by itself, and names itself", () => {
  const cases = [
    [modelReport({ model: { used: true, preview: true, text: "x" } }), {}, ["preview model"]],
    [modelReport({ verification: { outcome: "fail-closed" } }), {}, ["verifier outcome fail-closed"]],
    [modelReport({ verification: { outcome: "withdrawn" } }), {}, ["verifier outcome withdrawn"]],
    [modelReport({ modelContradictions: ["It says all pods are healthy."] }), {}, ["model grounding warning"]],
    [modelReport({ modelOmitted: ["Insufficient live evidence"] }), {}, ["omitted required abstention"]],
    [modelReport(), { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "1" }, ["KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1"]],
  ];
  for (const [item, env, reasons] of cases) {
    const external = externalReportMarkdown(item, env);
    assert.equal(external, `${FACTS}## Model\n\n${notice(...reasons)}`, reasons.join());
    assert.equal(external.includes("MODEL-PROSE-ZZ"), false);
  }
});

test("the reasons come in one order, and the operator's switch also covers a report with no model text", () => {
  const all = modelReport({
    model: { used: true, preview: true, text: "x" },
    verification: { outcome: "fail-closed" },
    modelContradictions: ["a"],
    modelOmitted: ["b"],
  });
  assert.equal(
    externalReportMarkdown(all, { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "1" }),
    `${FACTS}## Model\n\n${notice("KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1", "preview model", "verifier outcome fail-closed", "model grounding warning", "omitted required abstention")}`,
  );
  const unused = { ...report(), markdown: `${FACTS}## Model\n\nNot used. Skipped with --no-llm.\n`, model: { used: false, text: "" } };
  assert.equal(externalReportMarkdown(unused, { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "1" }), `${FACTS}## Model\n\n${notice("KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1")}`);
  // Nothing to cut: a message with no Model section (an alert) leaves as it is.
  assert.equal(externalReportMarkdown(report(), { KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL: "1" }), report().markdown);
});

test("the cut is at the first Model heading, also when the report starts with it or the model wrote one", () => {
  const preview = { used: true, preview: true, text: "x" };
  const leading = { ...report(), markdown: "## Model\n\nMODEL-PROSE-ZZ\n", model: preview };
  assert.equal(externalReportMarkdown(leading, {}), `## Model\n\n${notice("preview model")}`);
  const forged = modelReport({ model: preview, markdown: `${FACTS}## Model\n\nMODEL-PROSE-ZZ first.\n\n## Model\n\nMODEL-PROSE-ZZ second.\n` });
  assert.equal(externalReportMarkdown(forged, {}), `${FACTS}## Model\n\n${notice("preview model")}`);
  // A heading that is only part of a line is not the section.
  const inline = modelReport({ model: preview, markdown: `# Triage demo\n\nThe text says ## Model\n\nand goes on.\n\n## Model\n\nMODEL-PROSE-ZZ\n` });
  assert.equal(externalReportMarkdown(inline, {}), `# Triage demo\n\nThe text says ## Model\n\nand goes on.\n\n## Model\n\n${notice("preview model")}`);
});

test("slack, teams and email get the withheld report, and the local file keeps the whole one", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-withheld-"));
  const item = modelReport({ model: { used: true, preview: true, text: "x" } });
  const posts = [];
  const results = await deliver(item, {
    targets: ["local", "slack", "teams", "email"],
    outbox: dir,
    env: { SLACK_WEBHOOK_URL: "http://127.0.0.1:9/slack", TEAMS_WEBHOOK_URL: "http://127.0.0.1:9/teams" },
    fetchImpl: async (url, init) => {
      posts.push({ url: String(url), text: JSON.parse(init.body).text });
      return { ok: true };
    },
  });
  const expected = `${FACTS}## Model\n\n${notice("preview model")}`;
  assert.deepEqual(posts, [
    { url: "http://127.0.0.1:9/slack", text: expected },
    { url: "http://127.0.0.1:9/teams", text: expected },
  ]);
  const eml = await readFile(results.find((result) => result.target === "email").file, "utf8");
  assert.equal(eml.endsWith(`\n\n${expected}`), true);
  assert.equal(eml.includes("MODEL-PROSE-ZZ"), false);
  assert.equal(await readFile(results[0].file, "utf8"), item.markdown, "the local file is the whole report");

  // A clean report from a model that is not a preview reaches all three unchanged.
  const clean = modelReport();
  const cleanPosts = [];
  const cleanResults = await deliver(clean, {
    targets: ["slack", "teams", "email"],
    outbox: dir,
    env: { SLACK_WEBHOOK_URL: "http://127.0.0.1:9/slack", TEAMS_WEBHOOK_URL: "http://127.0.0.1:9/teams" },
    fetchImpl: async (_url, init) => {
      cleanPosts.push(JSON.parse(init.body).text);
      return { ok: true };
    },
  });
  assert.deepEqual(cleanPosts, [clean.markdown, clean.markdown]);
  assert.equal((await readFile(cleanResults.find((result) => result.target === "email").file, "utf8")).endsWith(`\n\n${clean.markdown}`), true);
});
