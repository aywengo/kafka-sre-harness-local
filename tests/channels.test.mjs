import assert from "node:assert/strict";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { deliver } from "../src/channels.mjs";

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
