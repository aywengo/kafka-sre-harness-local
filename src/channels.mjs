import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

function slug(report) {
  const stamp = report.at.replace(/[:.]/g, "-");
  return `${report.cluster}-${report.playbook}-${stamp}`;
}

export async function deliver(report, options) {
  const targets = options.targets?.length ? options.targets : ["local"];
  const dir = options.outbox;
  await mkdir(dir, { recursive: true });
  const id = slug(report);
  const file = path.join(dir, `${id}.md`);
  await writeFile(file, report.markdown, "utf8");

  const results = [{ target: "local", status: "written", file }];
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;

  if (targets.includes("slack")) {
    results.push(await postWebhook("slack", process.env.SLACK_WEBHOOK_URL, { text: report.markdown }, fetchImpl));
  }
  if (targets.includes("teams")) {
    results.push(await postWebhook("teams", process.env.TEAMS_WEBHOOK_URL, { text: report.markdown }, fetchImpl));
  }
  if (targets.includes("email")) {
    const eml = path.join(dir, `${id}.eml`);
    const to = process.env.EMAIL_TO || "undisclosed-recipients:;";
    const body = [
      `To: ${to}`,
      `Subject: [kafka-sre] ${report.cluster} ${report.playbook}`,
      `Date: ${report.at}`,
      "MIME-Version: 1.0",
      "Content-Type: text/plain; charset=utf-8",
      "",
      report.markdown,
    ].join("\n");
    await writeFile(eml, body, "utf8");
    results.push({
      target: "email",
      status: process.env.EMAIL_TO ? "drafted" : "drafted-without-address",
      file: eml,
    });
  }

  return results;
}

function loopback(hostname) {
  const host = hostname.toLowerCase().replace(/^\[|\]$/g, "");
  return host === "127.0.0.1" || host === "localhost" || host === "::1" || host.endsWith(".localhost");
}

async function postWebhook(target, url, payload, fetchImpl) {
  if (!url) return { target, status: "skipped", reason: `${target} webhook URL is unset.` };
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    return { target, status: "skipped", reason: `${target} webhook URL is invalid.` };
  }
  if (parsed.protocol !== "https:" && !loopback(parsed.hostname)) {
    return { target, status: "skipped", reason: `${target} webhook must be https, or a loopback URL.` };
  }
  let response;
  try {
    response = await fetchImpl(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
      redirect: "error",
      signal: AbortSignal.timeout(10_000),
    });
  } catch {
    return { target, status: "failed", reason: "request failed" };
  }
  if (!response.ok) return { target, status: "failed", reason: `HTTP ${response.status}` };
  return { target, status: "sent" };
}
