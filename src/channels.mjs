import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

function slug(report) {
  const stamp = report.at.replace(/[:.]/g, "-");
  return `${report.cluster}-${report.playbook}-${stamp}`;
}

export function assertDeliveryAllowed(targets, env = process.env) {
  if (env.KAFKA_SRE_NO_DELIVERY !== "1") return;
  const refused = (targets || []).filter((target) => target === "slack" || target === "teams" || target === "email");
  if (refused.length > 0) {
    throw new Error(`KAFKA_SRE_NO_DELIVERY=1 refuses ${refused.join(", ")} delivery. Slack, Teams, and email (SMTP) stay off.`);
  }
}

export async function deliver(report, options) {
  const targets = options.targets?.length ? options.targets : ["local"];
  const env = options.env || process.env;
  assertDeliveryAllowed(targets, env);
  const dir = options.outbox;
  await mkdir(dir, { recursive: true });
  // A report is named after its cluster, playbook and time. Two schedules for
  // one environment that fall due in the same tick share all three, and the
  // second used to overwrite the first, losing a report the action log still
  // pointed at. Create the file exclusively and take -2, -3, ... when the name
  // is taken, so the usual name is unchanged and nothing is overwritten.
  const base = slug(report);
  let id = base;
  let file = path.join(dir, `${id}.md`);
  for (let n = 2; ; n += 1) {
    try {
      await writeFile(file, report.markdown, { encoding: "utf8", flag: "wx" });
      break;
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;
      id = `${base}-${n}`;
      file = path.join(dir, `${id}.md`);
    }
  }

  const results = [{ target: "local", status: "written", file }];
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;

  if (targets.includes("slack")) {
    results.push(await postWebhook("slack", env.SLACK_WEBHOOK_URL, { text: report.markdown }, fetchImpl, env));
  }
  if (targets.includes("teams")) {
    results.push(await postWebhook("teams", env.TEAMS_WEBHOOK_URL, { text: report.markdown }, fetchImpl, env));
  }
  if (targets.includes("email")) {
    assertDeliveryAllowed(["email"], env);
    const eml = path.join(dir, `${id}.eml`);
    const to = env.EMAIL_TO || "undisclosed-recipients:;";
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
      status: env.EMAIL_TO ? "drafted" : "drafted-without-address",
      file: eml,
    });
  }

  return results;
}

function loopback(hostname) {
  const host = hostname.toLowerCase().replace(/^\[|\]$/g, "");
  return host === "127.0.0.1" || host === "localhost" || host === "::1" || host.endsWith(".localhost");
}

async function postWebhook(target, url, payload, fetchImpl, env = process.env) {
  assertDeliveryAllowed([target], env);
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
