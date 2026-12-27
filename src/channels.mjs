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

const MODEL_HEADING = "## Model\n\n";

// Why the model's text stays on this machine, in a fixed order. Empty for a
// report with no model text, and for a clean answer from a model that is not a
// preview.
function withholdReasons(report, env) {
  const reasons = [];
  if (env?.KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL === "1") reasons.push("KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1");
  const used = Boolean(report?.model?.used);
  if (used && report.model.preview === true) reasons.push("preview model");
  const outcome = report?.verification?.outcome;
  if (used && (outcome === "fail-closed" || outcome === "withdrawn")) reasons.push(`verifier outcome ${outcome}`);
  if (used && Array.isArray(report.modelContradictions) && report.modelContradictions.length > 0) reasons.push("model grounding warning");
  if (used && Array.isArray(report.modelOmitted) && report.modelOmitted.length > 0) reasons.push("omitted required abstention");
  return reasons;
}

// The report as Slack, Teams and email get it. The local outbox file is always
// the whole report. Off this machine, the body of the Model section is replaced
// by one line that says why, when the operator asked for that, or when the
// text came from a preview model, failed the verifier, contradicts the facts,
// or left out a required abstention. Any other report is returned unchanged,
// byte for byte.
//
// The cut is at the first "## Model" heading. The model's text is printed as
// it was written, so it can hold that heading itself, and a later match would
// leave the text before it in place. A heading planted in the reported text
// cuts earlier, which withholds more and never less.
export function externalReportMarkdown(report, env = process.env) {
  const markdown = report?.markdown;
  if (typeof markdown !== "string") return markdown;
  const reasons = withholdReasons(report, env);
  if (reasons.length === 0) return markdown;
  let cut;
  if (markdown.startsWith(MODEL_HEADING)) cut = MODEL_HEADING.length;
  else {
    const at = markdown.indexOf(`\n${MODEL_HEADING}`);
    if (at === -1) return markdown;
    cut = at + 1 + MODEL_HEADING.length;
  }
  return `${markdown.slice(0, cut)}Withheld from external delivery (${reasons.join(", ")}). The deterministic sections above are authoritative; see the local outbox report for full review details.\n`;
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
  if (report.brokerReceipts?.length) {
    const receiptsFile = path.join(dir, `${id}.broker-receipts.json`);
    await writeFile(receiptsFile, JSON.stringify({ receipts: report.brokerReceipts }) + "\n", { flag: "wx", mode: 0o600 });
    results[0].receiptsFile = receiptsFile;
  }
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  // What leaves this machine. The file above is the whole report.
  const external = externalReportMarkdown(report, env);

  if (targets.includes("slack")) {
    results.push(await postWebhook("slack", env.SLACK_WEBHOOK_URL, { text: external }, fetchImpl, env));
  }
  if (targets.includes("teams")) {
    results.push(await postWebhook("teams", env.TEAMS_WEBHOOK_URL, { text: external }, fetchImpl, env));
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
      external,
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
