#!/usr/bin/env node
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { deliver } from "./channels.mjs";
import { loadJson } from "./clusters.mjs";
import { enforceShell, listEnvironments } from "./environments.mjs";
import { classifyShell } from "./policy.mjs";
import { runDue } from "./schedule.mjs";
import { pollSlack } from "./slack.mjs";
import { triage } from "./triage.mjs";

function parseArgs(argv) {
  const [cmd, ...rest] = argv;
  const flags = {};
  const positionals = [];
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (token === "--") {
      positionals.push(...rest.slice(i + 1));
      break;
    }
    if (token.startsWith("--")) {
      const key = token.slice(2);
      const next = rest[i + 1];
      if (next === undefined || next.startsWith("--")) flags[key] = true;
      else {
        flags[key] = next;
        i += 1;
      }
    } else {
      positionals.push(token);
    }
  }
  return { cmd, flags, positionals };
}

function flagPath(flags, name, fallback) {
  return path.resolve(flags[name] || fallback);
}

async function readState(file) {
  try {
    return JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return {};
    throw error;
  }
}

async function writeSlackDraft(outbox, draft) {
  await mkdir(outbox, { recursive: true });
  const channel = String(draft.channel).replace(/[^A-Za-z0-9]/g, "");
  const ts = String(draft.ts).replace(/[^0-9.]/g, "");
  const file = path.join(outbox, `slack-${channel}-${ts}.md`);
  await writeFile(file, draft.markdown, "utf8");
  return file;
}

async function writeState(file, state) {
  await mkdir(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  await writeFile(tmp, JSON.stringify(state, null, 2), "utf8");
  await rename(tmp, file);
}

async function runIncident(incident, flags, deliverTargets) {
  const config = await loadJson(flagPath(flags, "config", "config/clusters.json"));
  const report = await triage(incident, {
    config,
    noLlm: Boolean(flags["no-llm"]),
    probeRegistry: Boolean(flags["probe-registry"]) || incident.playbook === "strimzi-health",
    now: flags.now ? new Date(flags.now) : new Date(),
  });
  const results = await deliver(report, {
    targets: deliverTargets,
    outbox: flagPath(flags, "outbox", "outbox"),
  });
  process.stdout.write(`${report.markdown}\n`);
  for (const result of results) {
    const where = result.file ? ` ${result.file}` : "";
    const why = result.reason ? ` (${result.reason})` : "";
    process.stderr.write(`${result.target}: ${result.status}${where}${why}\n`);
  }
  return report;
}

async function main() {
  const { cmd, flags, positionals } = parseArgs(process.argv.slice(2));
  if (!cmd || cmd === "help" || flags.help) {
    process.stdout.write(`kafka-sre — local read-only Strimzi on-call loop

  triage --file incidents/example-lag.json [--config config/clusters.example.json] [--no-llm]
  health --cluster demo [--config config/clusters.json] [--deliver local]
  tick [--schedules config/schedules.json] [--state .state/schedules.json]
  clusters --config config/clusters.example.json
  slack [--config config/clusters.json] [--state .state/slack.json] [--no-llm] [--watch]
  gate [--config config/clusters.json] -- kubectl get kafka -n kafka

Each environment has trust read-only, ask, or allow-all. Times in reports are
Europe/Warsaw with a numeric offset. Slack, Teams, and email stay off unless
the schedule lists them and the matching environment variable is set.
The slack command reads DMs and @mentions only when SLACK_TOKEN is set, and
it writes drafts locally.
Real routes stay in config/clusters.json and config/schedules.json.
`);
    return;
  }

  if (cmd === "gate") {
    const command = positionals.join(" ");
    const decision = flags.config
      ? enforceShell(command, listEnvironments(await loadJson(flagPath(flags, "config", "config/clusters.json"))))
      : classifyShell(command);
    process.stdout.write(`${decision.kind}: ${decision.reason}\n`);
    process.exitCode = decision.allow ? 0 : 1;
    return;
  }

  if (cmd === "clusters" || cmd === "environments") {
    const config = await loadJson(flagPath(flags, "config", "config/clusters.example.json"));
    for (const environment of listEnvironments(config)) {
      const kafka = environment.kafka || "-";
      process.stdout.write(`${environment.name}\t${environment.trust}\t${environment.kubeContext}\t${environment.namespace}\t${kafka}\n`);
    }
    return;
  }

  if (cmd === "slack") {
    const token = process.env.SLACK_TOKEN;
    if (!token) throw new Error("SLACK_TOKEN is unset. Slack listen stays off.");
    const interval = Number(flags.interval || 60);
    if (!Number.isFinite(interval) || interval < 15) {
      throw new Error("Slack poll interval must be at least 15 seconds.");
    }
    const config = await loadJson(flagPath(flags, "config", "config/clusters.json"));
    const stateFile = flagPath(flags, "state", ".state/slack.json");
    const outbox = flagPath(flags, "outbox", "outbox");
    const once = async () => {
      const result = await pollSlack({
        token,
        config,
        state: await readState(stateFile),
        noLlm: Boolean(flags["no-llm"]),
        now: flags.now ? new Date(flags.now) : new Date(),
        writeDraft: (draft) => writeSlackDraft(outbox, draft),
      });
      await writeState(stateFile, result.state);
      for (const draft of result.drafts) process.stderr.write(`slack: drafted ${draft.file}\n`);
      if (result.drafts.length === 0) {
        const count = Object.keys(result.state.cursors ?? {}).length;
        process.stderr.write(`slack: marked ${count} conversation(s), drafted 0\n`);
      }
      if (result.error) throw new Error(result.error);
    };
    if (flags.watch) {
      for (;;) {
        try {
          await once();
        } catch (error) {
          process.stderr.write(`${error.message}\n`);
        }
        await new Promise((resolve) => setTimeout(resolve, interval * 1000));
      }
    }
    await once();
    return;
  }

  if (cmd === "triage") {
    const file = flags.file;
    if (!file) throw new Error("triage needs --file.");
    const incident = await loadJson(path.resolve(file));
    const targets = String(flags.deliver || incident.deliver || "local").split(",").filter(Boolean);
    await runIncident(incident, flags, targets);
    return;
  }

  if (cmd === "health") {
    if (!flags.cluster) throw new Error("health needs --cluster.");
    const targets = String(flags.deliver || "local").split(",").filter(Boolean);
    await runIncident({
      source: "schedule",
      cluster: flags.cluster,
      text: "Scheduled Strimzi health check.",
      playbook: "strimzi-health",
    }, { ...flags, "probe-registry": true }, targets);
    return;
  }

  if (cmd === "tick") {
    const schedules = await loadJson(flagPath(flags, "schedules", "config/schedules.json"));
    const stateFile = flagPath(flags, "state", ".state/schedules.json");
    const state = await readState(stateFile);
    const now = flags.now ? new Date(flags.now) : new Date();
    const { state: next, results } = await runDue({
      schedules: schedules.schedules ?? [],
      state,
      now,
      run: async (schedule) => {
        const report = await runIncident({
          source: "schedule",
          cluster: schedule.cluster,
          text: schedule.text || `Scheduled ${schedule.playbook || "strimzi-health"} check.`,
          playbook: schedule.playbook || "strimzi-health",
        }, { ...flags, "probe-registry": true, now: now.toISOString() }, schedule.deliver || ["local"]);
        if (report.clusterRead === "unread") {
          throw new Error(report.gaps[0] || `${schedule.cluster} was not read.`);
        }
        return report;
      },
    });
    if (results.length === 0) {
      process.stderr.write("No schedule was due.\n");
      return;
    }
    await writeState(stateFile, next);
    const failed = results.filter((item) => !item.ok);
    for (const item of failed) process.stderr.write(`${item.id}: ${item.error}\n`);
    process.stderr.write(`Ran ${results.length - failed.length} of ${results.length} due schedule(s).\n`);
    if (failed.length > 0) process.exitCode = 1;
    return;
  }

  throw new Error(`Unknown command "${cmd}". Try kafka-sre help.`);
}

main().catch((error) => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});
