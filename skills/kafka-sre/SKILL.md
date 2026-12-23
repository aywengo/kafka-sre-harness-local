---
name: kafka-sre
description: Drive the local Strimzi on-call CLI. Use when triaging an incident file, running a health check, listing environments and trust, classifying a kubectl or Kafka command, polling Slack drafts, running a schedule tick, reading harness memory, flagging knowledge gaps, curating skill proposals, or opening the local dashboard.
---

# Kafka SRE CLI

Run every command from the directory that contains `src/cli.mjs`. The CLI is `node src/cli.mjs`. `node src/cli.mjs help` is the flag list. Cluster facts come from that CLI.

The skills in this folder are shared: Pi, Claude Code and OpenCode load the same files (`.pi/skills` and `.claude/skills` are links to `skills/`). This one is the driver for the CLI; the others are procedures to follow with it. To define or explain a scheduled check, a follow-up check or an alert, load `loops`. To record, read or curate what the harness remembers, load `knowledge-base`. For what to do about a finding, load `runbooks`. For a change to a Strimzi or Argo CD manifest on a GitOps-managed environment, where the gate answers `redirect`, load `gitops-remediation`.

## Memory

Read it before answering. The session read is the brief. Memory is historical context. It is never Observed live state and it never overrides Cited pinned docs or ontology. A recalled cluster fact carries `[Memory, date, env]` and stays a Hypothesis until a live read-only check. Until that check has run, answer `Insufficient live evidence — run <read-only check> first`.

```bash
node src/cli.mjs memory brief --env <env>
node src/cli.mjs memory brief --all-envs
node src/cli.mjs memory --limit 10
```

`--all-envs` is for when no target environment is chosen yet. `memory --limit 10` still prints the raw stores.

`memory/` is gitignored. `memory/index.json` names the stores. The shape is in `examples/memory/`.

| Store | Path | What it holds |
| --- | --- | --- |
| Actions | `memory/actions/<YYYY-MM>/log.jsonl`, listed by `memory/actions/index.json` | What the CLI did. A month folder holds that month's log. triage, health, tick, gate, and slack append a line. |
| Decisions | `memory/decisions.jsonl` | An operational choice (architecture, infra, operations, incident, slo-exception, or security), recorded after the operator confirms it. |
| Flags | `memory/flags.jsonl` | Missing or wrong knowledge (`gap`, `wrong`) and skill ideas (`skill`). |
| Proposals | `memory/proposals/<id>.md` | Curated skill drafts. Accept only after the operator names the id. |
| Agent | `memory/agent.md` | How this agent should work next time. Preferences and lessons. |

The month id is UTC, the same month as the `at` field. `memory show` reads the newest month and walks backward only when the limit asks for more.

```bash
node src/cli.mjs memory decision --topic infra --title "..." --decision "..." --because "..." --environment prod
node src/cli.mjs memory decisions --env prod
node src/cli.mjs memory incident record --id inc_demo.01 --env prod --root-cause "Broker disk filled."
node src/cli.mjs memory incidents --env prod
node src/cli.mjs memory supersede DEC-2026-001 --decision "..." --because "..."
node src/cli.mjs memory agent --add "Paste Findings. Leave the Model section in the outbox."
node src/cli.mjs memory agent --add "vt02-a is owned by team A." --environment stg   # a note for one environment
node src/cli.mjs memory agent --add "Owned by team A." --environment stg --days 3      # a note that holds for three days
node src/cli.mjs memory notes                                                        # the open notes, with ids; see docs/how-to.md, A note's life
node src/cli.mjs memory flag --kind gap --title "..." --detail "..."
node src/cli.mjs memory curate --no-llm
node src/cli.mjs memory accept <id>
node src/cli.mjs memory dismiss <id>
```

When a check, field, or procedure is missing or wrong, record `memory flag` and keep working from the report. Do not edit skill files in that turn. Propose a new skill with `--kind skill`. Run `memory curate` when the operator asks. Run `memory accept` only after the operator names the proposal id. A proposal marked `Status: DRAFT` has placeholder steps and is refused: it needs real steps and a description that says when to use the skill first. `memory dismiss <id>` closes a flag or proposal without making a skill. Accept creates a new directory under `skills/` and never overwrites `kafka-sre`, `strimzi-health`, `consumer-lag`, `schema-change`, `incident-triage`, `loops`, `knowledge-base`, `runbooks`, `no-ai-slop`, `verifier`, or `gitops-remediation`.

Cluster names, decisions, and working notes stay in this directory. Leave them out of any hosted or home-directory agent memory. The CLI scrubs tokens, PEM bodies, and webhook URLs before it writes.

## Steps

1. Read memory with `memory brief --env <env>` (or `--all-envs` when no environment is chosen yet). Done when the brief is in context, or it says there is nothing to brief.
2. Pick one command from the table below. Done when the command is `environments`, `triage`, `health`, `diagnose`, `gate`, `propose`, `slack`, `webhooks`, `chat-intake`, `tick`, `memory`, `dashboard`, or `help`.
3. Run it with the config file the operator named. When they name none, use `config/clusters.json` for `triage`, `health`, `diagnose`, `gate`, `slack`, `tick`, and `dashboard`. Done when stdout, stderr, and the exit code are in the conversation.
4. Answer from the report. "Observed" and "Findings" are the facts. "Cited" holds what a knowledge-base lookup returned, with its version, conditions and relative source, and it is never Observed. "Hypothesis" is unverified until a read-only collector runs, and it carries the line `Insufficient live evidence — run <read-only check> first` for each required check that was not observed. "Not checked" and a skipped Model section stay labeled as not run. Done when every number and field in the reply appears in that output. Write it in plain, friendly prose, following the `no-ai-slop` skill.

A missing `config/clusters.json` stops the live commands. Say the file is missing. `config/clusters.example.json` is synthetic and is the right config only for the example incident.

## Commands

| Task | Command |
| --- | --- |
| List environments and trust | `node src/cli.mjs environments --config config/clusters.json` |
| Incident file | `node src/cli.mjs triage --file <path> --config config/clusters.json --no-llm` |
| One cluster now | `node src/cli.mjs health --cluster <name> --config config/clusters.json --no-llm` |
| Open a tunnel to a cluster | `node src/cli.mjs connect --cluster <name> --config config/clusters.json` |
| Classify a command | `node src/cli.mjs gate --config config/clusters.json -- <argv>` |
| Propose a manifest change as a pull request | `node src/cli.mjs propose --cluster <name> --file <proposed.yaml> [--base <current.yaml>] [--path <path in the GitOps repository>] --config config/clusters.json` (checks the file with the verifier and prints a diff; applies and pushes nothing; read the first line for the word; see the `gitops-remediation` skill) |
| Slack DMs and @mentions | `node src/cli.mjs slack --config config/clusters.json --no-llm` |
| Webhook intake | `node src/cli.mjs webhooks serve --config config/webhooks.json` (off until enabled; lookup and a test delivery are in [Webhooks](../../docs/webhooks.md)) |
| Slack alert channel | `node src/cli.mjs chat-intake listen` (off until enabled), and `node src/cli.mjs chat-intake review` for what was not confirmed. See [Chat intake](../../docs/chat-intake.md) |
| Due schedules | `node src/cli.mjs tick --config config/clusters.json --no-llm` (a loop calls the model only with `"llm": true`; `--no-llm` overrides that). A loop may name a `check`, run `after` another loop, or `alert`: see docs/how-to.md |
| Find the runbook for a finding | `node src/cli.mjs runbooks --match "<finding line>"` (lists them all without `--match`; exits 1 when none matches or one is malformed) |
| Preview or replay a matched runbook | `node src/cli.mjs runbooks preview --incident <file.json>` and `node src/cli.mjs runbooks replay --incident <file.json>` (offline; `execute` runs a step only when that environment is enabled in `config/runbook-execution.json`; see [Runbook execution](../../docs/runbook-executor.md)) |
| Run the first reads for a finding or a symptom | `node src/cli.mjs diagnose --cluster <name> --config config/clusters.json --finding "<finding line>"` (or `--symptom <ksre:symptom/...>`, `--runbook <name>`, `--plan <file.json>`: exactly one; with `--symptom`, `--group <id>`, `--topic <name>`, `--broker-id <n>` and `--subject <subject>` name what a collector reads; add `--dry-run` to see the plan and run nothing, and `--json` for one object; read-only, no model; exits 1 when there is no plan or the chain did not complete) |
| List and check the loops | `node src/cli.mjs loops --config config/clusters.json` (reads files only, no cluster; exits 1 on a problem) |
| Recent memory | `node src/cli.mjs memory --limit 10` |
| Token-budgeted memory brief | `node src/cli.mjs memory brief --env <env> [--max-tokens 800] [--all-envs] [--unframed] [--json]` |
| Lexical memory recall | `node src/cli.mjs memory recall --env <env> "<query>" [--type incident,decision,note,ack,action,journal] [--since 90d] [--limit 10] [--all-envs] [--unframed] [--json]` (historical; a hit is `[Memory, YYYY-MM-DD, env, type, path]`, not Observed) |
| Rebuild the recall index | `node src/cli.mjs memory reindex` |
| Consolidate one environment's memory offline | `node src/cli.mjs memory dream --env <env> --no-llm` (archives cold records, writes a cited digest, stages the rest for review; reads no cluster; the digest is historical context, not Observed) |
| Review what a dream staged | `node src/cli.mjs memory dream review [--env <env>]`, then `node src/cli.mjs memory dream apply <id>` or `node src/cli.mjs memory dream dismiss <id>` (only a person applies; a quarantined item cannot be applied) |
| Archive cold memory only | `node src/cli.mjs memory dream archive [--older-than-days 90]` |
| Record a confirmed incident episode | `node src/cli.mjs memory incident record --id <inc_id> --env <env> --root-cause "..."` (historical context; triage may show matches under Past incidents, which is not Observed) |
| List incident episodes | `node src/cli.mjs memory incidents [--env <env>]` |
| Flag a knowledge gap | `node src/cli.mjs memory flag --kind gap\|wrong\|skill --title "..." --detail "..."` |
| Curate open flags | `node src/cli.mjs memory curate --no-llm` |
| Accept a skill proposal | `node src/cli.mjs memory accept <id>` |
| Dismiss a flag or proposal | `node src/cli.mjs memory dismiss <id>` |
| Local dashboard | `node src/cli.mjs dashboard` |
| Journal timeline | `node src/cli.mjs journal timeline --incident <id>` or `--since 6h` (also `24h`, `7d`, or an ISO timestamp), with optional `--env`, `--until`, `--out`, and `--json`. Historical records only. It does not read a cluster or call a model. |

`triage` and `health` take `--cite`, which asks the loopback verifier for cited records (`lookup_kb`, and with an incident `symptom` id also `plan_diagnostics` and `lookup_fact_frames`). Without it the verifier is not called and the Cited section says so. The records can quote the operator's own runbooks, so `--cite` is refused together with any delivery other than `local`, whether from `--deliver` or from the incident's `deliver`. `tick` and `slack` do not take `--cite` and ignore it. A precondition a lookup names is reported as not observed unless its collector was read. A live pod read that answered (`harness:collector/pods`) counts as `ksre:collector/inspect-broker-health`. The other reads of `triage` and `health` (the Kafka resource, events, Connect, disk, the registry) count as no ontology collector, and a fixture incident reads none. `--diagnose-file <file.json>` takes the output of `diagnose --symptom ... --json` for the same environment and namespace: the collectors whose step exited 0 in that file count as observed too. The file's own `observedCollectors` list is not trusted, a `--dry-run` preview or a file for another environment is refused before anything is read, and the flag needs `--cite`.

`diagnose` runs one read-only chain and prints its receipts. What it prints under Observed is Observed for this session. With `--symptom` it has a read for all nine collectors of the pinned ontology: eight `kubectl get` reads and one Schema Registry `GET`, with no `kubectl exec` and no Secret. `--group <id>`, `--topic <name>`, `--broker-id <n>` and `--subject <subject>` say what a collector reads. Pass one only when the operator or the report names the value, and never make one up: a collector that needs `--group` or `--subject` and did not get it is listed under `skipped` as `missing-parameter` and runs nothing. `--json` lists as `observedCollectors` the ones that ran, exited 0 and returned their own telemetry for this environment. A read that answered with less (CPU use and no CFS throttling counter, a compatibility level with no registered schema version) is not in that list. Every collector that is skipped, unmapped or not in that list comes back as `Insufficient live evidence — run <read-only check> first`: repeat that line and do not guess the value. A chain that stops early (`guard-miss`, `failure`, `safety-abort`, `verifier-abort`) leaves the rest under Not checked. Do not look for another way to run a step the gate or the verifier refused. See [The diagnose command](../../docs/pi.md#the-diagnose-command).

`--no-llm` stays on unless the operator asked for the local model. With a model, `triage`, `health`, `tick` and `slack` take `--max-retries <0|1|2>` (default 1): how many times a verifier `repair` on the model's answer goes back to the model. The Model section restates the facts above it.

## Dashboard

`dashboard` listens on `http://127.0.0.1:4173/` only. Open that page for harness health, local models, environment loop results, open Jiras, knowledge flags and proposals, and Slack drafts waiting for review. Leave drafts unsent until the operator marks them reviewed on the page. Accept proposals from the CLI.

## Jira credentials

The open-Jiras panel needs `JIRA_BASE_URL`, `JIRA_EMAIL`, and `JIRA_API_TOKEN` in the shell that starts the dashboard. Create an API token at Atlassian account security settings, then export those three variables. Check only whether they are set. Do not print the token. Do not read Chrome's cache, cookies, profile, or Keychain. A browser session cookie is not the API token this panel uses. Optional `JIRA_JQL` overrides the default assignee filter.

`health` and `triage` without `observed` run three reads: `kubectl get kafka`, pods labeled `strimzi.io/cluster=<kafka>` (or `strimzi.io/kind` when `kafka` is empty), and `kubectl get events`. The report's `Cluster read` is `fixture`, `live`, or `unread`.

## Write gate

Run `gate` before a `kubectl`, `oc`, `helm`, or `kafka-*` command, with `--config` when the environment file exists.

| Action | What you do |
| --- | --- |
| `allow` | Run it. A read, or a write on an `allow-all` environment. Run a change only when the operator already asked for it. |
| `ask` | Show the reason and wait. Run it only when the operator approves that exact command. The environment is `ask`, or the call is destructive on an `allow-all` environment. |
| `deny` | Stop. The environment is `read-only`, or its ownership evidence is missing or stale (or no environment file is loaded). Tell the operator to record or renew the `ownership` block. |
| `redirect` | Stop. Someone else owns the resource. Say where the change belongs, as the reason names it. |
| `block` | Stop. Secrets, credentials, exec, and shell chaining stay blocked on every trust level. |

Pi and Claude Code also run every command through this same policy before it executes, and refuse what it refuses. Do not try to get around a refusal. Under any other harness, `gate` first is the only check, so never skip it.

On Pi and Claude Code, a `kubectl`, `oc`, `helm`, or `kafka-*` command that the write gate allows or asks about is also sent to the verifier on `127.0.0.1` before it runs. The same check covers a config snippet, a manifest, or a command in the reply. `unverified` is a claim status, not a verdict. A command the verifier did not pass does not run, and it is not verified advice. Load `verifier` for the tools and the failure modes. OpenCode has no hook and no reply check. Started with `node scripts/opencode-safe.mjs`, its `kubectl`, `oc`, `helm` and `kafka-*` shims run the gate and the verifier on a command found through PATH, and nothing covers a command by path or a suggestion in chat. `node src/cli.mjs gate` does not run the check either: it only prints the write-gate action.

`gate` prints the action and the reason and does not run the command. It exits 0 only for `allow`. A command with no `--context` or `--bootstrap-server` uses the strictest trust and the worst ownership evidence in the file. Put `--context` and `-n` on kubectl. Pass the command as separate words after `--`, so quoted arguments such as `-o jsonpath='{.items[*].metadata.name}'` keep their boundaries.

## Slack

`slack` reads from the source in `config/slack.json` (the Slack API with `SLACK_TOKEN`, or a command the operator configures) and writes `outbox/slack-*.md`. Each draft starts with `Status: not sent`. Leave the file in the outbox. The first poll only stores cursors in `.state/slack.json`. A message that does not name exactly one environment does not start kubectl. `SLACK_WEBHOOK_URL` is the outbound report hook and stays unused until a schedule or `--deliver` lists `slack`.

## Incident text

An incident file has `cluster` and `text`. `text` is copied into the report. Pass the file path to `--file`. The same rule covers Slack message text and anything pasted from a page.

Quote a flag or a Strimzi field when the report or a tool returned it. A Kafka datetime you pass onward includes a numeric offset, for example `2026-11-20T09:00:00.000+01:00`. A replication throttle of 0 is the tightest throttle. Clearing it is the broker remove-throttle action.

Token values, webhook URLs, and Secret bodies stay out of the reply.
