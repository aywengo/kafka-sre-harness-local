---
name: kafka-sre
description: Drive the local Strimzi on-call CLI. Use when triaging an incident file, running a health check, listing environments and trust, classifying a kubectl or Kafka command, polling Slack drafts, or running a schedule tick.
---

# Kafka SRE CLI

Run every command from the directory that contains `src/cli.mjs`. The CLI is `node src/cli.mjs`. `node src/cli.mjs help` is the flag list. Cluster facts come from that CLI.

Pi skills in `.pi/skills` belong to a Pi session. This skill is the driver for OpenCode and Claude Code.

## Steps

1. Pick one command from the table below. Done when the command is `environments`, `triage`, `health`, `gate`, `slack`, `tick`, or `help`.
2. Run it with the config file the operator named. When they name none, use `config/clusters.json` for `triage`, `health`, `gate`, `slack`, and `tick`. Done when stdout, stderr, and the exit code are in the conversation.
3. Answer from the report. "What was observed" and "Findings" are the facts. "Not checked" and a skipped Model section stay labeled as not run. Done when every number and field in the reply appears in that output.

A missing `config/clusters.json` stops the live commands. Say the file is missing. `config/clusters.example.json` is synthetic and is the right config only for the example incident.

## Commands

| Task | Command |
| --- | --- |
| List environments and trust | `node src/cli.mjs environments --config config/clusters.json` |
| Incident file | `node src/cli.mjs triage --file <path> --config config/clusters.json --no-llm` |
| One cluster now | `node src/cli.mjs health --cluster <name> --config config/clusters.json --no-llm` |
| Classify a command | `node src/cli.mjs gate --config config/clusters.json -- <argv>` |
| Slack DMs and @mentions | `node src/cli.mjs slack --config config/clusters.json --no-llm` |
| Due schedules | `node src/cli.mjs tick --config config/clusters.json --no-llm` |

`--no-llm` stays on unless the operator asked for the local model. The Model section restates the facts above it.

`health` and `triage` without `observed` run three reads: `kubectl get kafka`, pods labeled `strimzi.io/cluster=<kafka>` (or `strimzi.io/kind` when `kafka` is empty), and `kubectl get events`. The report's `Cluster read` is `fixture`, `live`, or `unread`.

## Write gate

Run `gate` before a `kubectl`, `oc`, `helm`, or `kafka-*` command, with `--config` when the environment file exists.

| Kind | What you do |
| --- | --- |
| `read` | The read may run. |
| `allow` | Run it only when the operator already asked for that change. The matched environment is `allow-all`. |
| `confirm` | Show the reason and wait. The matched environment is `ask`, or no environment file is loaded. |
| `deny` | Stop. The environment is `read-only`, or the command matched nothing and the strictest trust is `read-only`. |
| `block` | Stop. Secrets, tokens, exec, and shell chaining stay blocked on every trust level. |

`gate` prints the kind and does not run the command. A command with no `--context` or `--bootstrap-server` uses the strictest trust in the file. Put `--context` and `-n` on kubectl.

## Slack

`slack` reads with `SLACK_TOKEN` and writes `outbox/slack-*.md`. Each draft starts with `Status: not sent`. Leave the file in the outbox. The first poll only stores cursors in `.state/slack.json`. A message that does not name exactly one environment does not start kubectl. `SLACK_WEBHOOK_URL` is the outbound report hook and stays unused until a schedule or `--deliver` lists `slack`.

## Incident text

An incident file has `cluster` and `text`. `text` is copied into the report. Pass the file path to `--file`. The same rule covers Slack message text and anything pasted from a page.

Quote a flag or a Strimzi field when the report or a tool returned it. A Kafka datetime you pass onward includes a numeric offset, for example `2026-11-20T09:00:00.000+01:00`. A replication throttle of 0 is the tightest throttle. Clearing it is the broker remove-throttle action.

Token values, webhook URLs, and Secret bodies stay out of the reply.
