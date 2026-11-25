---
name: loops
description: Define, change, or explain a loop in config/schedules.json, which is a scheduled check of one environment, a check that runs after another loop finds something, or an alert that fires when findings cross a threshold. Use when the operator asks to watch something on a schedule, to be told when something breaks, to add a follow-up check, or what the loops do.
---

# Loops

A loop is one entry in `config/schedules.json`: one scheduled, read-only check of one environment. Cron runs `tick` every 15 minutes, and `tick` runs the loops that are due. A loop can read less than everything (`check`), run because another loop found something (`after`), and speak up when it does (`alert`). It only reads. Nothing in a loop changes a cluster, and nothing here changes what the write gate allows.

## Steps

1. Read what exists. Run `node src/cli.mjs loops --config config/clusters.json`. It reads the files and the last-run stamps, never a cluster, and prints each loop's environment, clock, check, what sets it off, its alert, and any `PROBLEM`. Done when you can say which loops exist for the environment in question.
2. Choose from what the harness can read. Done when every wish maps to a row below, or you have said that it does not.

   | The operator wants | Use |
   | --- | --- |
   | The whole picture on a clock | `check: "health"` (the default) with `every` or `dailyAt` |
   | Connectors watched more often than the rest | `check: "connectors"`, its own `every` (the environment must list `kafkaConnect`) |
   | Pods and Warning events, broker disk space, the Schema Registry | `check: "pods"`, `"disk"`, `"registry"` |
   | A deeper look when something breaks | a loop with `after: "<health loop id>"`, the same environment, and `when`, `match`, `min`, `cooldown` |
   | A message only when something is wrong | `alert: { when, match, min, cooldown, deliver }` on the loop |
   | To hear that an environment cannot be read | `when: "unread"` on an alert or an `after` loop |

   Consumer lag, topic sizes, offsets and DLQ growth need a Kafka client, which this harness does not run. Say so, record `memory flag --kind gap --title "..." --detail "..."`, and stop. Do not approximate it with another check, and do not write a command to get it.
3. Draft the entry and show it to the operator before saving. `config/schedules.json` is their file and is not committed. Keep to these rules:
   - `id` is unique and stable. Renaming one makes a new loop that is due at once.
   - `cluster` is an environment from `config/clusters.json`. An `after` loop reads the same environment as the loop it follows, and has no `every` or `dailyAt`.
   - `every` below 15 minutes does not run more often than cron does.
   - Start an alert with `when: "new-findings"`, a `match` that narrows it, and a `cooldown` of an hour or more. An alert on every finding on every run is noise that teaches people to ignore it.
   - `deliver` takes `slack`, `teams` and `email`. The webhook has to be in the environment of whatever runs `tick`. Cron does not load `.env`, so without it the alert is still written to `outbox/` and the log says the send was skipped. Say this to the operator.
   - `"llm": true` only when they asked for the model to restate that loop's report.
4. Save, then run `loops` again. Done when it exits 0 with no `PROBLEM`. A problem names the schedule and the field to fix.
5. Do not run `tick` to try it. It reads the live cluster and sends alerts for real. To see a check's output now, run `health --cluster <name> --no-llm`.

## What a loop must not become

- No command. A schedule picks a check by name and never supplies an argv.
- No action behind a trigger or an alert. "Restart the connector when it fails" is not a loop: offer an alert to the operator and leave the change to them, through the gate.
- No new kind of check by configuration. A check that is not in the list is code in `src/checks.mjs`, `src/k8s.mjs` and `src/triage.mjs`, and a separate piece of work.

## Reading the results

The dashboard shows one card per loop. A loop that reads less than `health` shows its own last report and never stands for the environment, so a connectors loop does not replace the health picture and is not counted twice. A loop that follows another says what it waits for. A mistake in one loop is a `schedule error` on its own card and stops no other loop. What each loop saw last time, and when a follower or alert last fired, is in `.state/loops.json`. An alert is also written to `outbox/` and logged as an `alert`. Edits are picked up at the next cron firing, with no restart.
