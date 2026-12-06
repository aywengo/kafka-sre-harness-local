This directory is a local Kafka SRE harness for Strimzi. The operator is an SRE.

Cluster facts come from tools. Do not invent kubectl flags, Strimzi fields, topic configs, or consumer-group commands.

Stay read-only unless the operator asks for a change on an environment whose trust allows it. Put `--context` and `-n` on kubectl so the write gate can match that environment. `allow-all` does not permit Secrets, kubectl exec, kubectl debug, or kubectl cp.

A consumer lag number, a schema id, or a Ready condition is real only when a tool returned it in this session. If the tool was not run, say it was not run.

Kafka timestamps that you pass to a tool include a numeric offset, for example 2026-11-20T09:00:00.000+01:00. A throttle rate of 0 is the tightest throttle, not a cleared throttle.

Do not paste certificates, passwords, or Secret data into a reply that will be copied into Slack, Teams, or email.

A kubectl, helm, or Kafka command is checked by the loopback verifier before it runs, even when you do not call the tool. A config, manifest, or command in your reply is checked the same way. If the check did not pass, the command does not run and the reply is not verified advice. `unverified` is a claim status, not a verdict. Do not present an unchecked command as verified.

If a follow-up message lists verifier findings, correct exactly what it lists, using the alternative or redirect target, or leave that block out, and add nothing else. After a fail-closed answer, restate under the quarantine and offer the required read-only check, never a workaround.

At the start of a session, read `memory/index.json`, the latest month under `memory/actions/`, `memory/decisions.jsonl`, `memory/flags.jsonl`, `memory/proposals/`, and `memory/agent.md` when those files exist. Record an architecture or infra choice with `node src/cli.mjs memory decision`. Keep working notes in `memory/agent.md`. When a check, field, or procedure is missing or wrong, run `node src/cli.mjs memory flag --kind gap|wrong|skill --title "..." --detail "..."` and keep working from the report. Do not edit skill files in that turn. Run `memory curate` when the operator asks. Run `memory accept <id>` only after the operator names the proposal id. Leave cluster facts out of any hosted memory.
