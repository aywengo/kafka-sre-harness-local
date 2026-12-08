# Kafka SRE harness

Follow AGENTS.md. For triage, health, environments, the write gate, Slack drafts, or a schedule, load `skills/kafka-sre/SKILL.md` and run `node src/cli.mjs` from this directory.

Memory is historical context. It is never Observed live state and it never overrides Cited pinned docs or ontology. A recalled cluster fact carries `[Memory, date, env]` and stays a Hypothesis until a live read-only check. Until that check has run, the reply uses `Insufficient live evidence — run <read-only check> first`. At the start of a session, run `node src/cli.mjs memory brief --env <env>`, or `--all-envs` when no target environment is chosen yet. Search older records with `node src/cli.mjs memory recall --env <env> "<query>"`. A recall hit is tagged `[Memory, YYYY-MM-DD, env, type, relative_source_path]` and is still a Hypothesis.
