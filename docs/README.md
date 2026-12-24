# Docs

Operator notes for the local Strimzi on-call loop. Real cluster names, kube contexts, schedules, and channel routes stay in gitignored files.

- [Quick start](quick-start.md) — the example incident, then the dashboard and Pi web.
- [How-to](how-to.md) — environments and trust, cron, channels, the local dashboard, Pi, and the OpenCode / Claude Code skill.
- [Pi](pi.md) — what Pi is for here, the terminal and web UI, the Pi button, and how to configure Pi's models and the harness's models.
- [Triage and incidents](incidents.md) — how the harness helps from the first warning to the lesson, what it leaves to you, and what it does not do yet.
- [Webhooks](webhooks.md) — opt-in Grafana, PagerDuty and Alertmanager intake. Off unless configured. One local read-only report, with no change to the cluster or the provider.
- [Chat intake](chat-intake.md): opt-in Slack alert channel over outbound connections. Off unless configured. An alert is confirmed at its provider before the same read-only triage. Live delivery is not verified yet.
- [The journal](journal.md) — a file for each day, for each environment and for all of them: what came up, what cleared, what was acknowledged and noted, and a timeline across those records.
- [Runbooks](runbooks.md) — what a runbook is here, its format, how to find one for a finding, and the five that ship as examples.
- [Runbook execution](runbook-executor.md) — opt-in execution of a matched runbook from a normalized incident. Off unless that environment enables it. An alert does not grant permission.
- [oMLX](omlx.md) — run Pi and the CLI summarizer on a local MLX server.
- [DGX Spark](dgx-spark.md) — run the CLI and dashboard summarizer on a DGX Spark NVFP4 server over an SSH loopback tunnel (summarizer only; Pi tool-calling awaits M10).
- [FAQ](faq.md) — schedules that stay due, skipped webhooks, playbooks, and the write gate.
- [Architecture](architecture.md) — the Pi session, the CLI, and where facts are allowed to go.
- [Memory architecture](memory-architecture.md): local operational memory, decision logs, linked action journals, daily summaries, and the `v0.2.0` design (`#20`).
- [Drift check](drift.md) — how the write gate is checked against the shared safety ontology, how to run it, and what a green run does not prove.
- [Verifier](verifier.md) — the loopback check Pi and Claude Code run on commands, manifests, and config before execution and before a reply counts as advice.
- [OpenCode](opencode.md) — the launcher that starts OpenCode only on read-only environments, the shims in front of kubectl, helm and the Kafka tools, and what stays uncovered.
- [Audit log](audit.md): the local, append-only record of every gate and verifier decision, what a line holds, what it never holds, and which decision points write it.
- [GitOps proposals](gitops.md): `propose`, which checks a Strimzi or Argo CD manifest with the verifier and prints it with a diff for a pull request, the decision order, what a person can approve, and its limits.
- [Safety eval](safety-eval.md) — the fixed list of unsafe and invented inputs the test job runs, how to run it alone, and what a green run does not prove.
- [AgentEvals replay scoring](agentevals-replay.md) — opt-in offline scoring of synthetic replay traces. Scores grant no authority.
- [Sandbox](sandbox.md) — an ephemeral workdir with delivery off and read-only trust, inside Seatbelt, bwrap, docker, or podman.
