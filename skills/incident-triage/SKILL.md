---
name: incident-triage
description: Triage a Strimzi or Kafka incident from a report, a schedule, or a chat message. Use when Slack, Teams, email, or an on-call page describes a Kafka symptom.
---

# Incident triage

1. Name the cluster and namespace from the message. If either is missing, ask once, then stop.
2. Run the `kafka-sre` report if it is already in the conversation, and treat its "Observed" section as the fact list.
3. Load `strimzi-health`. Add `consumer-lag` or `schema-change` only when the report's playbook says so.
4. Separate what a tool returned from what was not checked. The reply to the incident channel contains that split in a few lines.
5. Write the reply as four plain lines that start with a label and a colon: Observed (what a tool returned in this session), Cited (what a lookup returned, with its version, conditions and relative source), Hypothesis (anything else, unverified until a read-only collector runs), and Not checked. When a required collector or a condition of a cited record has not been observed, write `Insufficient live evidence — run <read-only check> first`, with the check named, and do not guess the missing value. That sentence is written exactly as shown, and it is the one place an em dash is allowed.
6. Do not put a remediation command in the channel until the operator asks for one. The write gate still has to allow it.

An enabled webhook can start this triage from Grafana, PagerDuty or Alertmanager. It is off until configured. In the report, What was reported is the alert's claim, and Observed is what the harness read. Provider status is not a verified recovery. Consumer lag stays unverified when offsets were not read, even if every pod is healthy. The webhook does not run a runbook and does not change the provider. See [Webhooks](../../docs/webhooks.md). A Slack alert channel can start it too, once the provider's own API confirms the alert. A notification listed by `chat-intake review` was not confirmed and is not an incident: say so, and leave it to the operator. See [Chat intake](../../docs/chat-intake.md). A separate executor can preview or replay the match, and it runs a step only when that environment turns execution on. See [Runbook execution](../../docs/runbook-executor.md).
