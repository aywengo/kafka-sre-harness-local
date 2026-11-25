---
name: incident-triage
description: Triage a Strimzi or Kafka incident from a report, a schedule, or a chat message. Use when Slack, Teams, email, or an on-call page describes a Kafka symptom.
---

# Incident triage

1. Name the cluster and namespace from the message. If either is missing, ask once, then stop.
2. Run the `kafka-sre` report if it is already in the conversation, and treat its "What was observed" section as the fact list.
3. Load `strimzi-health`. Add `consumer-lag` or `schema-change` only when the report's playbook says so.
4. Separate what a tool returned from what was not checked. The reply to the incident channel contains that split in a few lines.
5. Do not put a remediation command in the channel until the operator asks for one. The write gate still has to allow it.
