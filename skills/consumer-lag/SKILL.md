---
name: consumer-lag
description: Investigate Kafka consumer lag without resetting offsets. Use when lag, a consumer group, or a stuck consumer is reported.
---

# Consumer lag

Do not run `--reset-offsets`, `--delete`, or `--execute`.

The on-call loop in this repo does not query consumer groups. Lag is known only after a read-only describe:

`kafka-consumer-groups.sh --bootstrap-server <host:port> --describe --group <group>`

A lag number is Observed only when a tool returned it in this session. A Cited record never stands in for it, a guess is a Hypothesis (unverified until a read-only collector runs), and an unread lag goes under Not checked as `Insufficient live evidence — run <read-only check> first`.

If that command is not available, say the lag number is unknown. Then use `strimzi-health` to see whether the brokers themselves are NotReady. A climbing lag report plus a NotReady broker is a broker problem until the group describe says otherwise.

A webhook report marks consumer lag unverified when offsets were not read, even if every pod is healthy. The webhook does not run `kafka-consumer-groups.sh`.

A lag alert can match `examples/runbooks/consumer-lag.md`. Matching does not scale a workload and does not reset offsets. Execution stays off until that environment is enabled in `config/runbook-execution.json`. See [Runbook execution](../../docs/runbook-executor.md).
