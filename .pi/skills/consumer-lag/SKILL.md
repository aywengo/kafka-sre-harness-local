---
name: consumer-lag
description: Investigate Kafka consumer lag without resetting offsets. Use when lag, a consumer group, or a stuck consumer is reported.
---

# Consumer lag

Do not run `--reset-offsets`, `--delete`, or `--execute`.

The on-call loop in this repo does not query consumer groups. Lag is known only after a read-only describe:

`kafka-consumer-groups.sh --bootstrap-server <host:port> --describe --group <group>`

If that command is not available, say the lag number is unknown. Then use `strimzi-health` to see whether the brokers themselves are NotReady. A climbing lag report plus a NotReady broker is a broker problem until the group describe says otherwise.
