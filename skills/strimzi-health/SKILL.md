---
name: strimzi-health
description: Read Strimzi Kafka health from Kubernetes. Use when a cluster is NotReady, a rolling update looks stuck, or the operator asks for a morning check.
---

# Strimzi health

Read the cluster. Do not annotate pods and do not delete a Kafka resource.

1. `kubectl --context <context> -n <namespace> get kafka`
2. `kubectl --context <context> -n <namespace> describe kafka <name>`
3. `kubectl --context <context> -n <namespace> get pods -l strimzi.io/kind`
4. `kubectl --context <context> -n <namespace> get events --sort-by=.lastTimestamp`

A condition or count is Observed only when one of these reads returned it in this session. A Cited record never stands in for it, a guess is a Hypothesis (unverified until a read-only collector runs), and a read that did not happen goes under Not checked as `Insufficient live evidence — run <read-only check> first`.

Report Ready conditions, pods that are not ready, and Warning events. Quote the condition message you saw. If Ready is False because of under-replicated partitions, say that the next check is the broker's own under-replicated partition count, and that this skill has not read it yet.
