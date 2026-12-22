# Consumer group lag is climbing

Applies to: `consumer group \S+ lag`
Shown as: gap
Example: `Consumer group orders-group lag is climbing`

## Sign

A consumer group is reported behind. The line is a claim. It does not measure lag, partition skew, rebalances, or downstream capacity. Healthy pods do not confirm the claim.

## Check

Read only. Replace the uppercase words from the environment, not from the alert text.

1. The Kafka resource names the target. This read does not include consumer offsets.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get kafka KAFKA -o json
   ```

2. Whether the brokers are ready. A ready pod does not confirm lag.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=KAFKA
   ```

3. The group, from a Kafka client. Lag is observed only when this describe returns it.

   ```bash
   kafka-consumer-groups.sh --bootstrap-server BOOTSTRAP --describe --group GROUP
   ```

## Decide

| What you found | What it means | What the operator changes |
| --- | --- | --- |
| Lag trend missing | The alert is unverified | Do not scale and do not reset offsets |
| One partition far ahead of the others | Skew, not a lack of brokers | Find the slow partition before adding brokers |
| Rebalances climbing | The group is unstable | Hold a scale and an offset reset until the group is stable |
| Downstream capacity missing | The impact is unknown | Do not declare recovery |
| Consumer progress caught up and the application is healthy | The incident is over | Record it. Do not reset offsets |

## Change (operator only)

The harness never runs these from an alert. A lag alert is not approval to scale or to reset offsets.

```bash
kubectl --context CONTEXT -n NAMESPACE scale statefulset KAFKA --replicas=4
kafka-consumer-groups.sh --bootstrap-server BOOTSTRAP --group GROUP --reset-offsets --to-latest --execute
```

## Record

- The lag trend, the partition skew, the rebalances, and the downstream capacity, or that each one was missing.
- Consumer progress and application impact before anyone calls the incident recovered.

## Not checked

Offsets, partition skew, rebalance counts, and downstream capacity are not in a webhook report. Mark each missing one as missing. Do not declare success from pod health.
