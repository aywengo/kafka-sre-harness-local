# A broker's disk is low, or will be soon

Applies to: `^Disk .*(below the \d+% minimum|projected below the \d+% minimum)`
Shown as: finding
Example: `Disk demo-broker-1 (data-0-demo-broker-1) 18.4% free, 147.2 of 800.0 GiB, below the 20% minimum`

## Sign

A finding for a broker volume. `below the N% minimum` is low now. `projected below the N% minimum in H hours` is not low yet but is filling fast enough to cross the line within the forecast window, which is the time to act calmly rather than under pressure. The report's *Proposed actions* section, when present, lists suggestions worked out from how much room the other brokers have.

A broker whose volume fills up stops working, and can fail to start again. Treat "below the minimum" as urgent.

## Check

Read only. Replace the uppercase words with the environment's own values.

1. Which brokers, and how uneven. One broker low while the others are roomy is an imbalance. All of them low is a capacity or retention problem. The disk lines in the report give each broker's free space and growth rate.
2. How the volumes were provisioned, and whether they can grow.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get pvc -l strimzi.io/cluster=KAFKA
   kubectl --context CONTEXT -n NAMESPACE get storageclass STORAGE_CLASS -o jsonpath={.allowVolumeExpansion}
   ```

3. What retention the topics have, because what fills the disk is data kept longer than the disk can hold at the rate it arrives.

   ```bash
   kafka-topics.sh --bootstrap-server HOST:9092 --describe
   kafka-configs.sh --bootstrap-server HOST:9092 --entity-type topics --describe
   ```

4. Whether a rebalance is already running or proposed, so it is not started twice.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get kafkarebalance
   ```

5. Which topics take the space on which broker. That needs `kafka-log-dirs` from a trusted Kafka client, outside the harness.

## Decide

| What you found | What it means | What the operator changes |
| --- | --- | --- |
| One broker low, others with plenty of room | Partitions are unevenly placed | Rebalance with Cruise Control (a `KafkaRebalance`), throttled |
| Every broker low or filling | There is not enough disk for the retention and the rate | Grow the volumes, add brokers, or shorten retention on the topics that dominate |
| Growth much faster than usual, from one topic | A producer burst, a loop, or a consumer that stopped while retention is by size | Fix the producer or consumer, and set retention for that topic |
| Volumes cannot be expanded | The storage class does not allow it | Add brokers and rebalance, or migrate to a class that allows expansion |

Growing a volume is the safest step when the storage class allows it. Shortening retention deletes data and cannot be undone, so confirm with the topic's owner first.

## Change (operator only)

The harness never runs these. The gate holds them for confirmation on an `ask` environment and refuses them on a `read-only` one. Prefer changing the volume size in the Kafka resource, where it is declared, over patching the claim by hand.

```bash
kubectl --context CONTEXT -n NAMESPACE patch pvc CLAIM -p {}
kubectl --context CONTEXT -n NAMESPACE apply -f rebalance.yaml
kafka-configs.sh --bootstrap-server HOST:9092 --entity-type topics --entity-name TOPIC --alter --add-config retention.ms=86400000
```

## Record

- A note for this environment: which broker, how low, what was decided, and who owns it.
- Growing volumes, adding brokers, or changing a topic's retention is a decision: record it with `memory decision --topic infra`, with the reason.
- Consider an alert on this finding: a loop with `alert: { "when": "new-findings", "match": "^Disk", "deliver": ["slack"] }`.

## Not checked

Per-topic and per-partition sizes, and whether data is still being produced at the rate the forecast assumed. The forecast is a straight line through the recent past and does not know about a batch job that stops tonight.
