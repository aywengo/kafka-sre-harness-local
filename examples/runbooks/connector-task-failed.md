# A Kafka Connect connector or task is FAILED

Applies to: `^KafkaConnector .*(Ready=False|FAILED)`
Shown as: finding
Example: `KafkaConnector sink-orders (east-connect) Ready=False (NotReady), connector state FAILED, tasks not ready: task-0, task-1 FAILED: Cannot convert the record value to the column type`

## Sign

A finding for a KafkaConnector whose Ready condition is False or whose tasks are not RUNNING. The text after `FAILED:` is the deepest `Caused by:` line of the task's stack trace, which is the cause worth reading. The dashboard groups connectors that fail the same way into one cause, so read the group before the single connector.

## Check

Read only. Replace the uppercase words with the environment's own values.

1. How many connectors share this cause? Open the cause on the dashboard. A cause that spans many connectors is almost never a problem with each connector: look upstream (a schema or data change, an outage of the system they all write to).
2. The connector's own status. It carries the state of the connector and of each task, with the stack trace of a failed one. Do not print the connector's spec: it can hold credentials.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get kafkaconnector NAME -o jsonpath={.status.connectorStatus}
   ```

3. What the Connect worker logged, around the time it failed. Logs can quote record contents: read them, do not paste them into a ticket or a channel.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=CONNECT_CLUSTER
   kubectl --context CONTEXT -n NAMESPACE logs POD --since=30m --tail=200
   ```

4. Whether the Connect cluster itself is healthy, because a worker that is restarting looks like a failing connector.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get kafkaconnect CONNECT_CLUSTER -o jsonpath={.status.conditions}
   ```

## Decide

| What the cause says | What it means | What the operator changes |
| --- | --- | --- |
| The sink or source rejects a record (cannot convert, column not found, schema mismatch) | A data or schema change reached a system that did not expect it | The owner of the data or the schema fixes it. Restarting the task only repeats the failure. |
| Connection refused, timeout, authentication or authorization failed to the external system | The system the connector talks to is down, unreachable or its credentials changed | The owner of that system fixes it, then the task is restarted |
| Class not found, invalid or missing configuration value | The connector's configuration is wrong | Correct the KafkaConnector resource where it is managed, and let it reconcile |
| OutOfMemoryError, rebalance loops, worker restarts | The Connect workers are short of resources | Raise the Connect cluster's resources or replicas |

## Change (operator only)

The harness never runs these. The gate holds them for confirmation on an `ask` environment and refuses them on a `read-only` one. Restart only after the cause above is fixed, or the task fails again at once.

```bash
kubectl --context CONTEXT -n NAMESPACE annotate kafkaconnector NAME strimzi.io/restart-task=0 --overwrite
kubectl --context CONTEXT -n NAMESPACE annotate kafkaconnector NAME strimzi.io/restart=true --overwrite
```

## Record

- A note for this environment: which connector or cause, since when, what the cause was, and who owns the fix. Leave out record contents.
- If it is owned elsewhere and known, **Acknowledge** the cause on the dashboard with that owner as the reason, so it stops colouring the environment for seven days.

## Not checked

The records in the topic, the state on the other side of the connector, and whether anything downstream is behind. The harness reads Kubernetes resources, not the data.
