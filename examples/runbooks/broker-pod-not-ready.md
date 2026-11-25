# A broker pod is not ready

Applies to: `^Pod \S+ .*not ready`
Shown as: finding
Example: `Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4`

## Sign

A finding for a Strimzi pod with a container that is not ready, naming the container, the reason Kubernetes gives (`CrashLoopBackOff`, `ImagePullBackOff`, `OOMKilled`, `NotReady`) and its restart count. A broker that restarted once and is catching up also shows here for a few minutes, so look at the count and the age before acting.

## Check

Read only. Replace the uppercase words with the environment's own values.

1. Which pods, and since when. A restart count that is climbing is a crash loop. A pod that is `Pending` is not scheduled.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get pods -l strimzi.io/cluster=KAFKA -o wide
   ```

2. Why Kubernetes thinks it is not ready. The last state carries the exit code and the reason (`OOMKilled`, `Error`), and the events at the end show probe failures, scheduling problems and image pulls.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE describe pod POD
   ```

3. What the broker logged before it died. `--previous` is the container that crashed, not the one now starting.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE logs POD -c kafka --previous --tail=200
   ```

4. What else happened around it: a rolling update, a node going away, a failed mount.

   ```bash
   kubectl --context CONTEXT -n NAMESPACE get events --sort-by=.lastTimestamp
   kubectl --context CONTEXT -n NAMESPACE get pvc -l strimzi.io/cluster=KAFKA
   ```

5. Whether the other brokers are up. One broker down is degraded; two down may mean partitions below the minimum in-sync replicas.

## Decide

| What you found | What it means | What the operator changes |
| --- | --- | --- |
| `OOMKilled`, exit code 137 | The container exceeded its memory limit | Raise the broker's memory limit and heap in the Kafka resource |
| A configuration or startup error in the log, right after a change | A bad Kafka resource change is rolling out | Revert or correct the Kafka resource, and let the operator reconcile |
| `ImagePullBackOff` | The image or the registry credentials are wrong | Correct the image or the pull secret |
| `Pending`, "unschedulable" in the events | No node fits the pod's requests or its volume's zone | Add capacity, or fix the request or the volume |
| Running, not ready, the log shows log recovery or loading segments | A restarted broker is catching up | Wait. This can take a long time on large volumes. |
| A volume that is not bound or not mounted | A storage problem | Resolve it with the storage provider |

Do not delete a broker pod to make it come back. Strimzi restarts brokers in an order that protects availability, and deleting one by hand while partitions are under-replicated can take them offline.

## Change (operator only)

The harness never runs these. Ask Strimzi to roll a broker, rather than deleting it.

```bash
kubectl --context CONTEXT -n NAMESPACE annotate strimzipodset POD_SET strimzi.io/manual-rolling-update=true --overwrite
```

## Record

- A note for this environment: which broker, the reason found, what was changed and by whom, and when it recovered.
- A change to a Kafka resource limit is a decision: record it with `memory decision --topic infra`.

## Not checked

Under-replicated or offline partitions: the Ready condition and the container state are Kubernetes's view, not a partition report. Check them from a Kafka client outside the harness before restarting anything.
