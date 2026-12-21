# Runbook execution

When Grafana, PagerDuty, or Alertmanager reports an incident, the webhook receiver still writes one read-only triage. It does not run a runbook. A separate command can take that normalized incident, match a local runbook, and show what would happen next.

An alert can select a match. It cannot select a command, a trust level, or an approval. Free-form Markdown, alert text, and a model suggestion stay advisory. Only registered, typed actions can run, and only after the write gate and the rules below both allow that step.

## Preview and replay

Start here. Neither command starts a cluster program.

```bash
node src/cli.mjs runbooks preview --incident fixtures/runbook-executor/consumer-lag.json --config config/clusters.example.json --execution config/runbook-execution.example.json --now 2026-12-21T09:00:00.000Z
node src/cli.mjs runbooks replay --incident fixtures/runbook-executor/consumer-lag.json --config config/clusters.example.json --execution config/runbook-execution.example.json --now 2026-12-21T09:00:00.000Z
```

`preview` prints the matched runbook, the match reason, the target, the trust decision, the evidence that is present or missing, the numbered manual steps, and how recovery is verified. It runs nothing.

`replay` does the same offline, with a recording executor. Omit `--trust` to print the same incident at `read-only`, `ask`, and `allow-all`. Pass `--trust` to print one level. `--now` fixes the rehearsal clock. Replay does not read or write `.state/runbook-executor.json`, so a rehearsal cannot mark a live step as already run. No kubectl, oc, helm, or kafka client is started.

The example execution file leaves every environment off, so every level prints `Executed: 0`.

## What each trust level does

The trust levels are the ones in [environments](how-to.md). The executor applies a stricter rule on top of the write gate. A read the gate would allow is still not run on `read-only`, and it still waits on `ask`.

- `read-only`: no step runs, including a diagnostic. The report shows the proposed runbook, the match reason, numbered manual steps, and how to verify recovery. There is no approval to give.
- `ask`: the report shows the exact target, the ordered steps, the expected effect, the risk, and the recovery limit. Nothing runs until an authorized operator confirms the plan. A rejection, silence, or an expired approval leaves the plan for manual use and executes nothing.
- `allow-all`: an explicitly enabled, validated step that the policy gate allows can run once. A disabled step never runs. A destructive action needs an approval of the exact plan and a separate single-use approval of that step, and the offset reset stays disabled.

A block, a denial, or an ownership redirect is final. An approval does not override it. GitOps and Strimzi ownership use the same redirects as the write gate.

If the cluster, the namespace, or the runbook match is ambiguous, the report lists the candidates and stops.

## Turn execution on

Copy the example and enable one environment. The file is gitignored, the same way `config/clusters.json` is.

```bash
cp config/runbook-execution.example.json config/runbook-execution.json
```

Set `enabled` to true for that environment only:

```json
{
  "approvalTtlSeconds": 900,
  "environments": {
    "lab": { "enabled": false },
    "demo": { "enabled": true },
    "prod": { "enabled": false }
  }
}
```

Then:

```bash
node src/cli.mjs runbooks execute --incident <file.json> --config config/clusters.json --execution config/runbook-execution.json
```

`execute` is the only mode that can start a program. It reads the environment's trust from the cluster config and the clock from the machine. `--trust` and `--now` do not change either one. A read-only environment runs nothing, including when the command line asks for another trust level. It still runs nothing when that environment's `enabled` is false, when the step is disabled, or when the gate answers `deny`, `block`, or `redirect`.

The incident id and the provider status come from the webhook occurrence store (`--webhooks`, default `.state/webhooks.json`). The incident file supplies the text used to match a runbook. It does not supply the status, and its evidence flags are not measurements. A resolution recorded before approval runs nothing.

On `ask`, pass `--approval <file.json>` for a confirmation bound to this incident. On `allow-all`, the one enabled read can run without that file. A destructive step needs both that plan decision and a fresh step approval. An approval lives at most `approvalTtlSeconds` (default 900). A longer expiry is rejected.

## Return to proposal-only

Set that environment's `enabled` back to false, or delete `config/runbook-execution.json`. A missing file is the same as every environment off. `preview` and `replay` keep working. `execute` prints the plan and starts nothing.

Trust and execution are separate. `read-only` runs nothing even when `enabled` is true. `allow-all` with `enabled` false stays proposal-only.

## A consumer lag alert

`examples/runbooks/consumer-lag.md` matches a line such as `Consumer group orders-group lag is climbing`. It is a gap: the line is a claim, not a measurement.

The report names lag trend, partition skew, rebalances, and downstream capacity. Each one is `missing` until the executor has a measurement. Values copied onto the incident file do not count, and they do not verify recovery. Recovery is verified only when a measurement says consumer progress has recovered and application impact is healthy. Pod health does not stand in for either. A string in the alert text does not either.

The lag alert alone never scales a workload and never resets offsets. The registered read is `kubectl get kafka` for the environment named by the occurrence, not by the alert text. Scale and a Kafka patch stay ownership redirects. The offset reset is disabled. It has no arguments until a measurement names the group and the partitions, and an approval cannot enable it.

## Approvals, duplicates, and retries

An approval is bound to the incident id, the cluster, the namespace, the measured group and partitions, the runbook revision, the exact arguments, the preconditions, the measured evidence values, and an expiry (`approvalTtlSeconds`, default 900). A changed target, a changed plan, a changed argument, or changed evidence makes it stale. A missing field is not a decision. A used approval is not accepted again. Decline and expiry execute nothing. Before each call the executor reads the occurrence status, the ownership evidence, the environment policy, and the measured evidence again. A resolution, a read-only policy, a stale ownership record, or a changed measurement stops the run before that call.

Decisions and outcomes are stored under that one incident id, in `.state/runbook-executor.json` unless `--state` names another file. A claim file makes a second process wait instead of starting the same step. A redelivery or a restart finds the same record and does not run the step again. A failure, a timeout, or an empty result stops the run. A timeout stays uncertain: a reconcile that says the step was not applied does not start it again, because the first attempt can still finish. `--reconcile <file.json>` is `{ "known": true, "applied": true }` or `{ "known": true, "applied": false }` and is read only by `execute`. `applied: true` records the step as already done and does not call it. The report and the remaining manual steps stay available.

`--now` fixes the clock for `preview` and `replay` only. `execute` uses the machine clock.
