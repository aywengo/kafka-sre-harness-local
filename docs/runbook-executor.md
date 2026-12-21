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

`replay` does the same offline, with a recording executor. Omit `--trust` to print the same incident at `read-only`, `ask`, and `allow-all`. Pass `--trust` to print one level. No kubectl, oc, helm, or kafka client is started.

The example execution file leaves every environment off, so every level prints `Executed: 0`.

## What each trust level does

The trust levels are the ones in [environments](how-to.md). The executor applies a stricter rule on top of the write gate. A read the gate would allow is still not run on `read-only`, and it still waits on `ask`.

- `read-only`: no step runs, including a diagnostic. The report shows the proposed runbook, the match reason, numbered manual steps, and how to verify recovery. There is no approval to give.
- `ask`: the report shows the exact target, the ordered steps, the expected effect, the risk, and the recovery limit. Nothing runs until an authorized operator confirms the plan. A rejection, silence, or an expired approval leaves the plan for manual use and executes nothing.
- `allow-all`: an explicitly enabled, validated step that the policy gate allows can run once. A destructive action, including an offset reset, pauses for a fresh approval of that step alone.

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

`execute` is the only mode that can start a program. It still runs nothing when that environment's `enabled` is false, when trust is `read-only`, when the step is not in the registry, or when the gate answers `deny`, `block`, or `redirect`. On `ask`, pass `--approval <file.json>` for a confirmation bound to this incident. On `allow-all`, the one enabled read can run without that file. A destructive step still needs its own approval.

## Return to proposal-only

Set that environment's `enabled` back to false, or delete `config/runbook-execution.json`. A missing file is the same as every environment off. `preview` and `replay` keep working. `execute` prints the plan and starts nothing.

Trust and execution are separate. `read-only` runs nothing even when `enabled` is true. `allow-all` with `enabled` false stays proposal-only.

## A consumer lag alert

`examples/runbooks/consumer-lag.md` matches a line such as `Consumer group orders-group lag is climbing`. It is a gap: the line is a claim, not a measurement.

The report names lag trend, partition skew, rebalances, and downstream capacity. Each one is `missing` until the incident's evidence carries it. Recovery is verified only when consumer progress and application impact are both present as structured results and both say the incident is over. Pod health does not stand in for either. A string in the alert text does not either.

The lag alert alone never scales a workload and never resets offsets. The registered read is `kubectl get kafka` for the environment named by the incident, not by the alert text. Scale and a Kafka patch stay ownership redirects. An offset reset stays a separate step and runs only with a fresh approval of that step, and only when the gate asks rather than denies or redirects.

## Approvals, duplicates, and retries

An approval is bound to the incident id, the target, the runbook revision, the exact actions and arguments, the preconditions, and an expiry (`approvalTtlSeconds`, default 900). A changed target, a changed plan, or a changed argument makes it stale. A used approval is not accepted again. Decline and expiry execute nothing.

Decisions and outcomes are stored under that one incident id, in `.state/runbook-executor.json` unless `--state` names another file. A redelivery, a restart, or a second process finds the same record and does not run the step again. A failure, a timeout, or an empty result stops the run. The next attempt waits until a reconcile says whether the step was applied. The report and the remaining manual steps stay available.

`--now` fixes the clock for a rehearsal, so ownership evidence is judged at that time. Omit it for a live `execute`.
