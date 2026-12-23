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

`replay` does the same offline, with a recording executor. Omit `--trust` to print the same incident at `read-only`, `ask`, and `allow-all`. Pass `--trust` to print one level. `--now` fixes the rehearsal clock. Replay stays in memory unless `--state` names a file, and it never defaults to `.state/runbook-executor.json`. An explicit rehearsal file is not written, so a replay cannot record an executed step or burn an approval hash, and it cannot suppress a later `execute`. Setting `--trust` does not turn durable state on. No kubectl, oc, helm, or kafka client is started.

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

`execute` is the only mode that can start a program. It reads the environment's trust from the cluster config and the clock from the machine. `--trust` and `--now` are rejected on `execute`, each one alone as well as together, including a bare flag, an empty value, and the equals forms `--trust=allow-all` and `--now=<ISO>`. A rejected execute writes no state, audit, or outbox and starts no command. This includes `--trust allow-all` on a read-only or ask environment and any `--trust` while `KAFKA_SRE_SANDBOX=1`. A missing value for `--execution`, `--approval`, `--state`, or `--now` is an error. `--config`, `--webhooks`, `--reconcile`, `--lock`, `--outbox`, `--audit`, `--dir`, and `--examples` are also an error when the value is missing, whether the flag is last or the next token is another flag. The live default path is not used in that case. An equals form such as `--config=`, `--state=.state/runbook-executor.json`, or `--incident=file.json` is rejected on `preview`, `replay`, and `execute`, including when the same flag was already set without an equals sign. The form does not replace the earlier value, and it does not take the next word. A blank or whitespace-only value is also rejected. Those forms do not fall back to `config/clusters.json`, `.state/webhooks.json`, `config/runbook-execution.json`, `.state/runbook-executor.json`, `.state/loop.lock`, `outbox/`, or the working directory. The default cluster file is `config/clusters.json`, and an omitted `--execution` reads `config/runbook-execution.json`. A read-only environment runs nothing. It still runs nothing when that environment's `enabled` is false, when the step is disabled, when the step is lag-forbidden, or when the gate answers `deny`, `block`, or `redirect`. Before a live step is claimed, execute calls the loopback verifier on that step's command and runs it only when the check permits execution. An unreachable verifier, an HTTP 500, or a block, repair, or escalate result is recorded and runs nothing. The loop lock is taken before the claim. A busy loop runs nothing, burns no approval, and does not mark the step uncertain. After the verifier returns and the loop lock is held, execute reads the occurrence, the trust, the ownership, the kube context, the runbook check, and the approval expiry again, and runs nothing when the occurrence is no longer firing, the trust is read-only, ownership or the kube context or the runbook check has changed, or the approval has expired. Execute refuses a symlink at `.state`, at `.state/runbook-executor.json`, at an explicit `--state` file, and at any parent of that file below the workspace or the temporary directory. A symlink above the workspace, such as the operating system's temporary directory, is not a reason to refuse. The audit line under `outbox/audit/YYYY-MM.jsonl` records the verifier result and the gate ownership. The operator is `approved` only when an operator approved the step, and `not-asked` for an automatic allow-all step.

The incident id and the provider status come from the webhook occurrence store (`--webhooks`, default `.state/webhooks.json`). The incident file supplies the text used to match a runbook. It does not supply the status, and its evidence flags are not measurements. The raw incident file is screened before that occurrence is used, and a forbidden key or a prototype key fails closed. A reload that sees a different incident id fails closed. A file that only carries a status is not an occurrence. Two occurrences that share an id are not one lookup: execute uses a single receiver record, or the integration and target named by the incident when several records share that id. A notification that chat intake lists as unverified is not in that store, so it is not an occurrence. An occurrence marked conflicting is refused by `preview`, `replay` and `execute`. For that check `preview` and `replay` read the occurrence store too, and fail when `--webhooks` names a file that cannot be read. When the default store cannot be read, they print a warning on standard error that the conflict check was not done, and go on. A missing store holds no conflict. In `execute`, a conflict that appears during the run stops it with `conflicting-occurrence`. The last check before a step and the claim of that step happen under the lock of the occurrence store, `<store>.lock`, so a conflict or a resolution cannot be stored between them. The lock is free again before the command starts. When another process keeps it for 5 seconds, the run stops with `occurrence-store-busy`. It runs nothing and uses up no approval. `execute` therefore needs to write in the folder of the store. See [the start time rule](chat-intake.md#decisions). A resolution recorded before approval runs nothing. After the state lock is held, execute re-reads the occurrence, the cluster trust, the execution config, and the runbook files. A resolution, disabled execution, a read-only trust, stale ownership, or a changed runbook runs nothing.

On `ask`, pass `--approval <file.json>` whose `decision` is `confirm`. Decline, reject, deny, or a missing decision does not execute. On `allow-all`, the one enabled read can run without that file. A destructive step, including one the gate classes as destructive, needs both that plan decision and a fresh step approval. One plan confirmation covers the confirm steps of that single run. A later run that presents the same approval stops as reused. `issuedAt` has to be at or before now, the remaining window has to be positive (`issuedAt` <= now < `expiresAt`), and `expiresAt` cannot be later than now plus `approvalTtlSeconds` (default 900). A future `issuedAt`, a longer expiry, or a non-positive lifetime is rejected.

## Return to proposal-only

Set that environment's `enabled` back to false, or delete `config/runbook-execution.json`. A missing file is the same as every environment off. `preview` and `replay` keep working. `execute` prints the plan and starts nothing.

Trust and execution are separate. `read-only` runs nothing even when `enabled` is true. `allow-all` with `enabled` false stays proposal-only.

## A consumer lag alert

`examples/runbooks/consumer-lag.md` matches a line such as `Consumer group orders-group lag is climbing`. It is a gap: the line is a claim, not a measurement.

The report names lag trend, partition skew, rebalances, and downstream capacity. Each one is `missing` until the executor has a measurement. Values copied onto the incident file do not count, and they do not verify recovery. Recovery is verified only when a measurement says consumer progress has recovered and application impact is healthy. Pod health does not stand in for either. A string in the alert text does not either.

The lag alert alone never scales a workload and never resets offsets. The registered read is `kubectl get kafka` for the environment named by the occurrence, not by the alert text. Scale and a Kafka patch stay ownership redirects. The offset reset is disabled. It has no arguments until a measurement names the group and the partitions, and an approval cannot enable it.

## Approvals, duplicates, and retries

An approval is bound to the incident id, the integration, the cluster, the namespace, the measured group and partitions, the runbook revision, the exact arguments, the preconditions, the measured evidence values, and an expiry (`approvalTtlSeconds`, default 900). The claim is bound to that same integration and target. A changed target, a changed plan, a changed argument, or changed evidence makes it stale. A missing field is not a decision. A used approval is not accepted on a later run. Decline and expiry execute nothing. Before each call the executor reads the occurrence status and the environment trust under the state lock, runs the live arguments through the write gate, compares the runbook revision, and checks ownership, policy, measured evidence, and wall-clock expiry again. It checks the occurrence, the trust, the ownership, the kube context, the runbook check, and the expiry once more after the verifier and the loop lock, immediately before the claim. A resolution, a read-only policy, a stale ownership record, a changed kube context, a changed runbook check, a changed measurement, or an expired approval stops the run before that call. `awaiting-approval`, `stale-approval`, and `reused-approval` stop the rest of the run, so a step approval cannot skip plan confirmation and then run a later step.

Decisions and outcomes are stored for that incident id together with the integration, the cluster, and the namespace, in `.state/runbook-executor.json` unless `--state` names another file. A state file from an older record keys a row by incident id alone. Spent approvals and any executed, uncertain, or started step stay on that incident. The row moves only when the presented approval binds to this incident, integration, cluster, and namespace, and only when a step runs or a reconcile marks that step already applied or failed. Another integration, cluster, or namespace does not receive the row by presenting this target's approval. A read-only, proposal-only, stopped, awaiting-approval, expired, or resolved visit does not move the row and does not rewrite the file. An executed legacy step outranks an uncertain or started step, and those outrank failed. A reconcile that reports applied false keeps the legacy approvals and does not run a spent step again. When another target already has a step or an approval, the run rejects the file and runs nothing. Two targets that share an incident id do not share a step. A claim file makes a second process wait instead of starting the same step. A redelivery or a restart of the same binding finds the same record and does not run the step again. A failure, a timeout, or an empty result stops the run. A timeout stays uncertain until reconcile finishes it. `--reconcile <file.json>` is `{ "known": true, "applied": true }` or `{ "known": true, "applied": false }` and is read only by `execute`. For a step that is already uncertain or still marked started, `applied: true` records it as already done and `applied: false` records it as failed. Either result removes that binding's claim file and does not start the command. Reconciling one target does not change the other target's step or claim. Replay does not write a lock file or a claim file. `--state` is resolved, including a dangling symlink, and a path that is the live executor file is rejected and is not read. Omitting `--state` leaves an existing `.state/runbook-executor.json` untouched, so that rehearsal is not a later duplicate. The report and the remaining manual steps stay available.

`--now` fixes the clock for `preview` and `replay` only. `execute` rejects `--now` and uses the machine clock. The offset reset stays disabled. `enabled: false` and `lagForbidden` are honored even when the action is destructive, enabled, and approved. The executor does not hardcode a consumer group. A disabled step is not recorded as a call.
