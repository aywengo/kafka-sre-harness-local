# Runbooks

A runbook is a short procedure for one kind of finding: how to confirm it with commands that only read, how to decide what it means, what the operator would change, and what to write down. A person can follow it at three in the morning, and an agent can follow it under the write gate.

Runbooks are not skills. A skill teaches an agent a task (how to define a loop, how to use memory). A runbook is about a finding: it says what to do when this line shows up.

## Where they live

| Folder | What | In git |
| --- | --- | --- |
| `runbooks/` | Your own. They name your clusters, owners, ticket queues and escalation paths. | No. It is in `.gitignore`. |
| `examples/runbooks/` | Generic ones that ship with the repository. Copy one into `runbooks/` and adapt it. | Yes |

If a file of the same name is in both, yours hides the example. `node src/cli.mjs runbooks` lists what there is and says what is wrong with any of it.

## The format

```markdown
# A broker pod is not ready

Applies to: `^Pod \S+ .*not ready`
Shown as: finding
Example: `Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4`

## Sign
## Check
## Decide
## Change (operator only)
## Record
## Not checked
```

- **Applies to** is a pattern (case-insensitive, up to 200 characters) for the finding lines it covers. It is the same pattern a loop takes as `match`, so a runbook and an `after` loop or an alert can name the same thing.
- **Shown as** is `finding` for something in the report's Findings, or `gap` for something under *Not checked*, such as an environment that could not be read.
- **Example** is one real line the pattern matches. It is checked: for a finding, the harness must really make that line a finding.
- **Sign** says what the line means and how urgent it is.
- **Check** is numbered steps of commands that only read. Each command is one the gate classifies as `read`, or a command of this CLI. Fill in the UPPERCASE words (`CONTEXT`, `NAMESPACE`, `POD`) from the report. Never use `<angle brackets>`: the gate reads them as shell syntax. Each step says what the result means.
- **Decide** is a table: what you found, what it means, what the operator changes.
- **Change (operator only)** is the commands the harness never runs. Each is one the gate holds for confirmation on an `ask` environment and refuses on a `read-only` one, and a command that would only read is rejected here. It can be empty.
- **Record** is what to put in the knowledge base: a note for the environment, a decision, an alert worth adding.
- **Not checked** is what the harness cannot see, so nobody mistakes the check for more than it is.

No URLs, no secrets, no names of people or companies in anything that ships. Say the team or the role.

## Using them

```bash
node src/cli.mjs runbooks                                                   # what there is, and what is wrong
node src/cli.mjs runbooks --match "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4"
```

`--match` takes a finding line and prints the runbook for it with its Check commands. It exits 1 and says so when none applies. The right answer then is to say there is no runbook and to flag the gap with `memory flag --kind gap`, not to improvise one. The shared `runbooks` skill teaches an agent to do exactly this, and to write a new runbook.

## The verifier overlay

`node scripts/verifier-start.mjs` copies `runbooks/` into `.state/verifier-overlay/` and starts the loopback verifier with that folder, so `lookup_kb` can return your runbooks. It stays on this machine: the service binds loopback, and `triage --cite` is refused with any delivery other than `local`. Examples under `examples/runbooks/` are not served. Copy one into `runbooks/` first. Restart the launcher after you change a runbook. [Overlay](verifier.md#overlay) has the rules.

A runbook may start with front matter, one block between `---` lines on the first line. All keys are optional: `title`, `kind` (`runbook`, `note`, `postmortem`, `topology`, or `fact`), `component` (`kafka`, `strimzi`, `argocd`, or `kubernetes`), `version` (needs `component`), `conditions`, and `required_collectors` (ids from the pinned ontology). A runbook without front matter is served as a note with no conditions. The format check skips the block.

The top of `runbooks/isr-shrink.md`:

```markdown
---
title: ISR shrink on one broker
kind: runbook
component: kafka
version: 4.0.0
conditions:
  - Only one broker is affected
required_collectors:
  - ksre:collector/inspect-isr-status
---

# ISR shrink on one broker

Applies to: `in-sync replicas`
Shown as: finding
```

When a lookup returns this runbook, the report cites `runbooks/isr-shrink.md` with its version and condition, and says `Insufficient live evidence — run ksre:collector/inspect-isr-status first` until that check has run. `triage` and `health` do not run that collector themselves, so they say that until `--diagnose-file` hands them a `diagnose --symptom` run that read it. What the runbook says is Cited, never Observed, and the Check steps still run under the write gate. Credentials do not belong in a runbook.

## The examples

| File | For | Covers |
| --- | --- | --- |
| `connector-task-failed.md` | A KafkaConnector or one of its tasks is FAILED | Whether many connectors share the cause, the task's own status, the worker's logs, and what each kind of cause asks of the operator |
| `broker-pod-not-ready.md` | A Strimzi pod with a container that is not ready | Crash loops, `OOMKilled`, pending pods, a broker catching up, and why not to delete a broker pod by hand |
| `broker-disk-low.md` | A broker volume below the minimum, or projected to cross it | Uneven brokers against not enough disk, whether the volume can grow, retention, and a rebalance |
| `cluster-unreadable.md` | An environment the harness could not read | Which kind of failure it is, the connect command, and what only the operator's own terminal can fix |
| `consumer-lag.md` | A consumer group reported behind | Lag trend, partition skew, rebalances, and downstream capacity, each marked missing when it was not read. A lag alert does not scale or reset offsets |

Ideas that are not written yet: Kafka `Ready=False` with under-replicated partitions, a Schema Registry that is down, Warning events from the operator, and an expiring certificate. `consumer-lag.md` is a gap: the webhook does not read offsets, and the Check section names a describe the operator can run. Execution of a matched runbook is a separate opt-in in [Runbook execution](runbook-executor.md).

A test checks every example: that it follows the format, that its commands are what it says (reads under Check, changes under Change), that its pattern matches its own example and works as a loop's `match`, and that it holds no URL or secret.
