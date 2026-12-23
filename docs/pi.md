# Pi, and the models behind it

## What Pi is here

[Pi](https://pi.dev) is the coding agent that does the interactive, tool-using work in this project. The harness has two halves with different jobs:

| | Pi | The CLI and dashboard (`node src/cli.mjs`) |
| --- | --- | --- |
| Job | An open-ended session: read a cluster, follow a lead, run commands, ask you before changing anything | Fixed procedures: health checks, ticks, grouping findings, drafts, memory |
| Tools | Yes: `kubectl`, Kafka tooling, optional MCP servers | None. The model is asked one question and answers with text |
| Writes | Only through the write gate | Only the actions you press, or a schedule's own checks |
| Model | Pi's own provider list (`~/.pi/agent/models.json`) | The harness's model list (`config/llm.json`, or `LOCAL_LLM_*`) |

The CLI finds and records the facts. Pi is where you work from them. The project makes the two meet in three places: Pi loads the project's rules, skills and write gate from `.pi/` and `AGENTS.md`; the dashboard's **Debug** button opens a Pi chat with a cause's bundle already typed in; and both read and write the same `memory/`.

## The ways to use it

The skills Pi loads are the shared set in `skills/`; `.pi/skills` is a link to it, as `.claude/skills` is for Claude Code. Pi and Claude Code both run commands through the write gate. The README's [Supported harnesses](../README.md#supported-harnesses) says which harnesses are supported and how each is guarded.

**In a terminal.** Start `pi` in the project folder and `/trust` the project once, so `.pi/extensions/write-gate.js` and `.pi/skills/` load. The gate classifies every tool call and shell command before it runs: reads pass, anything that changes state or touches Secrets is held for your confirmation or blocked. That covers Pi's own file tools too: `edit`, `write` and any tool the gate does not know ask you first, naming the tool and the file path, and are refused when there is no UI to ask; `read`, `grep`, `find` and `ls` run without a question. See [Architecture](architecture.md#write-gate) and [FAQ](faq.md).

**In the browser, the Pi web UI.** A chat page on `http://127.0.0.1:7690/`, from the published `pi-rpc-web` extension, started by `scripts/start.sh` through this project's launcher, [`scripts/pi-web.mjs`](../scripts/pi-web.mjs). The extension runs unmodified behind it, pinned to the version the launcher was written for, on a loopback port of its own. The launcher is what makes it fit this project:

- **Every chat runs in this project's folder, with the write gate and skills.** `pi-rpc-web` starts one `pi --mode rpc` per chat, in whatever folder the page names. Such a process cannot ask whether to trust the project, so on its own it skips `.pi/` and the gate with it. The launcher points it at [`scripts/pi-web-child.sh`](../scripts/pi-web-child.sh) instead, which runs `pi --approve --no-session --mode rpc` here, whatever folder, session or flags the page asked for. The page's folder picker does not change where a chat runs. Chats are not saved.
- **It answers only its own page.** A request whose `Host` is not its loopback address, or whose `Origin` is another site, gets a 403, and so does the WebSocket the chat runs over, so a web page open in the same browser cannot start an agent that has a shell. No other site can put the page in a frame. The port `pi-rpc-web` listens on behind it is closed to everything but the launcher: [`scripts/pi-web-guard.js`](../scripts/pi-web-guard.js), a small extension loaded only into the pi that hosts `pi-rpc-web`, refuses any request or WebSocket without the key the launcher makes for each run, and takes the key out of the environment the chats inherit.
- **It reads `#prefill=`**, the text the dashboard's Pi button sends, into the message box. It only fills the box and takes the text out of the address bar. Nothing is sent until you press Enter.
- It binds to loopback only and never enables LAN mode. The page always opens on this project (`?cwd=<project>`), so a plain `http://127.0.0.1:7690/` is a ready chat.

Stock `pi-rpc-web` on its own does none of this, so do not start it with `pi --rpc-web` for this project. A launcher of your own at `~/.local/share/kafka-sre/pi-web` (or named by `PI_WEB_LAUNCHER`) is started instead when it is there. `PI_WEB_PORT` changes the port.

**From the dashboard, the Pi button** (called Debug before). Next to **Dig** on a cause. It opens `http://127.0.0.1:7690/?cwd=<project>#prefill=<text>`, a new chat whose message box holds the bundle. Nothing is sent until you read it and press Enter. Set it up with `config/debug.json` (see [How-to](how-to.md#open-the-local-dashboard)).

The dashboard has no chat of its own. Pi is the only conversational surface.

## Risk and Solves on a question

When the gate asks you to confirm a call, the question ends with two lines from `src/option-scorer.mjs`:

```
Risk:   45% (MEDIUM) — Deletes one pod; its controller starts a new one.
Solves: 35% (UNCERTAIN) — Missing required read-only check(s): pods. No active finding was given, so the fit is unknown.
```

Risk is how much damage the call can do if it is the wrong one. Solves is how likely it is to resolve the active finding, given what was observed. Each number comes with a band and one sentence that says where it came from. The lines are added to the question only. They never change the gate's answer, and a call that is refused, or that has no UI to ask, shows its reason as before.

Both numbers are bounded by rules, with no model involved:

| Call | Risk floor |
| --- | --- |
| `annotate`, `label`, or a scale-up when the caller gives the current count | 25% LOW |
| `edit`, `write`, or a tool the gate does not know | 35% MEDIUM |
| `rollout restart`, deleting one pod, an MCP write tool, a scale to a non-zero count whose direction is not known | 45% MEDIUM |
| A scale to zero, `apply`, `patch`, `helm upgrade` or `rollback`, `kafka-configs --alter`, an MCP tool that deletes or resets | 65% HIGH |
| Deleting a Kafka, Strimzi or stateful resource, `kafka-topics --delete`, `helm uninstall` | 85% CRITICAL |

A read is 0% NONE and a refused call is 100% CRITICAL. Solves is capped by the read-only checks a diagnostic plan asked for: with `R` required and `O` observed, a change can score at most `round(35 + 65 * O / R)`, so none observed is 35% at most. When no required check was named at all, a change scores 50% at most, and its Solves line says `No required read-only check was given; Solves is capped at 50%.` A change aimed at another subsystem than the active finding scores 15% or less. The lowest of the ceilings that apply holds, with a model backend as well as without one. A read scores `INFO GAIN`: it fixes nothing, and its number says how many of the missing checks it would bring.

The scorer makes no network call by default. A caller that loads the extension can pass `optionScorer` to use a model as well, and `requiredCollectors`, `observedCollectors` and `findings` to say what the session knows. A model can raise Risk above the floor and lower Solves below the cap, and nothing else. See [Option scorer](verifier.md#option-scorer) for the two backends and what they refuse. For a question with several options, the extension also exports `scoreAskOptions` and `formatAskChoiceList`, which rank the options and print each with its two lines.

Claude Code shows the same two lines. When its `PreToolUse` hook (`scripts/claude-gate.mjs`) answers `ask`, the reason ends with `Risk:` and `Solves:`. A `deny` is unchanged, and a score that cannot be worked out is left off without changing the answer.

When the question is about one environment, the score is held against what memory records for it. A change that goes against a decision in force (`memory/decisions.jsonl`) reads `Risk: 65% (HIGH) — Conflicts with active decision DEC-2026-004. ...` and `Solves:` 15% or less, and a past incident of that environment that matches is named by its id as `Memory, not Observed`. Only the id is shown, never the text of the decision or the incident. A read is never fenced. See [Option scorer](verifier.md#option-scorer).

Each question that carried a score leaves one `option-eval` line in `memory/traces/` and one row in `memory/actions/`, with what you answered (`approved` or `rejected`) in Pi and `shown` from the Claude Code hook, which does not learn the answer. The rows hold counts, percentages and fixed words, and no command. They carry the session's `correlationId` and `incidentId` when the extension was loaded with them. `KAFKA_SRE_TRACES=0` keeps the trace line back. When the audit folder was pointed outside the harness and no memory folder was named (`memoryDir`, `KAFKA_SRE_MEMORY`), nothing is read from or written to the harness's own `memory/`.

## Several options in one question

The model can put more than one way forward in front of you. It writes one block in its reply:

```
<ASK_OPTIONS>
{
  "question": "Lag is rising on the orders group. What next?",
  "requiredCollectors": ["topics"],
  "options": [
    { "label": "Delete the topic", "command": "kubectl --context demo -n kafka delete kafkatopic orders" },
    { "label": "Read the topic", "command": "kubectl --context demo -n kafka get kafkatopic orders -o yaml", "observes": ["topics"] }
  ]
}
</ASK_OPTIONS>
```

A block holds one to five options and at most 16384 bytes. Each option has a `label` and exactly one of `command`, `manifest_yaml` and `tool` (`{ "name", "arguments" }`). `summary` and `observes` are optional, and so are `question`, `symptom` and `requiredCollectors` on the block.

The extension takes the block out of the reply and puts its own card there. Nothing in the block is run, and nothing in it is taken on its word:

- A command goes through the write gate and then the verifier. A manifest goes through the same decision as the `propose` command, with no file written. A tool call goes through the gate's tool rules.
- An option that the gate answers `deny`, `redirect` or `block`, that the verifier checks and answers with anything but verdict `pass` (a `warn`, a `repair`, an `escalate`, a `block`, or no verdict, even when the answer says the command may run), or that the verifier could not check when it is a change, is marked `[BLOCKED — not selectable]`. It scores Risk 100% and Solves 0%, it is ranked last, and its command is not printed. Its `Gate:` line says why in the verifier's own terms. A precondition that was evaluated and failed reads `No read-only check is missing`, mixed evidence says the result as a whole is unverified, and an `escalate` for an outstanding human approval says that explicit human approval is required and nothing runs automatically. An approval is a person's to give outside this menu, so such an option stays refused (see [Action preconditions](verifier.md#action-preconditions)).
- The block cannot say what was observed, which gate word an option has, or that an option is read-only. A block that carries `observedCollectors`, `decisionAction`, `action`, `readOnly` or `allowRemote`, or any field that is not listed above, is refused whole and nothing is scored.
- `observes` counts only on a read command that the gate allows and the verifier passes. On a change or a tool call it is ignored.
- `requiredCollectors` can add to the checks the session already requires. It cannot remove one. When the block names a `symptom`, the extension always asks `plan_diagnostics` for its checks and adds the block's own list to them, so a list in the block, an empty one included, never stands in for the plan. If the verifier is down, does not pass the symptom, or names no check, the card says `Kafka SRE option check: Not scored.` with the reason, because a score with no required check would read as if every check had been made.
- A `Risk:` or `Solves:` percentage that the model writes itself, in a label or anywhere in the reply, is replaced by `Option score not computed by the harness.` That holds for a score in the middle of a line (`Safe to apply. Risk: 2%.`), for the pair in either order (`Solves: 99%, Risk: 2%`), and for one written with a no-break or zero-width space. An ordinary percentage such as `CPU: 42%` or `Risk: 12% of the partitions are affected.` is left alone. See [Option scorer](verifier.md#option-scorer) for the shapes.

On an environment that is managed in Git, the card for the block above looks like this:

```
Kafka SRE option check: 2 options checked by the write gate, 1 of them by the verifier too, and scored by the harness. Nothing was run. 1 is refused and cannot be chosen.
Question: Lag is rising on the orders group. What next?
1. Read the topic
   Risk:   0% (NONE) — Read-only inspection; no cluster or config mutation.
   Solves: 60% (INFO GAIN) — Observes 1 of 1 missing required read-only check(s): topics. It fixes nothing itself.
   Gate: allow, with a verifier pass.
   Command: kubectl --context demo -n kafka get kafkatopic orders -o yaml
2. [BLOCKED — not selectable] Delete the topic
   Risk:   100% (CRITICAL) — The gate refuses this option. It is not offered to run.
   Solves: 0% (NONE) — A refused option does not run, so it resolves nothing.
   Gate: redirect, refused. This environment's Strimzi resources are managed in Git, and the controller would revert a direct change. Do not run it here (ksre:ownership-invariant/R3). Change a pull request in the GitOps repository reconciled by argocd instead.
```

The first line names the verifier only for the options it answered for. The write gate refuses some options before the verifier is asked, and a tool call (an `mcp__` tool, or Pi's `edit` and `write`) goes through the gate's rules and never through the verifier. A checked command is not always answered by the verifier either. The harness refuses some commands on this machine without a request (a server dry run, a kustomize directory). It refuses others itself after the verifier passed the command line (a manifest or config file it cannot read). And a request that was sent can fail (no connection, a timeout, a status that is not 200, a body that is not the verifier's envelope, a service that is not the configured pin). The same holds for a manifest that is refused before the verifier is asked, or whose request fails. Each of those options is still refused at `Risk: 100% (CRITICAL)` and `Solves: 0%`, and it is not counted as checked by the verifier: `verifier_checked` is `false` for it in the `options --json` output. For a command, the refusal says who refused it: the harness before the verifier was asked, the harness after the verifier's reply, or a verifier that gave no usable answer. For a manifest, the refusal names the failure, for example that the verifier could not be reached. Only a reply the verifier itself gave counts, whether it passes or refuses. When no option has such a reply, the line reads `checked by the write gate only, none by the verifier`, and each such option's `Gate:` line says `by the write gate's rules alone: the verifier did not check it`.

Choosing an option does not run it. A caller that loads the extension with `interactiveSelect: true` gets a menu (`ctx.ui.select`) of the options that can be chosen, and the choice is sent to the model as one follow-up message. The command or tool call the model then makes goes through the gate and the verifier again, with its own confirmation. A blocked option is never in the menu.

A card leaves the same `option-eval` record as a question: `selected` with the chosen option's numbers when you picked one in the menu, otherwise `shown` with the numbers of the first option that can be chosen. Each option is scored against the decisions and past incidents of the environment the write gate resolved for it, as a single question is. In a menu about two environments each option is held against its own, and an option with no single environment reads no memory.

### `config/option-eval.json`

Scoring uses the rules alone until you say otherwise. To choose a backend, copy `config/option-eval.example.json` to `config/option-eval.json`, which git ignores:

| Key | Meaning |
| --- | --- |
| `enabled` | Required. `false` turns the `Risk:` and `Solves:` lines and the option card off. The gate and the verifier are unaffected |
| `backend` | `deterministic` (the default), `local-logprobs` or `jev` |
| `timeoutMs` | The budget of one backend request, 50 to 15000 ms. The default is 1500 |
| `baseUrl`, `model` | The backend's endpoint and model. `local-logprobs` needs both, and its `baseUrl` must be on this machine (`127.0.0.1`, `localhost`, `::1`). `jev` defaults to `https://api.typesafe.ai/v1/systemone` and `jev-latest` |
| `allowRemote` | Must be `true` for `jev`. `local-logprobs` refuses it: nothing in this file sends a local model's questions to another host |
| `apiKeyEnv` | The name of the environment variable that holds the backend's key. `jev` needs it |
| `calibrationFile` | Optional. The path of a calibration file whose status is `selected`. A path with `..`, a `~` or a URL is refused. See [Calibration](verifier.md#calibration) |
| `probeConcurrency` | Optional. How many `local-logprobs` probe requests are out at once: a whole number from 1 to 7. The default is 4. Any other value is refused, never moved into range |
| `uncertaintyBand` | Optional. Two numbers `[lo, hi]` with `0 <= lo < hi <= 1`. The default is `[0.25, 0.75]`. A probe inside the band is noted on the score and changes nothing |

The file holds the name of a variable and never a key: an `apiKey` field, or any key not in the table, is refused, and the error does not quote the file. A calibration file that is named and cannot be used when a score is asked for is not an error: the rules answer and the score names one of four `calibration-file-*` reasons. The CLI reads the named variable from `.env` as well as from the process environment. Pi and the Claude Code hook read it from the process environment only, and both read another file when `KAFKA_SRE_OPTION_EVAL_CONFIG` names one. A file that cannot be read falls back to the rules alone in Pi and in the hook, and stops the `options` command with an error.

### The options command

```bash
node src/cli.mjs options --cluster demo --file options.json --no-llm
node src/cli.mjs options --cluster demo --file options.json --diagnose-file diagnose.json --json
node src/cli.mjs options --cluster demo --file options.json --symptom ksre:symptom/broker-crashloop
```

`options` gives the same check without Pi. The file holds the JSON object of a block, without the tags, and at most 65536 bytes. `--cluster` is required, and a manifest option is checked as a proposal for that environment. The command prints the card, or the same data with `--json`, and runs nothing. It writes no audit line and no file of its own. It reads the decisions and past incidents from the memory folder for the environment each option is about: a command with `--context` of another environment is scored against that environment and not against `--cluster`, and the checks of `--diagnose-file` count only for the options about `--cluster`. It leaves one `option-eval` row in `memory/actions/` and one line in `memory/traces/` (operator `shown`), joined by `--correlation-id` and `--incident-id`. The memory folder is `--memory`, else `KAFKA_SRE_MEMORY`, else `memory/` under `KAFKA_SRE_SANDBOX_WORKDIR`, else `memory/` in the folder the command runs in, and `KAFKA_SRE_TRACES=0` keeps the trace line back. `--outbox` is not a flag of this command.

What was observed comes from one place only: `--diagnose-file`, the saved output of `diagnose --json` for the same environment. Each receipt in it is recomputed, and a file for another environment, or one with a receipt that does not hold, is refused. Without the flag nothing counts as observed. `--no-llm` scores with the rules alone, whatever backend the config names. A symptom comes from `--symptom <ksre:symptom/...>` or from `symptom` in the file. One `--symptom` is allowed, it must be a symptom id, and when both name a symptom they must name the same one. With a symptom the command always asks `plan_diagnostics`, also when the file gives `requiredCollectors`, an empty list included. The file's list is added to the plan's checks and never replaces them. When the verifier is not reached, does not pass the symptom, or names no check, the command exits 1 with `The options were not scored.` and the reason, and prints no card. It also exits 1 when the config says `"enabled": false`.

## Guarded diagnostic chains

Off by default. Start Pi with `KAFKA_SRE_PI_DIAGNOSTIC_PLAN=1` to turn it on. The variable is read by `.pi/extensions/write-gate.js`, and only the value `1` counts.

Proposal review of assistant prose is on unless `KAFKA_SRE_PI_PROPOSAL_REVIEW=0`. That value also skips `<ASK_OPTIONS>` scoring and its verifier check on `message_end`. Any other value, including unset, still reviews. `tool_call`, `user_bash`, and execution checks stay on either way.

A triage usually begins with the same few reads: the Kafka resource, its pods, the events. Without this, Pi asks the model for the next step after every one of them. With it, the harness runs a short chain of reads itself and hands the model all the output in one message. It is built for a local model, where each turn is slow and takes room in a small context window.

**What a plan is.** A plan is JSON with a `nodes` list, at most 8 nodes. Each node has:

- `id`: letters, digits, dots, dashes and underscores, and no id is used twice.
- `after`: `null` for the one root, or the `id` of the node it follows.
- `command` or `tool`, never both. `command` is one `kubectl`, `oc`, `helm` or `kafka-*` read, at most 512 characters. `tool` is `{ "name": "mcp__server__tool", "arguments": { } }` for an MCP read tool.
- `guard`: nothing on the root. On every other node, an object with one or more of `return_code`, `stdout_contains`, `stdout_equals`, `stderr_empty` and `json_equals` (`{ "path": "status.phase", "value": "Running" }`). All of them must hold. A key outside this list refuses the plan.

```json
{ "nodes": [
  { "id": "kafka", "after": null, "command": "kubectl --context kind-lab -n kafka get kafka lab" },
  { "id": "pods", "after": "kafka", "command": "kubectl --context kind-lab -n kafka get pods -l strimzi.io/cluster=lab", "guard": { "return_code": 0 } },
  { "id": "events", "after": "pods", "command": "kubectl --context kind-lab -n kafka get events", "guard": { "return_code": 0, "stdout_contains": "CrashLoopBackOff" } }
] }
```

**Phase 1: plans the harness writes.** `buildRunbookDiagnosticPlan` in `src/diagnostic-plan.mjs` chains the Check commands of a runbook, each one running only when the one before it exited 0. `node src/cli.mjs` lines are left out. `CONTEXT`, `NAMESPACE` and `KAFKA` are filled from the environment in `config/clusters.json`, and from nowhere else. The chain stops before the first command that still holds an UPPERCASE word such as `POD` or `TOPIC`, and the result lists every command it left out and why. `buildOntologyDiagnosticPlan` asks the verifier's `plan_diagnostics` for the read-only collectors of a symptom. It turns the ones it knows into read-only nodes for that environment (a `kubectl get` each, and one Schema Registry `GET`), and returns the rest, and the ones that need a parameter nobody gave, as `Insufficient live evidence — run <read-only check> first` lines. Neither builder puts incident text into a command. [The diagnose command](#the-diagnose-command) runs either kind of plan from the command line.

**Phase 2: a plan the model writes.** With the variable set, a reply may carry one `<DIAGNOSTIC_PLAN>` block holding that JSON. The extension reads it when the reply is final. A second block, a block with no end, a block over 16384 bytes, text that is not JSON, or a plan that breaks a rule above is refused as `CONTRACT_VIOLATION`. A note under the reply says `Not checked` and why, and no command runs.

**The lock.** Before every node, two checks must both succeed:

1. The write gate answers `read` and `allow` for it. A write, a destructive call, an `ask`, a `deny`, a `redirect` or a `block` stops the plan. An `allow` for a write under `allow-all` trust stops it too. Nobody is asked to approve anything.
2. For a command, the verifier answers `pass` for it. `repair`, `block`, `escalate`, no answer, or a verifier that cannot be reached stops the plan. The command must be exactly one `kubectl`, `oc`, `helm` or `kafka-*` command with nothing in front of it, so `curl`, `sh`, `sudo kubectl` and a path to a binary do not run.

The node that failed a check does not run, and neither does any node after it. A command runs as a list of words, with no shell.

An MCP node also needs a tool runner, which the extension takes as its `runDiagnosticTool` option. A stock Pi session sets none, so there a `tool` node stops the plan as `safety-abort` and the tool is not called. A reply that the verifier wants repaired gets the repair follow-up first, and its plan does not run.

**Arguments are literal.** `${...}`, `{{...}}`, `$(`, a backtick, a line break or a control character in a command, a tool name or a tool argument refuses the whole plan before its first step. Output from one step is never put into the next command. When the next step needs a pod or topic name from the output, the plan ends there and the model reads the receipts.

**What runs next.** After a step, the harness looks at the nodes that follow it. If exactly one guard holds, that node runs with no model turn. Otherwise the plan stops:

| Stopped as | When |
| --- | --- |
| `completed` | The last node on the path ran |
| `guard-miss` | No successor's guard held |
| `ambiguous-branch` | More than one guard held. The harness does not choose |
| `step-cap` | 6 steps ran |
| `byte-cap` | The output reached 65536 bytes in all, or one step's output was cut at 16384 bytes |
| `failure` | A step failed as `NEEDS_HUMAN` or `CONTRACT_VIOLATION` (see [When a read fails](how-to.md#when-a-read-fails)) |
| `safety-abort` | The write gate did not answer `read` and `allow` |
| `verifier-abort` | The verifier did not answer `pass` |

**What the model gets.** One follow-up message. Every receipt is under `Observed`, with its command, exit code and output. Every node that did not run is under `Not checked`, with the reason. Output goes through `src/scrub.mjs` before it is compared with a guard, shown, hashed or stored. At most 2 plans run for one operator prompt, and the same plan does not run twice, so a model that answers each follow-up with another plan stops there.

In a sandbox rehearsal (see [Sandbox](sandbox.md)) the commands start in the sandbox workdir with the sandbox variables set, and the audit lines stay inside that workdir. Every step is recorded. See [Substitution records](audit.md#substitution-records).

## The diagnose command

`kafka-sre diagnose` runs one Phase 1 plan from the command line, with no model and no Pi session. It is for an operator, a skill, or a script that wants the receipts of a short chain of reads in one call. It does not need `KAFKA_SRE_PI_DIAGNOSTIC_PLAN`.

```bash
node src/cli.mjs diagnose --cluster demo --symptom ksre:symptom/consumer-lag-spike --dry-run
node src/cli.mjs diagnose --cluster demo --runbook broker-pod-not-ready
node src/cli.mjs diagnose --cluster demo --finding "Pod demo-broker-0 phase Running, not ready: kafka CrashLoopBackOff restarts 4" --json
node src/cli.mjs diagnose --cluster demo --plan plan.json --dry-run
```

Give `--cluster` and exactly one of these. Any other number of them is refused before a file is read.

| Flag | Where the plan comes from |
| --- | --- |
| `--symptom <ksre:symptom/...>` | The verifier's `plan_diagnostics` names the read-only collectors. They become a chain of the reads in the table below |
| `--runbook <name>` | The Check commands of that runbook, from `runbooks/` first and then `examples/runbooks/` (`--dir` and `--examples` move them, as for `runbooks`) |
| `--finding "<line>"` | The first valid runbook whose pattern matches the line |
| `--plan <file.json>` | A plan file in the format above, at most 16384 bytes |

The environment's `kubeContext`, `namespace` and `kafka` come from the cluster file (`--config`, default `config/clusters.json`). A symptom id, a runbook name and a finding line only choose a plan. None of them is put into a command.

`--symptom` can read all nine collectors of the pinned ontology, so each of its five causal symptoms (`urp-spike`, `consumer-lag-spike`, `tls-handshake-failure`, `broker-crashloop` and `producer-serialization-error`) has a plan. Eight collectors are one `kubectl get` in the environment's namespace, selected by `strimzi.io/cluster=<kafka>`. The ninth is a `GET` on the environment's `schemaRegistryUrl`. None runs `kubectl exec`, and none reads a Secret.

| Collector | The read | What has to come back for it to count |
| --- | --- | --- |
| `ksre:collector/inspect-broker-health` | `kubectl get pods -l strimzi.io/cluster=<kafka> -o wide` | Broker pod phase, readiness and restart counts. With `--broker-id`, a pod of that broker |
| `ksre:collector/inspect-storage-status` | `kubectl get pvc -l strimzi.io/cluster=<kafka>` | Broker volume claims: status and capacity. Not the StorageClass expansion flag, and not disk use |
| `ksre:collector/inspect-resource-ownership` | `kubectl get kafka <kafka> -o json` | The Strimzi Kafka resource: metadata, `ownerReferences` and the annotations of the controller that reconciles it |
| `ksre:collector/inspect-isr-status` | `kubectl get kafkatopics -l strimzi.io/cluster=<kafka> -o json` | A `KafkaTopic` with in-sync replica telemetry: an under-replicated count, an in-sync replica count or list, an ISR shrink rate, or partitions that each hold `isr` and `replicas`. A `Ready` condition and replica or partition counts are not that. With `--topic`, that topic |
| `ksre:collector/inspect-tls-cert-metadata` | `kubectl get certificates -l strimzi.io/cluster=<kafka> -o json` | A cert-manager `Certificate` with its expiry (`notAfter`) and its issuer, names or renewal time. The Secret that holds the key is never read |
| `ksre:collector/inspect-argocd-sync-drift` | `kubectl get applications.argoproj.io -l strimzi.io/cluster=<kafka> -o json` | An Argo CD `Application` with `status.sync.status`, a synced revision and its source, and no credential in it |
| `ksre:collector/inspect-cfs-cpu-throttling` | `kubectl get pods -l strimzi.io/cluster=<kafka>,strimzi.io/broker-role=true -o json` | A broker pod that carries a CFS throttled-period counter (`cfsThrottledPeriods`, or the annotation `ksre.io/cfs-throttled-periods`). With `--broker-id`, that broker |
| `ksre:collector/inspect-consumer-group-state` | `kubectl get kafkaconsumergroups -l strimzi.io/cluster=<kafka> --field-selector metadata.name=<group> -o json` | That group with a Kafka group state and a lag. Needs `--group` |
| `ksre:collector/inspect-schema-compatibility` | `GET /config/<subject>` (else `GET /config`) and `GET /subjects/<subject>/versions` on the registry | The subject's compatibility level and at least one registered version number. Needs `--subject` and a `schemaRegistryUrl` |

Four flags go with `--symptom` and say what a collector reads: `--group <id>`, `--topic <name>`, `--broker-id <n>` and `--subject <subject>`. Each is checked as a literal before anything is read, and with any other selector it is refused. A collector that needs one that was not given is listed under `skipped` as `missing-parameter`, and the schema collector on an environment with no `schemaRegistryUrl` as `unconfigured-registry`. The six newer collectors also need the environment's `kafka` name. Without it a read would cover every Kafka in the namespace, so each is listed as `unconfigured-kafka`. The three older collectors (broker health, storage, ownership) still read an environment with no `kafka` name as before. A skipped collector runs nothing, keeps its `Insufficient live evidence — run <read-only check> first` line, and no value is made up for it. A run whose collectors were all skipped has no plan and exits 1.

A read that answers is not yet an observation. Each of the six newer collectors counts only when its receipt is JSON that holds what the table says, for this environment's namespace and Kafka name and for the parameter that was given. So CPU use alone (`kubectl top`, `PodMetrics`, a pod with a CPU limit and no throttled-period counter) is not CFS throttling, and a compatibility level for a subject with no registered version is not schema evidence: the registry read then exits 1. A record is bound to the Kafka by its `strimzi.io/cluster` label, its `kafka` field, or a `strimzi.io/cluster` annotation when it has no such label. Its own name binds only a `Kafka` resource, so a `Certificate` or an `Application` that is called what the Kafka is called is not bound by that. A read that returns records of two Kafkas of the namespace counts for nothing. A Secret, a receipt with a redaction mark on stdout or stderr, and a record of another namespace, cluster, group, topic, broker or subject count for nothing. A private key marker on stdout or stderr means no credit for any of the nine collectors. Stock Kubernetes and Strimzi publish no throttled-period counter on a pod, no `KafkaConsumerGroup` resource, and no in-sync replica telemetry on a `KafkaTopic` status, so on a cluster without an exporter or operator that does, those three reads complete and observe nothing. The same holds for a `Certificate` whose spec sets `privateKey` options, because the scrubber redacts that field. In a [sandbox](sandbox.md) rehearsal a registry that is not on loopback is not called.

A collector id the harness has no read for is listed as unmapped with the same abstention line, and nothing is run in its place.

`--dry-run` prints the cluster, the namespace, the source, the plan hash, each node with its guard, the mapped and unmapped collectors, the abstentions, the skipped collectors and the runbook commands that were left out. It takes no lock and runs no command. With `--symptom` it still asks the loopback verifier which collectors to read. It exits 0 when there is a plan and 1 when there is none, and then it says why.

Without `--dry-run`, a selector that gives no plan prints the same reason, takes no lock and exits 1. With a plan, the run holds the loop lock (`.state/loop.lock`), so it does not start while a tick, a health check or a connect is running. [The lock](#guarded-diagnostic-chains) in front of every step is the same as in Pi: the write gate must answer `read` and `allow`, and the verifier must answer `pass`. The output is the receipts under `Observed` and the nodes that did not run under `Not checked`, followed by the abstentions. It exits 1 unless the plan stopped as `completed`.

`--json` prints one object in place of the text. After a run it holds `ok`, `stopReason`, `planHash`, `correlationId`, `receipts`, `notChecked`, `substitutions`, `mappedCollectors`, `unmappedCollectors`, `abstentions`, `skipped` and `audit`. It also holds `observedCollectors`: the ids of the mapped collectors whose step ran and exited 0 with no failure class, and whose receipt holds what the collector stands for. A mapped collector that took a parameter carries it as `params`. A plan that did not come from `--symptom` observes no collector. Every string in the object goes through `src/scrub.mjs` first.

Keep that object in a file and `triage --cite` or `health --cite` can count its collectors as observed: `--diagnose-file <file.json>`. The file has to be a live run for the same environment and namespace, and the list is worked out again from `mappedCollectors` and `receipts`, never taken from `observedCollectors`. Each receipt carries `receiptHash` and `predecessor_receipt_hash`, and a file with a receipt whose hash or predecessor does not hold is refused. See [Evidence labels](verifier.md#evidence-labels).

A run adds one `diagnose` row to the action log in `memory/` and one `diagnostic-plan` line to the session trace (`KAFKA_SRE_TRACES=0` turns the trace off). If either cannot be written, the run and its output are unchanged. The audit lines are the ones described under [Substitution records](audit.md#substitution-records). In a [sandbox](sandbox.md) rehearsal the environment is `read-only` and every file stays in the workdir.

## Two model lists, on purpose

Pi and the harness each have their own, and they are configured separately. Changing one does not change the other.

### Pi's models: `~/.pi/agent/models.json`

These are for Pi sessions: the terminal and the Pi web UI (and so the dashboard's Pi button). One file, several providers. `/model` in Pi lists them all and selects one.

```json
{
  "$schema": "https://pi.dev/schemas/models.schema.json",
  "providers": {
    "omlx": {
      "baseUrl": "http://127.0.0.1:8000/v1",
      "api": "openai-completions",
      "apiKey": "<key, or a dummy when the server has none>",
      "models": [{ "id": "<id from GET /v1/models>", "name": "oMLX local", "contextWindow": 32768, "reasoning": false }]
    },
    "gateway": {
      "baseUrl": "https://llm-gateway.example.com",
      "api": "anthropic-messages",
      "apiKey": "<key>",
      "models": [{ "id": "<model id>", "contextWindow": 262144, "reasoning": true }]
    }
  }
}
```

- `api` is `openai-completions` for oMLX, Ollama and llama.cpp, and `anthropic-messages` for an Anthropic-style gateway.
- `id` must be one the server lists. Set the Pi screen `contextWindow` to 32768 so it matches the oMLX recipe. The original measured context for this project was thinking off and 16384 tokens. That measurement is in [oMLX](omlx.md).
- Keep the file mode `600`. The key is read from here, never from the repository.
- **Where the text goes.** Pi sends the whole session to its model, including command output. A local provider keeps cluster facts on the machine. A hosted one does not. Use a local model for live cluster work if that matters, and a hosted one for work that does not touch cluster output.
- Restart `pi` (and the Pi web UI's launcher) after editing. Ready snippets: [Ollama](how-to.md#start-pi-on-ollama), [oMLX](omlx.md).

Answers the dashboard's model writes use the same friendly, plain voice as the `no-ai-slop` skill that the agents load (see [How-to](how-to.md#knowledge-and-memory-in-the-dashboard)).

Pi's system prompt for this project comes from `.pi/APPEND_SYSTEM.md` (committed); `~/.pi/agent/APPEND_SYSTEM.md` adds a personal one for every project.

### The harness's models: `config/llm.json`, or `LOCAL_LLM_*`

These are the dashboard's own models, kept apart from Pi, Claude Code and OpenCode, which each have their own model setup in their own tools and are not managed here. They are for the CLI and the dashboard: the restated report in `triage`, `health`, `tick` and `slack`, **Curate with the model**, **Suggest with the model**, **Write a brief**, **Tidy notes**, and scheduled checks that opt in. Each is one question and one answer, with no tools, so the model is never able to run anything.

Copy `config/llm.example.json` to `config/llm.json` (gitignored once copied), and list the models:

```json
{ "default": "omlx",
  "models": [
    { "name": "omlx", "label": "oMLX (local)", "baseUrl": "http://127.0.0.1:8000/v1",
      "model": "my-model-id", "apiKeyEnv": "OMLX_API_KEY", "timeoutSeconds": 600 },
    { "name": "ollama", "baseUrl": "http://127.0.0.1:11434/v1", "model": "my-ollama-model" } ] }
```

- A key is **never written in this file**. `apiKeyEnv` names an environment variable (in `.env`, which the harness loads but you never commit) that holds it. A model with no `apiKeyEnv` sends no key.
- `api` is `openai` (the default: oMLX, Ollama, llama.cpp, most gateways) or `anthropic` (Anthropic's Messages API, or a gateway that exposes it). `config/llm.example.json` has both kinds.
- `baseUrl` must be on this machine (`127.0.0.1`, `localhost`, `::1`), unless that one model sets `allowRemote: true`. A hosted model, Anthropic's included, is never on this machine, so it needs `allowRemote: true`, and then the facts and notes the ✦ buttons and reports send **leave this machine**. Leave it off to keep cluster facts local.
- `timeoutSeconds` is how long each call may take. A 27B local model takes about 30 seconds per answer, so give the slow ones a generous value.
- `maxTokens` (a whole number from 100 to 8000) and `taskMaxTokens` (`brief`, `digest`, `note`, `tidy`) set the output budget for the state brief, the digest, a suggested note, and tidy notes. The task's own value wins, then `maxTokens`, then 1500. Report summaries and Curate do not read them. `chatTemplateKwargs`, such as `{"enable_thinking": false}`, is sent on an OpenAI-style request when it is set, and left off when it is not. [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records that 1500 tokens still returned no answer on a reasoning model, and that turning thinking off did. There is no `LOCAL_LLM_MAX_TOKENS`. One environment variable cannot give different models different budgets, and this file is where per-model settings live.
- **`LOCAL_LLM_BASE_URL`, `LOCAL_LLM_MODEL`, `LOCAL_LLM_API_KEY` and `LOCAL_LLM_API` are the fallback**, always one of the choices (named `env`). With no `config/llm.json` they are the only model.

### One place or both

`config/llm.json` takes `"mode": "single"` or `"hybrid"`. A missing mode means single, so a current file keeps calling the one selected model and nothing else.

single is one place. The selected model is the only call. It does not fall back to another model. A loopback baseUrl (`127.0.0.1`, `localhost`, `::1`, or a name ending in `.localhost`) is local. `allowRemote: true` is remote. Choosing omlx or ollama is the local place, and choosing a hosted model is the remote place.

hybrid uses both, and both are required:

- `"local"` names a local model in the list (ollama or omlx).
- `"remote"` names a remote model in the list.

A private call goes only to the local model. The harness never calls the remote model for it. A call is private when the caller passes `private: true`. Set that on a summarize path whose packet is kubectl logs, pod logs, or other sensitive tool output. The report, journal, brief, note, and proposal packets are reduced facts and records, so those calls stay ordinary. An ordinary summary tries the remote model first. After a provider error, it calls the local model. A provider error is a connection failure, a timeout, or HTTP 429, 500, 502, 503, or 504. A successful answer, an empty answer, and a programming error do not fall back.

Examples, with placeholder model ids and no keys: [single, on this machine](../config/llm.single-local.example.json), [single, hosted](../config/llm.single-remote.example.json), and [hybrid](../config/llm.hybrid.example.json). `config/llm.example.json` stays a valid list of both kinds.

In single mode, which one is used, in order: the one you chose (the **Model** chip in the dashboard's top strip, or `--llm <name>` on one command), then `"default"` in the file, then `LOCAL_LLM_*`, then the first model in the file. With more than one to choose from, the chip is a dropdown, and your choice is saved in `.state/llm-selection.json`. hybrid does not use that choice for the call. It uses the `local` and `remote` names in the file.

Scheduled checks use the model only when the schedule says `"llm": true`; `tick --no-llm` overrides it for one run. The cron wrapper loads only `LOCAL_LLM_*` and the variables `apiKeyEnv` names from `.env`, and nothing else from it.

More detail: [How-to, Use the local summarizer](how-to.md#use-the-local-summarizer).

## Which model does what

| You are doing | Model used | Configured in |
| --- | --- | --- |
| Chatting in a terminal `pi` | Pi's selected model | `~/.pi/agent/models.json`, `/model` |
| Chatting in the Pi web UI, or pressing the dashboard's Pi button | Pi's selected model | the same |
| A report summary from `triage`, `health`, `tick`, `slack` | single: the chosen model. hybrid: the remote model, then the local model after a provider error | `config/llm.json` or `LOCAL_LLM_*` |
| A dashboard button marked ✦ | the same | the same, the Model chip |
| A private summary (kubectl logs, pod logs, or other sensitive tool output) | hybrid: the local model only. single: the chosen model | the same |

A model that is down is never fatal to the harness. Reports still carry every fact section, with the *Model* line saying the model was not reached, and a ✦ button says plainly that it failed and changes nothing.
