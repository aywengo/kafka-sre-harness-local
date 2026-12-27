# Architecture

Two layers, with a hard split of jobs.

Pi is the interactive session. It runs a local model through Ollama, oMLX, or the llama.cpp router, loads the skills in `.pi/skills/` (a link to the shared `skills/`), and can call MCP. oMLX is the Apple Silicon server at `http://127.0.0.1:8000/v1`. See [oMLX](omlx.md). The CLI is the on-call loop: schedules, incident files, read-only Kubernetes, an optional registry probe, an optional one-shot summary, and delivery. The CLI is plain Node.js, zero dependencies, `"type": "module"`. It is not an agent framework and it does not keep a session open between cron runs.

```mermaid
flowchart TB
  operator[Operator]
  cron[cron]
  pi[Pi session]
  cli[CLI src/cli.mjs]
  gate[policy.mjs write gate]
  k8s[kubectl get]
  reg[Schema Registry GET /subjects]
  mcp[schema-registry MCP viewer]
  llm[Loopback chat completions]
  outbox[outbox markdown and eml]
  chat[Slack or Teams when listed]

  operator --> pi
  operator --> cli
  cron --> cli
  pi --> gate
  pi --> mcp
  pi --> llm
  cli --> gate
  cli --> k8s
  cli --> reg
  cli --> llm
  cli --> outbox
  cli --> chat
```

`gate` on the CLI only decides and never runs the command. In Pi, `.pi/extensions/write-gate.js` decides and can block the tool call. The Claude Code hook does the same through `src/gate-hook.mjs`. All three take their answer from one function, `enforceShell` or `enforceTool` in `src/environments.mjs`. MCP and the model are reachable from Pi with tools. The CLI's model call has no tools: one chat completion that restates a packet of facts.

When that answer is `allow` or `ask`, Pi and Claude Code make one more check before the command runs. `src/verifier.mjs` posts to the loopback verifier. `scripts/verifier-mcp.mjs` exposes the same client as MCP. The bridge reads each line with `src/verifier-input.mjs`, which rejects duplicate keys, trailing data, and non-finite numbers, and checks the arguments against the checked-in input schema before the call is forwarded. A verdict other than `pass`, or no usable reply, blocks the command. The same client reads commands, manifests, and config snippets out of a reply and out of a report (`src/verifier-proposals.mjs`). `deny`, `redirect`, and `block` are not sent. The CLI's own `kubectl get` calls are not sent. In a report, a retryable `repair` on the model's answer goes back to the model with structured findings, at most `maxRetries` times (default 1): `summarizeWithRepair` in `src/llm.mjs` runs the loop, `src/verifier-repair.mjs` holds the pure parts, and `src/triage.mjs` wires them. With `--cite`, `triage` and `health` also ask the verifier for `lookup_kb` and, for an incident with a `symptom` id, `plan_diagnostics` and `lookup_fact_frames` (`src/evidence-lookup.mjs`, `src/evidence.mjs`). The service can serve an overlay of your own runbooks and memory skills, staged by `scripts/verifier-start.mjs` through `src/verifier-overlay.mjs`, on loopback only. See [Verifier](verifier.md).

## Guarded diagnostic chains

Triage often runs the same three to six reads in a row, and Pi pays one model turn for each. `src/diagnostic-plan.mjs` runs such a chain itself. A plan is a small tree of at most 8 nodes. Each node is one literal read command, or one MCP read tool call, and each node after the root names its predecessor and a guard over that predecessor's receipt (`return_code`, `stdout_contains`, `stdout_equals`, `stderr_empty`, `json_equals`). After a step, the harness evaluates the guards of its successors on the scrubbed receipt. When exactly one holds, it runs that node with no model turn in between. When none holds, when more than one holds, at the step or byte bound, or on a failure, it stops and returns the receipts.

Nothing in a plan can change a cluster. Before every node, `enforceShell` or `enforceTool` must answer `read` and `allow`, and for a command the verifier must answer `pass` for that exact argv. Any other answer stops the plan, and that node does not run. A command runs as a list of words with no shell. Arguments are literal: `${...}`, `{{...}}`, `$(`, a backtick, or a line break refuses the whole plan as `CONTRACT_VIOLATION`, so cluster output never becomes part of a later command.

The harness writes a plan from a runbook's Check commands or from the collectors `plan_diagnostics` names. `node src/cli.mjs diagnose` (`src/diagnose.mjs`) runs one such plan for one environment with no model in the loop, under the loop lock. See [The diagnose command](pi.md#the-diagnose-command). All nine collectors of the pinned ontology have a read (`ONTOLOGY_COLLECTOR_COMMANDS`), so all five causal symptoms have a plan: eight collectors are one namespaced `kubectl get` each, and `inspect-schema-compatibility` is a `GET` on the environment's Schema Registry (`probeSubjectCompatibility` in `src/registry.mjs`). None runs `kubectl exec` and none reads a Secret. A collector that needs `--group` or `--subject` and did not get it is skipped, never guessed. A read that exited 0 counts as observed only when `verifyCollectorReceipt` finds the collector's own telemetry in it, bound to the environment's namespace, Kafka name and parameters. With `KAFKA_SRE_PI_DIAGNOSTIC_PLAN=1`, the Pi extension also accepts one that the model writes. See [Guarded diagnostic chains in Pi](pi.md#guarded-diagnostic-chains). Each step that ran leaves a `certified-native-substitution/v1` line. See [Substitution records](audit.md#substitution-records). The module is not a copy of an upstream package, and it never rewrites a plan, a prompt, or the ontology.

## What a tick does

1. Load `config/schedules.json` and `.state/schedules.json`.
2. Keep schedules whose `every` interval has elapsed, or whose `dailyAt` slot in `timezone` (default `Europe/Warsaw`) is now and has not succeeded yet.
3. For each due schedule, build an incident with `source: schedule`, the schedule's cluster, playbook, and text, and run the same triage path as `health`.
4. Resolve the environment name in `config/clusters.json` to a kube context, namespace, Strimzi Kafka name, optional `kafkaConnect` entries, and optional `schemaRegistryUrl`.
5. `kubectl get` the Kafka resource, pods labeled `strimzi.io/cluster=<kafka>` (or `strimzi.io/kind` when the name is empty), and events. Keep items for that Kafka. Redact, then summarize conditions, unready containers, and Warning events. For each `kafkaConnect` entry, also `kubectl get` the KafkaConnect resource (filtered to that name) and its KafkaConnector resources (labeled `strimzi.io/cluster=<name>`) in that entry's own namespace, which may differ from the Kafka cluster's, and summarize Ready, replica counts, connector state, and task state. A connector line names its Connect cluster (`name (connect-cluster)`), since names repeat across Connect clusters. A failed task's own `trace` (the worker's exception message and stack trace) is included, truncated to its first line. An environment with no `kafkaConnect` entries makes no extra calls.
6. For a GKE environment, read each broker's data-volume free space from Cloud Monitoring (Managed Prometheus `kubelet_volume_stats_*`; see [Broker disk space](how-to.md#broker-disk-space)), after listing the broker pods with `kubectl get`. A volume under the environment's minimum, or projected to be within `diskForecastHours` from the last six hours of growth, becomes a `Disk` finding and the report gains a Proposed actions section. A broker with no reading, or a check that cannot run, goes under Not checked.
7. `GET /subjects` when the probe is on and a URL is set.
8. Choose findings from lines that show `Ready=False`, a not-ready pod, a Warning, or a broker disk under its minimum.
9. Optionally POST the fact packet to the loopback model. Strip `<think>` blocks. On failure, keep the facts and record why the model was unused.
10. Render markdown. `When:` is Europe/Warsaw with a numeric offset.
11. Write the markdown to the outbox. Post Slack or Teams, or write an `.eml`, only for channels listed on that schedule.
12. Stamp the schedule id with the UTC timestamp when the report exists and `Cluster read` is not `unread`.

`triage --file` is the same path from step 4, with two differences. An `observed` object replaces steps 5 and 6 (a fixture has no cluster to ask about disk space) and sets `Cluster read` to `fixture`. The registry probe runs when the incident's `playbook` field is `strimzi-health`, when the playbook is `schema-registry`, or when `--probe-registry` is set. Text that only falls through to `strimzi-health` does not probe.

## Report

| Section | Source |
| --- | --- |
| What was reported | Incident or schedule text, unchanged |
| Observed | Summarized kubectl JSON, plus registry lines |
| Findings | Failing Ready conditions, not-ready pods, Warning events |
| Proposed actions | Only when there are any, for example a broker disk under its minimum |
| Cited | What `lookup_kb` or `lookup_fact_frames` returned, with version, conditions, and relative source. Filled only with `--cite`. See [Evidence labels](verifier.md#evidence-labels) |
| Hypothesis | A line for each required collector or record condition that was not observed, as `Insufficient live evidence — run <read-only check> first`. Unverified |
| Not checked | A fixed sentence for the playbook, plus kubectl or config errors, a contract violation, and any lookup that was not answered |
| Model | Restatement, or the reason it was unused |

`Cluster read` is `fixture`, `live`, or `unread`. Playbooks are `consumer-lag`, `schema-registry`, `pod-not-ready`, and `strimzi-health`. See [How a playbook is chosen](how-to.md#how-a-playbook-is-chosen).

## Where facts may go

| Data | Default | Leaves the machine when |
| --- | --- | --- |
| Environments: kube context, Kafka name, registry URL, trust | `config/clusters.json`, gitignored | You copy the file somewhere else |
| Schedule and channel list | `config/schedules.json`, gitignored | You copy the file somewhere else |
| Report, including incident text and up to 15 subject names | `outbox/*.md` | `deliver` includes `slack` or `teams` and the webhook is allowed, or you send the `.eml` yourself |
| Slack DMs, @mentions, and thread replies | `outbox/slack-*.md` drafts, `Status: not sent` | You paste a draft back into Slack yourself |
| Last success time | `.state/schedules.json` | You copy the file somewhere else |
| Verifier overlay: copies of `runbooks/` and chosen memory skills | `.state/verifier-overlay/`, gitignored, served on loopback | You copy the folder, or a local process reads the loopback port |
| Action log, infra and architecture decisions, flags, skill proposals, agent notes | `memory/`, gitignored. Actions are `memory/actions/<YYYY-MM>/log.jsonl` | You copy the directory somewhere else |
| Model prompt | POST to a loopback `/chat/completions`, or `/v1/messages` for `api: anthropic` | `LOCAL_LLM_ALLOW_REMOTE=1` and the URL is not loopback |

Webhook posts set `redirect: "error"`. The model call does too. Webhook URLs are read from the environment and are not written into the report.

The collector's argv is fixed. Incident text is interpolated into the markdown and the model packet only.

See [Memory architecture](memory-architecture.md) for how `memory/`, `outbox/journal/`, and `outbox/audit/` separate concerns, how the journal timeline reads them, and how `memory recall` searches the local index (`#20`).

## Failure classes

`src/failure-classifier.mjs` labels a failed read before the report is written. `TEMPORARY` (HTTP 429, 502, 503, 504, a timeout, or throttling) is tried again at most twice more, then named under Not checked. `NEEDS_HUMAN` (HTTP 401 or 403, Kubernetes Forbidden, an expired kubeconfig or OIDC token, or `ECONNREFUSED` on a required local service) stops immediately. `BAD_ARGUMENTS` (HTTP 400, 404, or 422, an unknown resource, CRD, or namespace, or an invalid flag) stops and keeps the error text. `CONTRACT_VIOLATION` (unparseable JSON, a missing status field, a Kubernetes list with `metadata.continue` set, or a configured Kafka or KafkaConnect name that matches 0 items with no API error) stops, shows under Not checked, and writes a scrubbed packet under `outbox/failures/` plus a `memory flag --kind gap` that points at it.

The same module is used by `src/k8s.mjs`, `src/registry.mjs`, `src/connect.mjs`, `src/disk.mjs`, and `src/verifier.mjs`. Triage writes the packet. Pi's verifier tool (`scripts/verifier-mcp.mjs`) does too, through `runPiTool`. The running process does not edit its own source. A contract break is a packet for a person to fix on a branch. See [When a read fails](how-to.md#when-a-read-fails).

A non-empty `metadata.continue` means the list was partial, so that part is not reported as a complete healthy read. The status fields are the ones pinned in `tests/collector-corpus.test.mjs` against `tests/fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/`. When `KAFKA_SRE_SANDBOX_WORKDIR` is set, the packet stays inside that directory. The text goes through `src/scrub.mjs` first.

## Write gate

`src/policy.mjs` classifies a call: kind `read`, `confirm`, `deny` or `block`, and an `actionClass` of `read`, `write` or `destructive`. Anything not known to be a read or a write is destructive. A `deny` from the policy is kept by `decide` even when trust is allow-all. `src/environments.mjs` (`decide`) turns that into one answer, the `action`, in this order:

1. A forbidden call is `block`, at every trust level. A policy `deny` stays `deny`.
2. A read is `allow`.
3. A write or destructive call without fresh ownership evidence is `deny` (a hold), at every trust level, and also when no environment is configured.
4. With fresh evidence, a call that someone else owns is `redirect`. A `--raw` change whose path names no resource has no owner to name, and is `deny`.
5. Otherwise trust decides: `read-only` is `deny`, `ask` is `ask`, and `allow-all` is `allow` for a write and `ask` for a destructive call.

| Action | Meaning | `gate` exit |
| --- | --- | --- |
| `allow` | Run it. | 0 |
| `ask` | The operator approves that call first. Pi uses its confirm dialog and refuses without a UI. Claude Code raises its own prompt. | 1 |
| `deny` | Refused: `read-only` trust, or ownership evidence that is missing or stale. | 1 |
| `redirect` | Refused: the reason names the owner's change path (the owning custom resource, or a pull request in the GitOps repository). The invariant is `ksre:ownership-invariant/R2` for a PersistentVolumeClaim, `R3` for a Strimzi custom resource or a file on a GitOps-managed environment, `R4` for a StatefulSet and `R5` for a StrimziPodSet. | 1 |
| `block` | Secrets, credentials, exec, or shell chaining. Nothing unlocks it. | 1 |

The result also carries `kind` (`read`, `allow`, `confirm`, `deny` or `block`), `actionClass`, `trust`, `environment`, `ownership` (`missing`, `stale` or `fresh`) and, for a redirect, `redirect: { invariant, target }`. The hook and the Pi extension map `allow` to run, `ask` to a prompt, and everything else to a refusal with the reason. None of them holds a second copy of the trust logic.

`config/clusters.json` is a list of environments (`environments`, or `clusters` as an alias). Each entry is one kube context, one Strimzi Kafka name, an optional registry URL, bootstrap servers, and MCP server ids, plus `trust`: `read-only` (the default), `ask`, or `allow-all`, and an optional `ownership` block (`verifiedAt`, `gitopsManaged`, `gitopsController`, `maxAgeDays`) that records when the operator last confirmed who owns the cluster's resources. No block, or a block older than `maxAgeDays` (default 30), is missing or stale evidence. kubectl and helm match on context and namespace. Kafka admin CLIs match on `--bootstrap-server`. MCP tools match on the server id. A target that matches nothing uses the strictest trust and the worst ownership evidence in the file. How the answers are checked against the shared safety ontology is in [Drift check](drift.md).

Reads for `kubectl` and `oc`: `get`, `describe`, `logs`, `top`, `api-resources`, `api-versions`, `explain`, `version`, `cluster-info`, `diff`, `wait`, plus `auth can-i` and `auth whoami`. `rollout status` and `rollout history` are reads too. Other `auth` subcommands, including `reconcile`, are destructive. `helm` list, `ls`, status, get, history, show, search, version, env, and `helm repo list` are reads. Kafka admin binaries are reads when the argv includes `--list`, `--describe`, `--verify`, or `--bootstrap-server`, and none of the write flags (`--create`, `--delete`, `--alter`, `--reset-offsets`, `--execute`, and the others in `src/policy.mjs`). A write flag wins.

A write is a kubectl verb such as `annotate`, `label`, `patch`, `apply`, `scale` or `rollout restart`, a `helm install`, `upgrade` or `rollback`, a Kafka `--create`, `--alter`, `--add-config` or `--add`, or an MCP tool named for `register`, `create`, `update`, `alter`, `pause`, `resume`, `restart` or `approve`. Everything else that is not a read is destructive: `delete`, `drain`, `helm uninstall`, Kafka `--delete` and `--reset-offsets`, any call with `--force`, and any MCP tool not on the read list. The class of an MCP tool is inferred from its name, so a tool that is not on the read list is treated as destructive.

`block` covers Secrets and `--raw` paths under `/secret` or `/secrets`, `kubectl config`, `--token`, `--password`, `exec`, `debug`, `attach`, `cp`, and shell metacharacters.

MCP reads are tool names, after the `mcp__server__` prefix, that start with `list_`, `get_`, `describe_`, `export_`, `compare_`, or `check_`. A write word in the name (`register`, `delete`, `update`, `add_`, `stop_`, and the others in the policy file) makes it a write or destructive call even if the name also starts with `get_` or `list_`. The verifier is not any `check_` leaf. Its server is `kafka-sre-verifier` (the spelling `kafka_sre_verifier` is the same server) and its eight leaves are exactly `check_action`, `plan_diagnostics`, `check_config`, `check_manifest`, `check_command`, `lookup_fact_frames`, `lookup_kb`, and `evaluate_risk`. The environment file must bind that server on exactly one environment, or a verifier read is denied as absent or ambiguous. A reserved leaf on any other server, a verifier-like impostor, a leaf that contains `__`, or any other leaf on the verifier is `deny`, including under allow-all. `check_compatibility` on `schema_registry` stays a read. `lookup_fact_frames`, `lookup_kb`, and `evaluate_risk` are reads only as those exact leaves on that server: after the argument scan a bad argument is `block`.

## Pi files

| Path | Role |
| --- | --- |
| `.pi/settings.json` | `defaultThinkingLevel` `off` |
| `.pi/APPEND_SYSTEM.md` | Extra system prompt: quote tool output, sort statements under Observed, Cited, Hypothesis, and Not checked, keep Secrets out of replies, throttle 0 is tight |
| `skills/*/SKILL.md` | The one set of skills for every harness: the CLI driver, Strimzi health, consumer lag, schema change, incident triage, loops (defining checks, follow-ups and alerts), the knowledge base (what to record, where, and how), runbooks (finding by finding: read-only checks, what it means, what the operator changes), gitops-remediation (a manifest change as a pull request, through `propose`), and `no-ai-slop` (how to write a reply, from a third party under the MIT license; see its `SOURCE.md`). `.pi/skills` and `.claude/skills` are links to it |
| `.claude/settings.json`, `scripts/claude-gate.mjs` | Claude Code's `PreToolUse` hook: the same policy as the Pi extension, through `src/gate-hook.mjs`, failing closed. An `ask` answer ends with a `Risk:` and a `Solves:` line |
| `.pi/mcp.json` | Schema Registry viewer and brokers image, both `enabled: false`, and the bridge to the loopback verifier (`scripts/verifier-mcp.mjs`) |
| `.pi/extensions/write-gate.js` | `tool_call` and `user_bash` hooks into `policy.mjs`; Pi's own `edit` and `write`, and any tool it does not know, are an `ask`. Each question it asks ends with a `Risk:` and a `Solves:` line. A reply that holds one `<ASK_OPTIONS>` block has every option checked, scored and ranked before it is shown. With `KAFKA_SRE_PI_DIAGNOSTIC_PLAN=1`, it also runs a guarded diagnostic chain |
| `examples/models.ollama.json` | Copy or merge into `~/.pi/agent/models.json` |
| `AGENTS.md` | Short rules loaded with the project |

Brokers stay disabled until their environment is known. `kafka-sre-agents` is not integrated.

## Sandbox

`sandbox check`, `sandbox run`, and `sandbox build` (`src/sandbox.mjs`, also `scripts/sandbox-run.mjs`) rehearse a command without touching the operator's outbox, memory, or state. The workdir is a fresh directory unless `--workdir` is set. Inside it, `KAFKA_SRE_SANDBOX=1`, `KAFKA_SRE_SANDBOX_WORKDIR` points at that directory, and `KAFKA_SRE_NO_DELIVERY=1`. With the workdir variable set, the CLI's default `--outbox`, `--memory`, and `--state` paths resolve under it. With delivery locked, `src/channels.mjs` and the CLI refuse Slack, Teams, and email. The cluster file copied into the workdir has every environment's `trust` set to `read-only`, and `KAFKA_SRE_CONFIG` points at that copy so Pi, Claude Code, and the OpenCode launcher see the same clamp.

The second layer is the containment. `auto` tries Seatbelt, then docker, then podman on macOS; bwrap, then podman, then docker on Linux; docker, then podman elsewhere. An explicit `--backend` that is missing is a refusal. There is no unsandboxed retry. `--network none` is the default: Seatbelt denies the network, bwrap uses a new network namespace, and a container is started with `--network=none`. `--network loopback` is enforced only by Seatbelt. bwrap and containers refuse it, because they cannot tell the host's loopback from a shared network namespace. `--network host` is an explicit opt-in and is not described as isolated. See [Sandbox](sandbox.md).

## Module map

| Module | Role |
| --- | --- |
| `src/cli.mjs` | Argv, commands, state file |
| `src/broker-mcp.mjs` | Optional gated loopback reads of Kafka broker inventory, replication and group offsets |
| `src/broker-receipt.mjs` | Broker identity, freshness and lag checks for diagnostic receipts |
| `src/triage.mjs` | One incident to a report object |
| `src/webhooks.mjs` | Opt-in Grafana, PagerDuty and Alertmanager receiver: authenticate, map to one cluster, one local read-only triage report |
| `src/chat-intake.mjs` | Opt-in intake from a chat channel, without a word about the product: config, one cursor for each channel, catch-up, gaps, the alerts that wait for a source, and the manual-review list. A confirmed alert goes to the same store and triage as a webhook |
| `src/slack-intake.mjs` | The Slack side of it: Socket Mode as a wake-up, `conversations.history` as the record, and which message is from a pinned publisher. It cannot post |
| `src/alert-sources.mjs` | Which alert a message names, and one read-only GET to the provider API in the local config to confirm it |
| `src/k8s.mjs` | Three kubectl gets, redaction, one-line summaries |
| `src/failure-classifier.mjs` | TEMPORARY, NEEDS_HUMAN, BAD_ARGUMENTS, and CONTRACT_VIOLATION, plus the scrubbed failure packet |
| `src/registry.mjs` | `GET /subjects` |
| `src/llm.mjs` | Loopback check, one completion, think-tag strip |
| `src/report.mjs` | Playbook, findings, markdown |
| `src/schedule.mjs` | Which ids are due; stamp on success |
| `src/sandbox.mjs` | Ephemeral workdir, delivery lock, read-only trust, and Seatbelt, bwrap, docker, or podman containment |
| `src/time.mjs` | `every`, `dailyAt`, Warsaw formatting |
| `src/channels.mjs` | Outbox, Slack, Teams, `.eml` |
| `src/slack.mjs` | Poll DMs and @mentions, draft a reply, do not post it |
| `src/clusters.mjs` | JSON load and environment lookup |
| `src/environments.mjs` | Trust levels and which environment a command hits |
| `src/policy.mjs` | Shared allow / confirm / block rules |
| `src/verifier.mjs` | Loopback client for the eight verifier tools |
| `src/verifier-input.mjs` | Strict JSON decoder and schema check for MCP verifier arguments |
| `src/provider-argument-guard.mjs` | Strict JSON parser and schema validator for raw provider tool-argument strings. Pi collects raw event.data fragments per turn and tool call during provider_stream_event and validates the assembled arguments at assistant message_end or tool_call. Before execution, the verifier call ID, tool name and supplied input must match a passing result. A refused call does not stick for a later tool. Pi 1.7.0 registration comes from `getAllTools()` (`name`, `parameters`, `namespace.aliases`, `sourceInfo`; `label` is optional), where the matching `getAllTools()` record requires a top-level `description` equal to `VERIFIER_TOOL_DESCRIPTIONS[leaf]` or `MCP tool ${leaf} from server ${alias}`. The `.mcp.json` server `description` is optional. A missing or unverifiable registration denies the verifier call |
| `src/verifier-overlay.mjs` | Stages `runbooks/` and memory skills as the overlay, and builds the launch command |
| `src/evidence.mjs`, `src/evidence-lookup.mjs` | The Observed, Cited, Hypothesis, and Not checked rules, and the `--cite` lookups |
| `src/gitops.mjs` | The `propose` command: the decision order, the preview, the one question for a person, and the bundle and local branch it may create. A verified proposal also gets a companion rollback (reversibility judged both ways on the strict YAML trees of both files, the inverse checked with a second `check_manifest`, bound to targets, both hashes and the `--repo` HEAD) and one to three read-only `kafka-sre diagnose` post-checks from the pinned ontology's symptoms, chosen from the resources the change touches in any document order, with a coverage line when they cover only part of it, which are never run here and earns no observed credit |
| `src/unified-diff.mjs` | A unified diff of two texts, and its line counts, for a proposal |
| `src/risk-judge.mjs` | The optional risk judge: when to ask `evaluate_risk`, and how its answer can move `allow` to `ask` and never lower a word |
| `src/option-scorer.mjs` | Risk % and Solves % for an option an operator is asked about: a rule floor under Risk, an evidence ceiling over Solves, and two optional model backends that can only raise the first and lower the second. A decision in force that the option goes against lifts the floor to 65% and holds Solves at 15%, and a past incident is named by its id. No network call by default, and none off the machine in a sandbox rehearsal |
| `src/option-calibration.mjs` | What the option scorer's calibration is allowed to be: the limits of `probeConcurrency`, `uncertaintyBand` and a calibration file, the strict schema of that file, its bounded read, the transform (`sigmoid(a * logit(p) + b)` or a temperature), and the closed list of ten fallback reasons. A leaf module: Node built-ins only |
| `src/option-eval-config.mjs` | Reads `config/option-eval.json`: whether options are scored, which backend scores them, and the name of the environment variable that holds the backend's key. The file never holds the key itself |
| `src/option-eval-trace.mjs` | The hindsight record of a score that was shown: one `option-eval` line in `memory/traces/` and one row in `memory/actions/`, joined by `correlation_id` and `incident_id`. It holds counts, percentages and fixed words, never a label or a driver. For an entry that carries its structured option it also builds one checked candidate: a canonical key of what was proposed and where it pointed. The live surfaces (`options`, `propose --score`, Pi, the Claude Code hook) ask for hashed candidates: `hypothesis_sha256` and `target_sha256` in place of the words, with a `verb` and a `target_kind` from closed lists, a hash of the namespace, and the `environment` the write gate resolved for that one option. A GitOps option also gets `change_sha256`: the fingerprint of its whole manifest, or of the file a base and its diff lead to (`hashOptionChange`), or, for a diff with no base, the fingerprint of the diff (`hashOptionPatch`). `describeOption` screens every field of an option before it uses any: an option that holds a credential, a Secret, YAML that is not read, a getter, or a manifest beside a command or a tool call gets no candidate. `canonicalHypothesisKey`, `hashOptionHypothesis`, `hashOptionTarget`, `hashOptionNamespace` and `hashOptionKind` are the one canonicalizer and the hashes that both the row and `memory dream` use |
| `src/option-change.mjs` | What a GitOps option would change, as text that is screened and then fingerprinted. A leaf module: the scrubber and Node. `parseStrictYamlDocs` reads a strict subset of YAML (block and flow mappings and sequences, quoted keys and values, several documents, JSON) and refuses the rest: tags, anchors, aliases, merge keys, complex keys, directives, tabs in the indentation. `astHasSecret` finds a `kind` of `Secret`, `Secrets` or `SecretList` at any depth, however the key and the value are written. `manifestIsClean` and `diffIsClean` are the two screens. `applyUnifiedDiff` gives the file a diff leads to only when the diff applies to its base exactly. `hashOptionChange` (`ksre:option-change:v1`) fingerprints a whole manifest and `hashOptionPatch` (`ksre:option-patch:v1`) a diff with no base, so the two are never one value |
| `src/ask-options.mjs` | One `<ASK_OPTIONS>` block of one to five options: reads it, sends every option through the write gate and the verifier, pins a refused one at Risk 100% and Solves 0%, and ranks the rest. It runs none of them. Given the parameter scopes of a verified diagnose run (`observedScopes`), it credits each option only with the reads that are about what that option names |
| `src/options-drawer.mjs` | The dashboard's option comparison: what `POST /api/options` checks and answers (`validateOptionsBody`, `scoreOptionsRequest`) and the drawer the page shows it in. It checks and scores up to five options and does nothing else: no process, no file, no action row, no trace line. `src/dashboard.mjs` owns the route |
| `src/replay.mjs` | The `replay` command: recorded incident scenarios run against the options, diagnose, triage and propose code with no cluster and no network. Every read comes from the scenario, every request goes through a transport that refuses anything but plain http on this machine and every redirect, the verifier is a stand-in inside the process unless `--verifier-url` names a loopback one, and all files are kept in a temporary folder that is removed |
| `src/replay-otlp.mjs` | Opt-in OTLP JSON export of one reviewed synthetic replay: allowlisted tool names and outcomes, unique run ids, measured timings, and token counts only when the run recorded them. The file is written only to a temporary folder. A failed export does not change the replay verdict. Scores grant no authority |
| `src/audit.mjs` | The local, append-only audit log: one hash-only line for each gate, verifier and proposal decision |
| `src/memory.mjs` | Month action logs, decision journal, flags, skill proposals, agent notes |
| `src/memory-index.mjs` | The SQLite FTS index `memory recall` rebuilds from the files, including `memory/archive/` |
| `src/memory-traces.mjs` | Append-only, scrubbed session traces under `memory/traces/`, written by the CLI, Pi and the Claude Code hook, and the count-only eval rows beside them |
| `src/memory-dream.mjs` | `memory dream`: the cold archive, one-environment consolidation, the verifier gate, the citation lock, and the review inbox. It also judges `option-eval` rows against confirmed episodes (`calibrateOptionEvals`): one count for each evaluation, an outcome only on environment, incident, target and hypothesis, counts for each backend, and `decision-alternatives` candidates. A candidate is matched by hashing what the episode says and comparing, never by turning a hash back into words: one episode or none, the same resource of the same kind in the same namespace, and the same command by its canonical key. Two manifests for one resource are told apart by `change_sha256`: a line that names no revision is about neither. `memory dream apply` refuses an inbox entry that changed while the verifier was asked (`dreamItemRevision`) |
| `src/incidents-memory.mjs` | Human-confirmed episodes, and the match triage prints |
| `src/journal.mjs` | One file per environment and one for all of them, for a Warsaw day |
| `src/timeline.mjs` | `journal timeline` over actions, decisions, acknowledgements, notes, and audit |
| `src/loops.mjs` | Loops that follow another loop, and loops that alert |
| `src/checks.mjs` | The fixed read-only checks a loop may name |
| `src/disk.mjs` | Broker data-volume free space from Cloud Monitoring |
| `src/connect.mjs` | Runs the environment's own tunnel command from `config/clusters.json` |
| `src/link-path.mjs` | The one name of a file behind its symbolic links, also before the file exists, so that a link and its target share one lock |
| `src/lock.mjs` | One cluster-reading loop at a time, and a separate short lock for a state file that two processes write. A live process on this machine never loses that second lock |
| `src/withhold.mjs` | Says whether a field of outside text may hold a credential, so that chat intake and a webhook report withhold the whole field. See [What is withheld](chat-intake.md#what-is-withheld) |
| `src/withhold-cluster.mjs` | The same check for every string that a triage from chat reads with `kubectl`, names included |
| `src/chat-exit.mjs` | The way out of chat intake: every line, file, report, failure packet and error is checked here |
| `src/scrub.mjs` | Strips credential shapes before text is stored or shown. Every rule marks what it finds in the same text, and all marks are hidden. See [the scrubber](chat-intake.md#decisions) |
| `src/runbooks.mjs` | Loads runbooks and finds the one for a finding line |
| `src/runbook-executor.mjs` | Opt-in runbook executor for one normalized incident. An alert can match a runbook. It cannot grant permission. Execution stays off until that environment is enabled. The webhook receiver does not call it |
| `src/findings.mjs` | What a finding line is about, which ones match, and what changed |
| `src/briefs.mjs` | Dated copies of briefings under `outbox/briefs/` |
| `src/state-brief.mjs` | The state briefing written from what the checks found |
| `src/auto-brief.mjs` | The dashboard timer that writes that briefing when the state changes |
| `src/bundle.mjs` | The text bundle for one cause, from a read-only connector status |
| `src/dig.mjs` | Opens a terminal on the agent named in `config/dig.json` with that bundle |
| `src/debug.mjs` | Opens a loopback Pi chat with that bundle filled in, and does not send it |
| `src/knowledge-page.mjs` | The Knowledge pane for notes, flags, proposals, the journal, and briefs |
| `src/features.mjs` | Dashboard parts that stay off until `config/dashboard.json` turns them on |
| `src/models.mjs` | Which model answers, from `config/llm.json` and the saved choice |
| `src/style.mjs` | The writing rules sent with a model question |
| `src/slack-source.mjs` | Where the slack command reads messages, from `config/slack.json` |
| `src/gate-hook.mjs` | Claude Code's hook into the same write-gate answer, with fail-closed `.mcp.json` registration provenance verification for canonical verifier calls (shared by `src/ask-options.mjs` and `src/diagnostic-plan.mjs`) |
| `src/verifier-proposals.mjs` | Commands, manifests, and config taken out of a reply or a report |
| `src/prose-gate.mjs` | Model prose that is kept without a check (briefings, briefs, notes, journal summaries): commands, manifests, config, and forged verifier claims are removed |
| `src/model-guard.mjs` | The grounding check of the model's text in a report against the collected facts: a false all-clear, live state from an unread cluster, an identifier the run never held, an invented lag number, and (Check E) a Kafka property key the pinned catalogue does not hold or holds only for another Kafka version. Each finding has a closed code. No I/O and no network |
| `src/kafka-catalogue.mjs` | The pinned offline Kafka property snapshot (`src/kafka-catalogue.json`) that Check E reads, checked against its SHA-256 before use |
| `src/eval-telemetry.mjs` | The counts one triage, health, diagnose or options run adds to the eval telemetry |
| `src/evals-page.mjs` | The dashboard's read-only Evals page (`GET /evals`) and its overview chip, from bounded reads of recorded local files |
| `src/verifier-repair.mjs` | The repair loop's pure parts: no I/O and no network |
| `src/verifier-execution.mjs` | Asks the verifier before a kubectl, oc, helm, or Kafka command runs |
| `src/diagnostic-plan.mjs` | Read-only guarded diagnostic chains: the plan checks, the guards, the two locks in front of every step, and the substitution records |
| `src/diagnose.mjs` | The `diagnose` command: chooses the plan from a symptom, a runbook, a finding line or a plan file, previews it, and runs it under the loop lock |
| `src/risk-judge-config.mjs` | Reads the `riskJudge` switch in `config/verifier.json` |
| `src/ontology-pin.mjs` | The ontology version, commit, tag, digest and pin status this tree pins. Today that is the release v0.4.0 |
| `src/opencode-boundary.mjs` | The checks that must pass before OpenCode starts, and the shims in front of the CLIs |
| `src/dashboard.mjs` | Loopback status page: harness, models, loops, Jira, Slack drafts |

## Deliberately absent

No hosted LLM client. The only database is the SQLite file behind `memory recall` (`src/memory-index.mjs`), rebuilt from `memory/` and `outbox/journal/`. The only UI is `node src/cli.mjs dashboard` on `127.0.0.1`. Schedule state is one JSON file. Delivery state is the outbox. Pi owns its own session. OpenCode and Claude Code use `skills/kafka-sre/SKILL.md` to run the CLI. The CLI owns the clock.
