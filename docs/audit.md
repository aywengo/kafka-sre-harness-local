# Audit log

The harness keeps a local, append-only record of every gate and verifier decision it makes. It is a JSON Lines file for each month under `outbox/audit/`, which is gitignored with the rest of `outbox/`. It never leaves the machine and nothing in the harness reads it back.

Everything on this page describes the harness's own records under `outbox/audit/`, except the short section [The verifier's own records](#the-verifiers-own-records).

A line says that a decision was made, by which entry point, with which words, and a hash of what was asked. It does not say what was asked.

## Where it is written

`outbox/audit/YYYY-MM.jsonl`, with the month taken from the UTC timestamp of the record. The audit folder is created with mode 0700 and the file with mode 0600. Missing parent folders (such as `outbox/`, where reports land) are created with the default mode, and an audit folder that already exists keeps its mode.

The timestamp is always the real clock, and a `--now` flag does not move it.

The folder is chosen in this order:

1. `--audit <dir>` on the CLI.
2. The `KAFKA_SRE_AUDIT` variable. It is read by the CLI, the Claude Code hook, the Pi extension and the OpenCode shim. It is not in `.env.example`, because no program needs it to run.
3. For the CLI, `<outbox>/audit`, where the outbox is the `--outbox` value or `outbox`.
4. For the hooks (Claude Code, Pi, OpenCode), `outbox/audit` under the harness folder. The Pi extension also takes an `auditDir` option.

## What it never holds

No command, no argument, no tool input, no incident text, no proposal text, no reason, no message, no summary, no file path and no secret. Every string in a record is one of:

- a word from a closed list,
- an id that matches a fixed pattern and is not an opaque token,
- a SHA-256 hash,
- a timestamp.

A value that fails its check is replaced by `null` (or dropped from its list) and the name of its field is added to `withheld`. Fields that the writer does not know are ignored. Before a line is written it is checked once more: if it holds a synthetic marker, a PEM header, anything the secret scrubber would change, or is longer than 8192 bytes, a minimal record is written instead, with only `schema_version`, `timestamp`, `event`, `request_hash` and `withheld: ["record"]`.

The only trace of a request is its hash:

- A command is hashed as its text. A command given as a list of words (OpenCode, `gate` with several words) is hashed as its words joined by a space, so one command has one hash at every entry point.
- An MCP tool call, and any other named tool call, is hashed as the canonical JSON (keys sorted) of its name and its arguments.
- An incident is hashed as the canonical JSON of the incident.

## The record

One JSON object per line, in this order. Schema version 1.

| Field | Value |
| --- | --- |
| `schema_version` | `1` |
| `timestamp` | UTC, ISO 8601 with `Z` |
| `correlation_id` | `cor_` and 8 to 32 lower-case letters or digits, or `null`. A missing value is `null` and is not named in `withheld`. A value that fails the check is `null`, the name `correlation_id` is added to `withheld`, and the raw value is not written |
| `incident_id` | `inc_` and 2 to 60 characters from `A-Za-z0-9._-`, or `null`. The same keep and withhold rules as `correlation_id` |
| `event` | `gate`, `report` or `proposal` |
| `source` | `cli`, `claude-code`, `pi` or `opencode` |
| `tool` | `gate`, `triage`, `health`, `tick` or `propose` |
| `request_kind` | `command`, `mcp-tool`, `file-tool`, `incident` or `proposal`. `file-tool` is a Pi built-in tool that is neither a shell command nor an `mcp__` tool (`edit`, `write`, or one the gate does not know) |
| `request_hash` | `sha256:` and 64 hex digits |
| `environment` | the environment names the decision was placed in, joined with `, `, or `null` |
| `environment_matched` | `true` when an environment matched the target, `false` when none did and every configured one was considered, `null` when there is none |
| `collectors` | the read-only parts whose own reads answered, as `harness:collector/<part>`, at most 50, `[]` when none. A part that failed is not listed |
| `gate` | `action` (`allow`, `ask`, `deny`, `redirect`, `block` or `null`), `action_class` (`read`, `write`, `destructive` or `null`), `trust` (`read-only`, `ask`, `allow-all` or `null`), `ownership` (`fresh`, `stale`, `missing` or `null`), `redirect_invariant` (an id such as `ksre:ownership-invariant/R3`, or `null`) |
| `verifier` | `called` (an HTTP call was attempted; a transport error still counts, and it does not show that a service received the request), `reviewed` (a verifier decision was made, including a local refusal that sent nothing), `tool`, `verdict` (`pass`, `repair`, `block`, `escalate` or `null`), `claim_status` (`observed`, `cited`, `unverified` or `null`), `codes`, `rules` (ids, at most 12 each), `failure_mode` (`unknown-schema-or-version`, `malformed-reply`, `timeout` or `null`) |
| `judge` | `enabled`, `called`, `status` (one of the nine `details.judge.status` words of the verifier contract, or `null`) and `verdict` (`pass`, `warn`, `escalate` or `null`). With no judge, `{ "enabled": false, "called": false, "status": null, "verdict": null }` |
| `ontology` | `version`, `git_commit`, and `bundle_digest` of the pinned ontology |
| `verifier_commit` | the verifier commit this harness is configured to use. It is not read from the process that answered |
| `service` | the ontology identity the service returned: `pin_status` (`release`, `unreleased-commit` or `null`), `release_tag` (a `v0.3.x` tag or `null`) and `stale` (`true` when that identity is not the configured release). All three are empty when no reply was parsed. This is not `verifier_commit` |
| `final_verdict` | the gate word the caller acted on after the verifier, or `null` for a report |
| `operator` | `decision`: `approved`, `rejected`, `asked` or `not-asked` |
| `withheld` | the names of the fields whose value failed its check, `[]` normally |

`unverified` is a claim status. It is never a verdict and never a gate word. The gate has five words and the record holds no sixth.

`verifier.called` is true when the client attempted an HTTP call. A refusal made before fetch, such as a URL that is not loopback, leaves it false. A fetch that throws leaves it true. That includes a timeout and a loopback port where nothing is listening: the call was attempted, and that is not evidence a service received it. `verifier.reviewed` is true when the harness made a verifier decision, including a refusal it made locally without sending anything, and including an evidence lookup (`triage --cite`, `health --cite`) even when there is no model review. A report with a model check records that check's tool, verdict, rules and failure mode. `called` is true when that check attempted an HTTP call or a cited lookup did. `service` is the identity the check parsed, or the lookup's identity when the check parsed none. A report with no model check records the lookup's tool and verdict when that call was attempted. `final_verdict` is `block` when the verifier refused a command the gate had allowed or asked about. For an `ask`, `final_verdict` stays `ask`, and `operator.decision` says what happened to it.

`verifier_commit` stays the configured pin on every record. `service` is what the process that answered returned. An older process can carry the same ontology commit and digest with `pin_status: unreleased-commit` and no release tag. That reply is not accepted: the decision fails closed, `service.stale` is true, and `verifier_commit` is still the configured pin. A local refusal that never parsed a reply leaves `service` empty and `service.stale` false, unless a cited lookup parsed one.

`operator.decision` is `approved` or `rejected` where the harness saw the operator answer (Pi). It is `asked` where the question went to another program whose answer the harness does not see (Claude Code). It is `not-asked` everywhere else, including an `ask` that was refused because there was nobody to ask.

## Which decision points write

Each writes at most one record for one decision.

| Decision point | Records |
| --- | --- |
| `gate` on the CLI | Every call. `source: cli`, the verifier is not called. |
| Claude Code hook (`scripts/claude-gate.mjs`) | A call the gate does not allow, a command the verifier checked, and every MCP tool call. Not a plain allowed command the gate has no opinion on (`ls`), not a tool the gate skips (Read, Edit), and not an event that cannot be parsed. The gate's own word is kept even though the hook's answer is `deny` for a redirect and a block. |
| Pi (`.pi/extensions/write-gate.js`) | The same rule, in `tool_call` and `user_bash`. A Pi file tool (`edit`, `write`) or an unknown tool put to the operator is a decision, recorded as `request_kind: file-tool`. An `mcp__` tool stays `mcp-tool`. |
| OpenCode shim (`gateArgv`) | Every decision, including a refusal because the environments file does not hold. |
| `propose` | One `proposal` record for each run, before anything is written. See [A proposal record](#a-proposal-record). |
| `memory accept --force` | One `proposal` record when `--force` is what let a non-credential verifier finding through. `source` is `cli`, `tool` is `propose`, `request_kind` is `proposal`, `operator.decision` is `approved`, and `final_verdict` is `allow`. The request hash is the proposal text. A draft accepted with `--force` and no verifier finding writes nothing new. An unreachable verifier, a secret, or a credential refusal is not overridden, and writes no skill and no record. |
| `triage`, `health` and `tick` | One `report` record for each run: `request_kind: incident`, the incident hash, the environment, the collectors that ran, and the final verdict of the report's model check when it has one. |

A `collector` is listed when that read ran and answered: a Kafka, pod, event or Connect read through kubectl (Connect only where a Connect cluster is configured), the broker disk reading when it returned a value, and the registry probe when the registry answered. One successful call does not list the others. A part whose call failed is named in the report's gaps and left out of `collectors`, even when another part succeeded and the aggregate source is live. A fixture incident is data and runs none.

## A failed write changes nothing

If a record cannot be written, the decision, the exit code and the output stay as they were. The CLI and the Claude Code hook say `audit: not written` on stderr. Pi and the OpenCode shim stay silent when a record cannot be written. A Claude Code hook event that cannot be parsed is refused with a deny and leaves no record, because there is no request to hash. The Claude Code hook writes its record after it has given its answer, in a step that cannot change the answer.

## Append-only and local

The writer opens the file in append mode, without following a symbolic link and without waiting on a named pipe, checks that it is a regular file, and writes one line through that handle. A named pipe, a socket, a device, a directory or a symbolic link at the month path is not written, and the record counts as not written. The whole write is bounded by a timer of 2000 ms, so a write that never returns (a hung mount) is also not written, and the caller goes on. The Claude Code hook ends once the write settles or the bound passes. `gate` and `propose` print their answer and set their exit code as usual when the bound passes. The process itself can stay alive until a stuck write returns, and a write that finishes after the bound can still add its line. The module has no function that rewrites, truncates, renames or deletes a file. Nothing is sent anywhere. Rotate or remove old months yourself; the harness will not.

Read it as one JSON object per line:

```sh
node -e 'for (const l of require("fs").readFileSync(process.argv[1], "utf8").split("\n")) if (l) console.log(JSON.parse(l).final_verdict)' outbox/audit/2026-12.jsonl
```

or with `jq -c . outbox/audit/2026-12.jsonl`.

## The planned cloud audit schema

A later cloud service is planned to hold an audit event with a timestamp, a request hash, the tool or endpoint, the bundle and ontology versions, the matched rules and the final verdict. The fields above use those names and carry the same facts: `timestamp`, `request_hash`, `tool`, `ontology` with its bundle digest, `verifier.rules` and `final_verdict`. Apart from the last section, this page describes only the local file. The harness does not call that service, does not send a record to it and does not depend on it. A record is a complete line on its own, so the file can be read or shipped later by something else without changing the harness.

## A proposal record

`node src/cli.mjs propose` (see [GitOps proposals](gitops.md)) writes one record for each run, whether or not anything was created:

| Field | Value |
| --- | --- |
| `event`, `source`, `tool`, `request_kind` | `proposal`, `cli`, `propose`, `proposal` |
| `request_hash` | The proposal id: the hash of the environment, the path, the proposed text and the current text. The text itself is never stored. |
| `environment`, `environment_matched` | The environment name, only when the config knows it. An unknown name is operator free text, so `environment` is `null`, and so is `environment_matched`. |
| `gate` | `action` is the word the run ended on (`allow`, `ask`, `deny`, `redirect` or `block`; a run that asked for `--bundle` or `--repo` on a verified proposal is `ask`). `ownership` is `fresh`, `stale` or `missing` when the run got that far, and `redirect_invariant` is set for a kind the operator owns. |
| `verifier` | The `check_manifest` answer: `called`, `reviewed`, `verdict`, `claim_status`, `codes`, `rules` and `failure_mode`. `called` is false when no HTTP call was attempted. `reviewed` is false when the run stopped before the verifier. |
| `judge` | `enabled`, `called`, `status` and `verdict` of the optional [risk judge](verifier.md#risk-judge). With the judge off, or not asked, it is the not-enabled shape. The judge's rationale is never written. |
| `final_verdict` | The same word as `gate.action`. |
| `operator` | `decision` is `approved` or `rejected` when a person answered the one question, and `not-asked` otherwise. |

The line is written before any file or branch is created. If the line cannot be written, the run says `audit: not written` on stderr, and an approval is not acted on: nothing is created. A run that did not ask for a write is unchanged by a failed audit write.

A record holds no manifest, no diff, no path, no summary and no branch name.

## The verifier's own records

The launcher (`node scripts/verifier-start.mjs`) passes `--audit-log`, so the verifier writes one structured record for each verification call to its own stderr. Those records follow the verifier's own audit record v1 ([`docs/audit-v1.md`](https://github.com/aywengo/kafka-sre-verifier-mcp/blob/c24f6f5e7ecdb19789e5997e9824216c3ee01519/docs/audit-v1.md) in kafka-sre-verifier-mcp), have no `event` field, and use the service's tool names and verdicts (`check_manifest`, `pass`, `repair`) rather than gate words. They hold hashes, closed words, rule and code ids, versions and timestamps, and no command, manifest or path. They go to the terminal that ran the launcher and are kept nowhere unless you redirect stderr, and the same stderr also carries the service's ordinary log lines. The field table, "What it never holds", and every other part of this page describe only the harness's records under `outbox/audit/`.
