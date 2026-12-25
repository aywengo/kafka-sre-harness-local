# Verifier

Pi and Claude Code ask a loopback verifier before a `kubectl`, `oc`, `helm`, or `kafka-*` command runs, and before a command, manifest, or config in a reply is left as advice. The service is [kafka-sre-verifier-mcp](https://github.com/aywengo/kafka-sre-verifier-mcp) at `9e03b0069d5fb3f791147c8a3d3d2d2713949e93` (the merge of pull request 22, which moves the service to ontology 0.4.0; it is a commit, not a tagged release). This repo does not copy that code. It speaks HTTP to `127.0.0.1` only. The OpenCode shims ask it before a command too, but OpenCode's replies are not checked.

Start it with the launcher. It serves your own runbooks and memory skills to the lookup tools (see [Overlay](#overlay)):

```bash
node scripts/verifier-start.mjs
```

`npm run verifier` is the same command. The launcher binds the host and port of `KAFKA_SRE_VERIFIER_URL` (`127.0.0.1`, or `::1` when the URL says so, never another address) and needs `uvx` on the path. To start the service by hand without the overlay, bound to loopback:

```bash
uvx --from git+https://github.com/aywengo/kafka-sre-verifier-mcp@9e03b0069d5fb3f791147c8a3d3d2d2713949e93 kafka-sre-verifier-mcp --transport http --host 127.0.0.1 --port 8765 --audit-log
```

Add `--overlay-dir <folder>` to serve a folder of your own, or `--bundle-dir <folder>` to serve a public knowledge bundle. The launcher passes `--audit-log` and `--overlay-dir`, and the four judge flags only when you switch the judge on (see [Risk judge](#risk-judge)). `--audit-log` makes the verifier process write one structured audit record for each verification call to its own stderr. Those records are the verifier's own, with their own shape, and are not the harness records in `outbox/audit/` (see [The verifier's own records](audit.md#the-verifiers-own-records)).

The default is `http://127.0.0.1:8765`. `KAFKA_SRE_VERIFIER_URL` replaces it and must be `http` on `127.0.0.1`, `localhost`, or `::1`, with no user, password, or path. `KAFKA_SRE_VERIFIER_TIMEOUT_MS` is the wait, from 50 to 30000, default 3000. An empty value leaves the default. A URL that is not loopback is not called.

If that process is down, Pi and Claude Code refuse the command, and so does every OpenCode shim. `node src/cli.mjs gate` does not call the verifier. It only prints the write-gate action. The CLI's own reads, including triage and health, do not call it either. `triage --cite` and `health --cite` do, for the knowledge-base lookups (see [Evidence labels](#evidence-labels)). A report also does, when the model text or a proposal line contains a command, a manifest, or a config, and it may ask the model once more first (see [Repair loop](#repair-loop)). `--no-llm` has no model text to check. OpenCode has no hook and no reply review, so a suggestion there is not checked. A command OpenCode runs is checked only when it goes through a shim (see [OpenCode](opencode.md)).

## Tools

`.pi/mcp.json` and `.mcp.json` start `node scripts/verifier-mcp.mjs`. That process registers eight tools and forwards each call: five checks, two read-only lookups, and the optional secondary risk evaluator.

| Tool | Route | What it checks |
| --- | --- | --- |
| `check_action` | `POST /v1/check-action` | A proposed mutation, with the evidence for its preconditions. Published in the pinned contract. A broker restart must name `target.kafka_cluster` (see [Action preconditions](#action-preconditions)). |
| `plan_diagnostics` | `POST /v1/plan-diagnostics` | Read-only collectors for one symptom. Published. No `gate_context`. |
| `check_command` | `POST /v1/check-command` | A kubectl, helm, or Kafka command. The body field is `command` (a string or an array of strings). |
| `check_manifest` | `POST /v1/check-manifest` | A manifest file or a YAML block. The body field is `manifest_yaml`. |
| `check_config` | `POST /v1/check-config` | A config snippet, including helm `--set`. The body fields are `scope` (`broker`, `topic`, `producer`, `consumer`, or `connect`) and `config`. |
| `lookup_fact_frames` | `POST /v1/lookup-fact-frames` | Conditional fact frames for a `component`, a `config_key`, or a `symptom`. Read-only. Published. See [Knowledge-base lookups](#knowledge-base-lookups). |
| `lookup_kb` | `POST /v1/lookup-kb` | Ranked retrieval over the same records for a `query`. Read-only. Published. |
| `evaluate_risk` | `POST /v1/evaluate-risk` | An optional, strictly secondary review of a proposal that a deterministic check already passed. Published. Needs `gate_context`, the `deterministic_result` of that check, and the `proposal`. |

The pinned server implements all eight. This client sends `command`, `manifest_yaml`, or `scope` plus `config`, with `api_version`, `gate_context` (the two lookups send none), and the ontology pin. A reply is accepted only when the HTTP status is 200 and the body is the shared envelope from contract v1: `api_version` `"1"`, `tool`, `result` (verdict, violations, claim status, gate, contract version, bundle digest), a `details` object, `ontology`, and `grants_write_authority: false`. For these three tools, `details` carries `pinned_version`, `catalogue_commit`, and `findings`. A reply that is not that envelope fails closed. A status other than 200 fails closed, including a body that would otherwise be a pass. `kubectl --dry-run=server` and `--dry-run server` are refused here without caring about case, and are not sent. A kustomize directory is not sent, including one glued on as `-k./base`. A config snippet with no scope named by the command is checked as `topic`. Config pairs in a Kafka flag value are sent to `check_config` too: `kafka-configs --add-config` (scope from `--entity-type topics` or `brokers`, or from `--topic`, `--broker` or `--broker-defaults`; other entity types are not sent) and `kafka-topics --config` (scope `topic`). A value that cannot be read as `key=value` pairs is refused before anything is sent.

`evaluate_risk` answers `judge-not-enabled` (a `repair` on a proposal, a `block` on a tool call) unless the service was started with a judge. The client trusts its reply under its own rules, because the reply may carry what no other tool's may. A `result.judge` member is accepted only as `{action, note}` with the action `annotate` or `escalate`. `deterministic_verdict` may be `pass` while `verdict` is `escalate`, and only when the judge action is `escalate`. `claim_status` and `quarantined` may be absent. `details.judge` must be the closed object of the published output, with `requires_human_confirmation` true exactly when the verdict is `escalate`. The reply must keep the pinned ontology, the digest, `grants_write_authority: false`, and the request's `gate_context`. A reply weaker than the verdict of the request's `deterministic_result` (`pass`, then `escalate`, `repair`, `block`) is not trusted, so the review can keep or raise a verdict and never lower one. When that result said `block`, every envelope the client builds for the call (credential, unreachable, timeout, malformed, bad status, oversize, a reply that lowers) is `block` on either gate, where other tools give `repair` on a proposal. `gate_context` has no default: a call without exactly `proposal` or `tool-execution` is not sent. The wait is the normal timeout plus a judge budget, `judgeTimeoutMs` (50 to 30000, default 2000), because the service allows its own deadline plus the judge's. The proposal and the context are checked for echo in the reply, and the passed-through result is not. No reply of this tool permits execution, whatever its verdict.

### api_version

Each of the eight vendored input schemas in `src/verifier-schemas/` declares `properties.api_version` as `"type": "string"` and `"const": "1"`. That const is the one-character JSON string `1`. `lookup_kb` and `lookup_fact_frames` also set `"maxLength": 1` on that property. `check_action`, `check_command`, `check_config`, `check_manifest`, `evaluate_risk`, and `plan_diagnostics` leave `maxLength` off it. Enums whose values are words stay words.

A JSON caller sends that one-character string. The schema accepts `"1"`. It rejects a numeric `1`, the three-character literal `"1"` (a quotation mark, the digit, and a quotation mark), a space-padded `" 1 "`, and `null`. `node scripts/verifier-mcp.mjs` serves those schemas from `tools/list`. A call that fails the schema is refused inside the bridge, and nothing is sent over HTTP.

Quoted XML migration keeps the same JSON string. An XML tool-calling runtime can wrap the version in a second pair of quotes, and that three-character value is a different token from the JSON string `1`. The runtime has to parse the XML strictly, before this bridge sees the arguments, and pass the one-character string when the caller meant version 1. The six-tool allowlist is unchanged.

A call that leaves `api_version` out is still filled with `"1"` for the schema check in `scripts/verifier-mcp.mjs`. That missing-version default stays in that file. Missing-version policy and parser enforcement are tracked separately from this alignment.

## Ontology pin

kafka-sre-ontology `0.4.0` at the commit `97b7c5fec8ea7598efd30608c633089a6e914057`, bundle `sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232`. 0.4.0 is not a published release yet, so the pin is an unreleased commit: `pin_status` is `unreleased-commit` and `release_tag` is `null`. The client sends that version and digest on every call and refuses a reply on any other line. `0.3.0` and `0.2.0` are refused. A later 0.4.x build with a different commit or digest is refused until this pin moves. The ontology identity of a reply is compared exactly: `ontology.version` must be `0.4.0`, and the commit and the digest must be the pinned ones. A reply that names `0.4.1` beside the pinned commit, digest and pin status is refused with `verifier:rule/ontology-version-mismatch`. Only `result.contract_version` is held to the `0.4.x` line and not to the patch.

The same commit and digest can be served under two identities: as the unreleased commit, and later as the release cut from it. The handshake reads both forms. An unreleased identity must carry `release_tag` and it must be `null`. A release identity must carry a `v0.4.x` tag. A reply is accepted only from the configured identity, which today is `unreleased-commit` with `release_tag: null`. A well-formed identity that is the other one (for example `release` with `v0.4.0`) is a stale service and fails closed with `verifier:rule/stale-service`. An identity that is not well formed (an unreleased commit with a tag, a release with no tag or a tag of another line) fails closed with `verifier:rule/ontology-version-mismatch`. When 0.4.0 is released, the pin in `src/ontology-pin.mjs` moves to `release` with its tag, and nothing else in the handshake changes. A verifier of the previous pin answers with ontology 0.3.0 and is refused the same way: `triage --cite` and `health --cite` then say `The verifier ontology is not the pinned 0.4.x commit. Restart with the configured verifier.` The audit record keeps the configured verifier commit in `verifier_commit` and the identity the service returned in `service`. `unverified` is only `result.claim_status`. A verdict named `unverified` is a bad reply.

## Fail closed

| What happened | Before a command runs | In a reply or a report |
| --- | --- | --- |
| Verdict `pass`, claim not `unverified`, no violations | The write gate's `allow` or `ask` stands | The text is left as it is |
| `repair`, `block`, or `escalate` | `block`. The command does not run | A report may retry a `repair` first (see [Repair loop](#repair-loop)). What still fails gets the quarantine banner, with the required read-only check, or with what was observed when no check is missing (see [Action preconditions](#action-preconditions)). Not verified advice |
| Unknown ontology, bad digest, `0.3.0`, `0.2.0`, or the pinned commit under another identity | `block` | `repair`, claim `unverified` |
| Timeout, unreachable, a status other than 200, or a reply that is not the envelope | `block` | `repair`, claim `unverified`, quarantined |
| Secret, password, token, or a Secret manifest | `block`. The body is not sent | The body is omitted from the banner |
| `--dry-run=server`, `--dry-run server` (any case), `-k` or an attached `-k` directory, a missing manifest, helm `--set-json` or `--set-literal` that cannot be checked | `block` | `block` |

The write gate still runs first. `deny`, `redirect`, and `block` are unchanged and are not sent to the verifier. That includes the two workload redirects, `ksre:ownership-invariant/R4` for a StatefulSet and `ksre:ownership-invariant/R5` for a StrimziPodSet (see [Workload ownership](#workload-ownership)). A read through `sudo` or `ssh` stays `allow` when it is a read. A mutation through those wrappers stays `deny`. A Secret stays `block`. Exit 0 is still only `allow`, and only from `gate`. The verifier does not add a sixth word.

A command that is about to run is never retried. Anything short of a pass is still `block` there, in Pi (`tool_call`, `user_bash`) and in the Claude Code `PreToolUse` hook.

A command that was not checked cannot be shown as verified. The chat hook rewrites it (Pi) or stops the turn (Claude Code) with the verdict, the claim status, and the violation codes. "Verified and safe to run" does not survive a failed check.

## Action preconditions

`check_action` judges an action against the evidence the caller supplies. Ontology 0.4.0 tells three results apart that 0.3.0 reported as one missing precondition. The harness reads each from the shape of the verifier's own answer and words it differently. The wording never changes the outcome: nothing but a `pass` on tool execution runs.

| What the verifier says | Verdict | Claim status | What the harness says |
| --- | --- | --- | --- |
| `ksre:violation-category/precondition-failed`, rule `verifier:rule/precondition-failed` | `block` before a command runs, `repair` on a proposal | `observed` | The precondition was evaluated from the supplied evidence and does not hold. This is an `Observed:` statement. No read-only check is missing, so the abstention sentence is not written and nobody is told to run a check that already ran. |
| `ksre:violation-category/missing-precondition` (rules `missing-evidence`, `stale-evidence`, `missing-precondition`) | `block` or `repair` | `unverified` | A check could not be made. Each collector in `details.missing_collectors` or `details.stale_collectors` gets `Not checked: Insufficient live evidence — run <collector> first`. |
| Both of the above in one answer | `block` or `repair` | `unverified` | Mixed evidence. Each violation keeps its own code and rule, in the verifier's order. The observed failure is `Observed:`, the missing check is `Not checked:`, and a third line says the claim status of the whole result is `unverified`. |
| `ksre:violation-category/approval-required`, rule `verifier:rule/human-approval-required`, with `details.requires_human_approval: true` | `escalate` on both gates | `observed` | Every deterministic precondition passed and a person must approve. The harness fails closed: nothing runs, the option is not selectable, and no approval is taken from a model, a file or a flag. |

Where each one shows:

- The MCP bridge returns the envelope unchanged and adds a second text item with the `Observed:`, `Not checked:` and `Claim status unverified:` lines when the answer is one of these outcomes.
- The quarantine banner, the Pi and Claude Code refusals and `propose` add one fixed sentence to the verifier reason and use the label that fits (see [Repair loop](#repair-loop)).
- On the option card, an option the verifier answered with anything but `pass` is `[BLOCKED — not selectable]` at `Risk: 100%` and `Solves: 0%`, and its `Gate:` line carries the verdict, the claim status, the codes and rules, and the same sentence. `verifier_checked` in `options --json` is `true` only when the verifier itself gave that answer. It is `false` for a refusal the harness made on this machine and for a reply that failed closed.

`escalate` is accepted only as that one exact outcome: tool `check_action`, the one violation, claim `observed`, and the flag `true`. An `escalate` with claim `unverified`, an approval violation beside another one, an approval on another tool, or the flag on any other answer is not a reply of the pinned service and fails closed as `malformed-reply`.

The rest of `details` must agree with it, as the pinned service writes it (`preconditions_stage.py` and `check_action.output.json` at the pinned commit). An approval is accepted only when `missing_collectors` and `stale_collectors` are empty lists, `failed_precondition_count` and `unverified_precondition_count` are `0`, and `ownership` is there and `null`. The service clears ownership one stage before the preconditions, so an ownership object belongs to an ownership violation and never to an approval. A positive, negative, non-integer or missing count, a missing or stale collector, a missing list, a missing `ownership` member or an ownership object beside `approval-required` fails closed as `malformed-reply` on both gates: claim `unverified`, `block` before a command runs, `repair` and quarantined on a proposal. The same test (`cleanApprovalDetails` in `src/verifier.mjs`) guards the wording, so "Every deterministic precondition passed" is never said for such an envelope, also by a caller that reads the raw reply. The pinned ontology data gives the service no action whose deterministic preconditions can all pass while an approval is outstanding, so the pinned service does not answer `approval-required` today. The tests cover the path with a written envelope and say so (`tests/verifier-outcomes.test.mjs`). `tests/ontology-pinned.test.mjs` asks the real service and shows that an action that needs an approval is blocked earlier, never escalated.

### Kafka cluster binding

A broker restart names the Kafka cluster it is about in `target.kafka_cluster`, a DNS-1123 label. A request without it is refused as `verifier:rule/malformed-payload`. The ISR and broker-health evidence counts only when it is for that Kafka cluster. Evidence read from another Kafka cluster is ignored, so the action fails closed with `verifier:rule/missing-evidence` and the collector in `details.missing_collectors`, on both gates. A bad state of another Kafka cluster does not fail this one either. The harness has no caller of `check_action` of its own: the MCP bridge passes the request to the service as it is, validated against the vendored input schema in `src/verifier-schemas/`.

## Workload ownership

A StatefulSet and a StrimziPodSet that the Strimzi Cluster Operator manages are changed through the custom resource that owns them. Ontology 0.4.0 names both invariants, and the harness uses the same ids.

| Kind | Invariant | Change it through |
| --- | --- | --- |
| StatefulSet | `ksre:ownership-invariant/R4` | The owning Kafka custom resource, or its KafkaNodePool |
| StrimziPodSet | `ksre:ownership-invariant/R5` | The owning KafkaNodePool custom resource, or its Kafka custom resource |

The write gate answers `redirect` for `delete`, `deletecollection`, `patch`, `update`, `edit`, `scale`, `apply`, `replace`, `set` and `rollout` of either kind, in every spelling (`sts`, `statefulset/name`, `sps`, a `--raw` API path), once the ownership evidence is fresh. It does so before the verifier is asked. `annotate` and `label` are not redirected: the `strimzi.io/manual-rolling-update` annotation is the supported way to ask for a rolling restart. A read is a read. The gate reads no reconciler evidence, so it applies R4 to every StatefulSet, which is stricter than the ontology.

The verifier checks the same in `check_command`, `check_manifest` and `check_action`. With `context.ownership_observation` naming the Cluster Operator as the reconciler, a StatefulSet change is `repair` with R4 and `redirect_target` `ksre:resource/strimzi-kafka-cr`. With no reconciler observed it is `verifier:rule/ownership-unresolved`, a `block` before a command runs. A StrimziPodSet change is R5, with `ksre:resource/strimzi-nodepool-cr` or `ksre:resource/strimzi-kafka-cr` as the target when the parent is named. The harness sends no ownership observation with a command, so a StatefulSet command that reaches the verifier is refused as unresolved.

## Repair loop

A model answer in a report (triage, health, tick, slack, when a model is used) is checked as before. When the verifier's verdict on a command, config, or manifest in that answer is `repair`, the harness sends the verifier's structured findings back to the model, asks once more, and checks the new answer with the same deterministic verifier.

`maxRetries` is 1 by default and can be 0, 1, or 2. Anything else is refused, never clamped: the CLI exits non-zero before a model is called. Set it with `--max-retries <0|1|2>` on `triage`, `health`, `tick`, and `slack`, or with `KAFKA_SRE_VERIFIER_MAX_RETRIES` (the hooks read only the variable). Only `triage`, `health`, `tick`, and `slack` read `--max-retries`. They refuse a bad value first, before any file is read or model called, also with `--no-llm`. `gate` and every other command ignore the flag. One answer costs at most 1 + `maxRetries` model calls. Each verifier call waits at most `KAFKA_SRE_VERIFIER_TIMEOUT_MS` (default 3000 ms, from 50 to 30000).

| What happened | Retried? | Result |
| --- | --- | --- |
| `repair` the verifier itself gave, with no failure mode, not quarantined, no forbidden-operation or secret-exposure violation | Yes, up to `maxRetries` | The new answer is checked again |
| `block` or `escalate` | No | Fail closed |
| A `repair` that carries `precondition-failed` or `approval-required`, alone or beside a missing check | No. A rewrite of the reply changes neither the cluster nor a person's approval | Fail closed |
| A credential or secret hit | No. Nothing is sent anywhere | Fail closed |
| A verifier reason (a violation code or rule) that looks like a credential or an opaque token | No | Fail closed. The reason is withheld (see below) |
| Timeout, unreachable, a status other than 200, or a reply that is not the envelope | No, even with retries left | Fail closed at once |
| Several blocks in one answer, and any one cannot be retried | No block is retried | Fail closed |

What goes back to the model is, for each failing block, its kind (command, config, or manifest), the verdict, and for each finding the violation code, the rule, the offending key or flag name, the `alternative` (the closest valid key or flag), and the `redirect_target` (the owning resource), when the verifier gave them. Each field is checked against the pinned output-schema pattern first and dropped if it does not match. The previous answer, the failing block's text, and the verifier's messages and explanations are not sent. Feedback that looks like it holds a credential is not sent, and then there is no retry.

When a block still fails after the last retry, or was never eligible, the report drops it and puts one paragraph in its place:

1. `Unverified (claim status).`
2. `Blocked by the deterministic gate.`
3. `Verifier reason:` the verdict, claim status, violation codes, and rules, exactly as before. A rule may carry up to 200 free characters, so if the reason holds a credential or looks like an opaque token, it is replaced by `Verifier verdict <verdict>. The verifier's codes and rules were withheld because they held a credential or an opaque token.` That check is never retried, in a report, in the Stop hook, and in Pi. A finding's code is held to the same opaque-token test as its rule and name.
4. `Required read-only check:` one fixed sentence. The label is `Observed precondition failure:` when a precondition was evaluated and failed and no check is missing, and `Human approval required:` when only a person's approval is outstanding.
5. `This is not verified advice.`

`Unverified (claim status)` describes the block as advice. The verifier's own claim status for its finding, for example `cited`, is still printed unchanged inside the verifier reason. `unverified` is still never a verdict.

The read-only check sentence is written by the harness, not by the model and not by the verifier. For a config, it says to describe the current config and compare each key with the Kafka reference for the version in use. For a command, read the tool's built-in help and confirm each flag exists. For a manifest, read the live resource and its CRD schema. For a verifier failure, confirm the verifier answers on loopback and check again. For a credential, remove it and check again. For an observed precondition failure, it says that no read-only check is missing and that the change stays refused while the observed state is as it is. For mixed evidence, it keeps the missing check and adds that a precondition was also observed not to hold. For an outstanding approval, it says a person must approve and that nothing is run automatically. When the verifier gave a redirect target, the sentence also names the owner the change belongs to.

If the model does not answer the retry (down, timeout, empty), the first answer stays, with its block already replaced by the paragraph above.

The checker sees code fences, backticked text that starts with `kubectl`, `oc`, `helm`, or `kafka-*`, and a command line that starts with one of them, also when the line is indented, block-quoted, a list item, in bold or italic that wraps the whole line, or behind a path, a `VAR=value` assignment, `sudo`, `doas`, `env`, `command`, `nohup`, `timeout`, `xargs` or a shell with `-c`. It also sees a config with no fence when it is a pair in backticks (`` `min.insync.replicas=2` ``) or a line that is only `key=value` with a dotted Kafka key. A line that starts with `# ` is skipped as a comment. A command in the middle of a sentence with no backticks or in HTML, a manifest with no fence, and a key or command written in running prose are not seen. [The known limits](safety-eval.md#known-limits) list the exact shapes. So the retry is judged like this:

- The new answer has at least one check and every check passes: `repaired`.
- The new answer has at least one failing check: it is retried again, or it fails closed.
- The new answer has no command, config, or manifest at all, so there is nothing left to check, and it does not mention the failing key or flag: `withdrawn`. It is never `repaired`.
- The new answer has nothing to check but still names the failing key or flag (a substring of any name the verifier gave in any earlier attempt, up to 16): `fail-closed`. The last quarantined answer is kept in a report. Names shorter than 3 characters are not kept or matched.

A report whose model text had something to check carries `verification`: `maxRetries`, `retries`, `initialVerdict`, `finalVerdict`, `outcome` (`verified`, `repaired`, `withdrawn`, or `fail-closed`), and `timeoutMs`. The Model section ends with one line such as `Verifier: initial repair, final pass, retries 1 of 1, outcome repaired.` The action log row (`memory/actions/<month>/log.jsonl`) gets a `verifier` object with `retries`, `maxRetries`, `initial`, `final`, and `outcome`. A verdict of `none` means the text had nothing left to check. A report made with `--no-llm`, with a model that did not answer, or with a model answer that has no command, config, or manifest in it has no such line and no such field.

### In Pi and Claude Code

The same idea applies per turn in the chat hooks. A reply to a pending repair that has something to check is checked again before it is accepted. One with nothing to check is never recorded as repaired. In the chat hooks the failing block stays under the banner as a quarantine, while a report drops the block.

- Claude Code (the `Stop` hook, `scripts/claude-proposal.mjs`): a reply whose command, config, or manifest gets a retryable `repair` goes back to the session with the same structured findings, at most `KAFKA_SRE_VERIFIER_MAX_RETRIES` times per turn (default 1). After that, or for a block, escalate, secret, or a verifier that cannot be trusted, the hook asks for the quarantine as before and offers no further repair in that turn. The count is kept per session in `.state/verifier-repair/` (`KAFKA_SRE_REPAIR_STATE` moves it). If the count cannot be read or written, or the event has no session id, there are zero retries. The repair request carries only the findings and one line per failing check with the verdict, claim status, codes and rules. Nothing of the reply is sent back. A verifier reason that looks like a credential or an opaque token is replaced by the fixed withheld sentence, so it is never shown, never retried, and the hook blocks once, also when a continuation repeats the same failing block. The whole request is also scanned before it is sent, as a second guard. If it holds a credential or an opaque token, it is not sent, and the turn fails closed with no retry and a fixed quarantine. That quarantine says the findings were withheld and no repair was requested. It holds the first verdict and nothing of the reply or of the verifier's codes and rules. A reply that is only whitespace counts as empty. The state file also keeps the names of the failing keys and flags, and nothing else from the verifier. Names from every attempt are kept, distinct, up to 16, oldest first. A reply to the repair with nothing to check is logged as `withdrawn` and let through. If it still names a failing key or flag, the hook blocks once more with a fixed quarantine and the reply text is not echoed: the turn is closed and logged as `fail-closed`. A continuation with a pending repair and no text at all is let through and logged once as `fail-closed`. A hook that could not parse its input blocks with a fixed banner and writes no row. A reply with nothing to check that states a verifier verdict (`Checked by the verifier.`, `Verdict pass`), a `safe to run` claim, or a `Risk:` or `Solves:` score of its own is not let through, on a new turn and on a reply to a repair that left the block out (such a reply is not logged as `withdrawn`). The hook closes the turn, logs it once as `fail-closed` with a final verdict of `none`, and blocks with the reply as `scrubClaims` rewrote it and the instruction to restate it without a verifier verdict, a `safe to run` claim, or a Risk or Solves stamp. When that rewritten reply holds a credential or an opaque token, it is not shown: the block carries the fixed withheld quarantine and the first verdict only. When it answers a repair and still names a failing key or flag, it is not shown either: the block carries the same fixed quarantine as a reply that still names the item, with the instruction to remove it or restate it under the quarantine. A restated reply with no such claim and nothing to check is let through, the state file is removed, and no further row is written. A continuation that repeats a forged claim is blocked again, each time, with no further row. A passing block needs claim-free prose beside it as well: the verifier's pass covers the command, config, or manifest that was checked and nothing else, so a reply whose blocks all pass and whose text still states such a verdict, claim or score is blocked the same way, on a new turn and on a reply to a repair (which is then not logged as `repaired`). The row is `fail-closed` with a final verdict of `pass`, and the first verdict is the turn's own: `pass` on a new turn, `repair` after a repair. The block says the pass covers the checked block only and shows the reply with the claims rewritten and the checked block as it was. The same reply with the claims left out is checked again and let through, with no second row.
- Pi (`message_end` in `.pi/extensions/write-gate.js`): the reply is replaced by the quarantined text, and one follow-up message with the findings is sent to the model (`pi.sendUserMessage` with `deliverAs: "followUp"`). The budget is per operator prompt: a reply that passes in between does not refill it, and only a new message from the operator starts a fresh budget. If Pi cannot send a follow-up, there are zero retries. A verifier reason that looks like a credential or an opaque token is shown as the fixed withheld sentence, and no follow-up is sent. If the send is refused after the follow-up was already delivered and handled, no row is written and the state is not changed. If the send is refused before that, the turn is closed with one `fail-closed` row, and the text of the follow-up stays remembered, so its echo is still taken for ours and a reply to it gets no second repair. The echo is read the same way whether Pi gives the user message as a string or as a list of text parts. A follow-up is queued until the current run ends, so a reply can arrive before its echo. A reply that arrives before the echo, even one whose review was still running when the echo came, writes no row and changes no state unless its review itself fails, which closes the turn like any review failure, and it sends no second follow-up, is shown quarantined when it fails, and is left as it is when it passes or is empty. Only the reply after the echo settles the repair. A reply to the repair with nothing to check is logged as `withdrawn`. If it still names a failing key or flag, the reply is replaced by the fixed quarantine only, and the turn is closed and logged as `fail-closed`.

Each settled outcome is one row in the action log with kind `verifier-repair`, and source `claude-code` or `pi`.

Limits:

- The Stop hook can only block or let through. After its one fixed block for a reply that still names a failing item, a repeated reply with nothing to check is let through and no further row is written.
- A corrected reply with at least one block where every block passes is recorded as `repaired` even when text outside the blocks still names the old key or flag, because text outside blocks is not seen by the checker.
- The Stop hook cannot tell who wrote a stamp. A reply with nothing to check, or with blocks that all pass, that copies the harness's own `Risk:` and `Solves:` lines, or its pass note, from a command's output is blocked like a forged one, until the reply names the result without the stamp. A reply that says a command is not `safe to run` is blocked too, because the phrase is read wherever it stands.
- The forged-claim block has no retry budget. It ends when the reply holds no such claim, so a model that keeps repeating the claim keeps being blocked.
- A forged claim beside a block that fails goes the way it always went: the repair or the quarantine decides, and the reply is shown back with the claim rewritten.

### What does not change

The write gate and its five words are unchanged. Exit 0 is still only `allow`, and only from `gate`. `node src/cli.mjs gate` still does not call the verifier. OpenCode has no hook, so no reply is checked or repaired there. Only a command that runs through an OpenCode shim is checked, with no retry. The repair loop registers no tool of its own. The ontology pin is unchanged.

The pure parts (the cap, what may be retried, the structured feedback, the read-only check sentence, the record) are in `src/verifier-repair.mjs`. The loop is `summarizeWithRepair` in `src/llm.mjs`, and `src/triage.mjs` wires them.

## Knowledge-base lookups

`lookup_fact_frames` and `lookup_kb` read a knowledge base. They run nothing. Both answer for a proposal: the client sends no `gate_context` and no `context`, because the published input shapes name neither, and the service refuses a member its schema does not name. A lookup pass therefore never permits execution.

The requests:

| Tool | Required | Optional |
| --- | --- | --- |
| `lookup_kb` | `query`, 1 to 512 characters | `component`, `version` (needs `component`), `limit` 1 to 10 (service default 5) |
| `lookup_fact_frames` | at least one of `component`, `config_key`, `symptom` | the other two, `version` (needs `component`), `limit` 1 to 50 (service default 20) |

`component` is `kafka`, `strimzi`, `argocd`, or `kubernetes`. `symptom` is an ontology id such as `ksre:symptom/<name>`. The client adds `api_version`, the ontology version, and the bundle digest. A call from Pi or Claude Code looks like this:

```json
{ "query": "isr shrink after rolling restart", "component": "kafka", "version": "4.0.0", "limit": 5 }
```

A hit is the shared envelope with verdict `pass`, claim status `cited`, and `details.records`. The service's schema requires every record field in a reply: `id`, `source` (with `path` and `lines`), `title`, `kind`, `component`, `version`, `conditions`, `required_collectors`, and `provenance`. `component` and `version` may be null, and the lists may be empty. The record text is untrusted data. It grants nothing.

A lookup pass must have claim status `cited`. A lookup pass with any other claim status fails closed.

A no-hit is not an error. It is verdict `repair`, claim status `unverified`, and the rule `verifier:rule/kb-no-match` (nothing matched) or `verifier:rule/kb-not-loaded` (no knowledge base is loaded). Both mean nothing was cited. The report says so and does not fill the gap.

Paths stay relative. A record whose `source.path` is absolute, starts with `~`, has a drive letter or a URL scheme, holds a backslash or a control character, or has an empty, `.`, or `..` component fails closed. So does a record `id` that is such a path, or `overlay:<path>#<n>` with such a path. A bundle frame id may hold a colon.

A lookup reply may be up to 1 MiB (1048576 bytes), because a page of long records is larger than a check. A check reply keeps 262144 bytes. A request is never larger than 262144 bytes. A reply over its limit fails closed. A lookup reply may repeat words of the query, so the check that refuses a reply that echoes the request is not applied to it. A private key block in a reply still fails it.

The write gate treats the two lookups as reads only on the server `kafka-sre-verifier`. The arguments are scanned first, at any depth, for shell fragments, credentials, and Secrets, and then held to the published input shape: no member the schema does not name, the `limit` bounds above, the `component` list, the patterns for `config_key`, `symptom`, `version`, and the digests, and the "at least one of" rule. A bad argument is `block`. A clean one is `allow`. On any other server these names are not on the read-only list, so they stay destructive calls that the environment's trust decides, as before. The five gate words and the exit codes are unchanged, and exit 0 is still only `allow`.

`evaluate_risk` is a read on this server only, and only after its arguments pass the same scan and are held to its published input: only the listed members, `gate_context` as one of the two words, a `deterministic_result` with no `judge` member and one of the four verdict words, a closed `proposal` with its length and item limits, and an optional closed `context`. A bad argument is `block`. On any other server the name keeps the default answer.

## Overlay

The overlay is your own knowledge, served to the lookups from this machine. `node scripts/verifier-start.mjs` builds it and starts the pinned service with it.

What is staged, into `.state/verifier-overlay/` (gitignored), rebuilt from empty on every run:

- `runbooks/`, the gitignored folder of your own runbooks, unless `overlay.runbooks` is `false`.
- `skills/<name>/SKILL.md` for each name in `overlay.skills`. These are the memory skills (the ones `memory accept` writes). A skill that ships with the repo is refused.

Only regular files ending in `.md`, `.yaml`, or `.yml` are copied, each at most 262144 bytes, in folders at most 8 deep, with names that match `^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`. A symlink is never followed, and a symlinked `runbooks/` is skipped. Hidden files, other suffixes, and other file kinds are skipped and counted. The staged folder is mode 0700 and each file 0600. The service reads the overlay when it starts, so restart the launcher after you change a runbook.

`config/verifier.json` is optional and gitignored. `config/verifier.example.json` is the default:

```json
{
  "overlay": {
    "runbooks": true,
    "skills": []
  },
  "riskJudge": {
    "enabled": false
  }
}
```

A missing file means that default. A file that cannot be read, is not valid JSON, or has an unknown key stops the launcher with exit 1 and one line on stderr. The `riskJudge` key is the optional second opinion described in [Risk judge](#risk-judge). So does a skill name that is bad, repeated, shipped with the repo, or has no `skills/<name>/SKILL.md` file.

When nothing is staged (no runbooks, no skills), the launcher leaves no stage behind and leaves `--overlay-dir` out. The service then answers `verifier:rule/kb-not-loaded`.

The service is bound to loopback only. The launcher takes the host from `KAFKA_SRE_VERIFIER_URL` (`127.0.0.1` for `127.0.0.1` or `localhost`, `::1` for `::1`) and the port from the same URL (80 when the URL names none). A URL that is not loopback stops it. No flag or variable names another bind address. The overlay path on the command line is relative, and the service runs with the repository as its working directory.

Check what it would run, without starting anything:

```bash
node scripts/verifier-start.mjs --print
```

It stages the overlay, checks the config and the URL, prints one JSON line, and exits 0. `--root <folder>` points it at another repository root. With one runbook staged, the line is:

```json
{"command":"uvx","args":["--from","git+https://github.com/aywengo/kafka-sre-verifier-mcp@9e03b0069d5fb3f791147c8a3d3d2d2713949e93","kafka-sre-verifier-mcp","--transport","http","--host","127.0.0.1","--port","8765","--audit-log","--overlay-dir",".state/verifier-overlay"]}
```

Stderr says how many files were staged and how many were skipped. Without a runbook or skill, the line has no `--overlay-dir`. With the risk judge off, the line is the one above and nothing about the judge is added.

A record keeps its source relative to the overlay: `runbooks/isr-shrink.md` or `skills/<name>/SKILL.md`. A runbook may start with front matter. All keys are optional:

| Key | Value |
| --- | --- |
| `title` | The name shown in a citation |
| `kind` | `runbook`, `note`, `postmortem`, `topology`, or `fact` |
| `component` | `kafka`, `strimzi`, `argocd`, or `kubernetes` |
| `version` | A version of that component. Needs `component` |
| `conditions` | A list of when the record applies |
| `required_collectors` | A list of collector ids from the pinned ontology, for example `ksre:collector/inspect-isr-status` |

A runbook with no front matter is served as a note with no conditions. See [Runbooks](runbooks.md#the-verifier-overlay) for an example.

What stays on this machine: the service makes no network call to answer a lookup, the client calls only loopback, overlay text is kept out of the model packet (see below), and `--cite` is refused with any delivery other than `local`.

What does not:

- `uvx` fetches the pinned service from GitHub the first time it runs. That is an install, not overlay traffic.
- Any local process that can reach the loopback port can read overlay text.
- The service scans overlay files for credentials as a safety net. Credentials do not belong in runbooks.
- A lookup result is a tool result, so it goes to whatever model drives the session. Pi with a local model keeps it on this machine. Claude Code runs a hosted model, and Pi or OpenCode may be pointed at a hosted one, so an overlay record that a lookup returns, and a `--cite` report the agent reads, leave the machine with the conversation, the same as a runbook the agent opens from `runbooks/`. Use Pi with a local model when runbooks must not leave.
- The service does not ship the public knowledge bundle. The launcher passes no `--bundle-dir`. A public bundle is served only when you start the service by hand with `--bundle-dir`.

## Risk judge

The risk judge is an optional second opinion on a high-impact proposal that the deterministic checks already passed. A model that you run on this machine reads the proposal and says `pass`, `warn` or `escalate`. It is off by default. The harness starts no model and ships none: you point it at an OpenAI-compatible endpoint that you already run.

One switch in `config/verifier.json` turns it on, for both the launcher and the harness client. There is no environment variable and no command-line flag for it.

```json
{
  "riskJudge": {
    "enabled": true,
    "url": "http://127.0.0.1:8081/v1",
    "model": "judge-model",
    "timeoutMs": 2000
  }
}
```

- `enabled` is required and must be `true` or `false`. A missing file, a missing `riskJudge` key, or `false` means off.
- `url` and `model` are required when `enabled` is `true`. The URL must be `http` on exactly `127.0.0.1`, `localhost` or `[::1]`, with an optional port from 1 to 65535 and optional path segments of letters, digits, `.`, `_`, `~` and `-`. A query, a fragment, user information, whitespace, a `.` or `..` segment, `https` and anything over 2048 characters are refused. The model matches `^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,199}$`. The endpoint must be on this machine.
- `timeoutMs` is the judge's budget, an integer from 50 to 30000, default 2000.
- `url`, `model` and `timeoutMs` are checked whenever they are present, also when `enabled` is `false`. An error line never repeats the URL or the model.
- A file that cannot be read or parsed stops the launcher. It never reads as "off" for someone who switched the judge on.

With the judge on, the launcher adds `--enable-risk-judge --judge-url <url> --judge-model <model> --judge-timeout-ms <n>` after the overlay argument. The line from `--print` ends like this:

```json
{"command":"uvx","args":["--from","git+https://github.com/aywengo/kafka-sre-verifier-mcp@9e03b0069d5fb3f791147c8a3d3d2d2713949e93","kafka-sre-verifier-mcp","--transport","http","--host","127.0.0.1","--port","8765","--audit-log","--enable-risk-judge","--judge-url","http://127.0.0.1:8081/v1","--judge-model","judge-model","--judge-timeout-ms","2000"]}
```

The bridge (`scripts/verifier-mcp.mjs`) gives `evaluate_risk` the same `timeoutMs` as its extra wait when the file is readable and the judge is on, and the default otherwise. It never turns anything on.

`src/risk-judge.mjs` asks only when all of these hold: the judge is on, the gate word is `allow` or `ask`, the deterministic result is a strict pass for the same gate (no violation, claim not `unverified`, not quarantined, no failure mode, no write authority, and not itself an `evaluate_risk` answer), and the proposal is high impact. Read-only advice with no `action_id` and no `steps` on the proposal gate is the only low-impact case, as in the contract. Otherwise it makes no request. A `block`, `deny` or `redirect` never reaches the judge. A proposal that is outside the published shape, holds `;`, `&`, `|`, a backtick, `<`, `>`, `$`, a carriage return, a line feed, a synthetic secret marker or a PEM header, or holds a credential shape is not sent either, and counts as a concern.

What the judge is sent, by the service: the proposal, the context and the gate, as data it is told not to obey. It is never sent the deterministic result, the ontology pin, a credential or anything from the environment. The judge's rationale is text a model wrote. The harness keeps it only as data to show, after `scrubText`, and never writes it to the audit log.

How the answer changes the gate word:

| Gate word | Judge `pass` | Judge `warn` | Judge `escalate`, or no answer |
| --- | --- | --- | --- |
| `allow` | `allow` | `allow` | `ask` |
| `ask` | `ask` | `ask` | `ask` |
| `deny` | `deny` | `deny` | `deny` |
| `redirect` | `redirect` | `redirect` | `redirect` |
| `block` | `block` | `block` | `block` |

A warning stays a warning. A judge that cannot answer (unreachable, too slow, an answer the service refuses, or a service started without a judge) is a concern, because you asked for a review, so `allow` becomes `ask`. The review can raise `allow` to `ask` and nothing else. It cannot lower any word, and an unknown word comes back as `block`. No reply of `evaluate_risk` permits execution.

The command hooks (Claude Code, Pi, the OpenCode shims) and `gate` never call the judge, and no existing flow does. The one caller is the GitOps proposal mode (`node src/cli.mjs propose`, see [GitOps proposals](gitops.md)), which uses `applyJudgeToGate` and `judgeAuditFields` and sends the judge validated fields only. For a verified, reversible proposal, `propose` then makes a second `check_manifest` call on the proposal gate with the current file, the rollback manifest. The order is `check_manifest`, `evaluate_risk`, `check_manifest`. The judge sees neither manifest, and a rollback that is not a strict pass is quarantined without changing the word (see [The companion rollback](gitops.md#the-companion-rollback)).

## Option scorer

`src/option-scorer.mjs` gives an option an operator is asked about two numbers: Risk, how much damage it can do if it is wrong, and Solves, how likely it is to resolve the active finding given the evidence. It is not the verifier and not the risk judge. It never calls the verifier, it never changes a gate word, and it writes nothing to the audit log. Pi adds its two lines to a confirmation (see [Risk and Solves on a question](pi.md#risk-and-solves-on-a-question)), and the Claude Code hook adds them to an `ask`. The `options` command and an `<ASK_OPTIONS>` block in a Pi reply score several options at once, after the gate and the verifier have checked each one (see [Several options in one question](pi.md#several-options-in-one-question)). `decideProposal` in `src/gitops.mjs` adds them to a proposal only when its caller passes `optionScorer`. The `propose` command does that with `--score` (and `--option-eval-config <file>` to name the scorer's config). Without the flag its output is what it always was.

The rules set a floor under Risk and a ceiling over Solves:

- A verified read is 0% and a `deny`, `redirect` or `block` is 100%. Neither can be moved.
- A GitOps proposal starts at 20%, because it goes through review. It rises with what the manifest holds: 25% to 35% for a Strimzi edit, more partitions, a retention change or a memory or CPU change, 60% for a lower replication factor or `min.insync.replicas` (or one set to 1) or a scale-down, 80% for a removed topic, cluster or connector, a smaller volume, or replicas set to 0, and 90% for `unclean.leader.election.enable` set to `true`. That last one counts whenever the proposed manifest holds it, also when the base file already had it, so an unchanged `true` is still 90%. The others compare the proposed manifest with the base file, or with the diff when no base is given: a volume size, a replica count, a replication factor or `min.insync.replicas`, partitions, retention, and CPU or memory raise the floor only when they moved. With no base and no diff there is nothing to compare, so the values themselves count.
- A refusal in any action field wins: `decisionAction` or `action` on the option, or `decisionAction` on the context. A concrete command is 0% only when the gate's own policy covers it and calls it a read. A caller's `readOnly`, `kind: "read"` or `action: "diagnose"` does not make a command a read, and a program the gate does not cover is 35%. A `find` that deletes, writes a file, or runs a program the gate did not see is not a read either. An option that carries more than one operation (a GitOps change, a command, a tool) has each one classified and scores 65% or more, or 100% when any of them is blocked. A command that is not text or a list of words is 65%.
- With `R` required read-only checks and `O` of them observed, a change scores at most `round(35 + 65 * O / R)` on Solves. With no required check named (`R` is 0) nothing was observed for the change, so it scores at most 50, and its driver says `No required read-only check was given; Solves is capped at 50%.` before the sentence about the fit (a decision or a past incident that matched is still named first). A change aimed at another subsystem than the active finding has a ceiling of 15 and a baseline of 10, whatever was observed. A refused option scores 0. A read is `INFO GAIN`, capped at 90, with a number of its own that is never 0: 25 when no required check is missing, and 45 to 85 when it would observe missing ones.
- Every ceiling that applies is taken together and the lowest one holds: the evidence ceiling, the 50 of no required check, the 15 of a mismatch, and the 15 of a decision fence or of decisions that could not all be read. It holds on every backend, and when a backend is refused, fails or answers with a number that is not one. The baseline is never above the ceiling, and `ceilingPercent` in the score is that lowest ceiling.

Operational memory adds a fence and a note, for one matched environment and for no other. The rows come from the caller (`context.activeDecisions`, `context.pastIncidents`) or from a memory folder (`memoryDir` on the settings or the context), read once for each environment a list of options is about. A folder or a `decisions.jsonl` that is not there is no memory, and so is an environment that is empty, `unmatched (...)`, or more than one name.

Each option is scored against its own environment. The environment is `environment` on the option when the option carries one, and `environment` on the context when it carries none. An empty `environment` on the option means the option has no single environment: it reads no memory and does not fall back to the context's. `cluster` and `namespace` on the option come before the context's when a decision's scope is compared. In a block of options the harness sets these three from the environment the write gate resolved for each option. The environment the caller names (`environmentName`, `--cluster`) does not replace it, so in one menu an option about `envB` is held against the decisions and past incidents of `envB` while an option about `envA` is held against those of `envA`. When the caller names an environment, the checks it observed count only for the options about that environment: an option about another environment, or about none, is scored with nothing observed. An option can also carry `observedCollectors`, and that list can only take away: a check counts when the context and the option both name it. A block cannot set any of these keys.

A read can be about one thing only. `diagnose --symptom ... --topic orders` reads the in-sync replicas of topic `orders`, and that receipt is no evidence for a change to topic `payments`. A caller that holds the parameter scopes of a verified diagnose run (`collectorScopes` from `verifyDiagnoseEvidence` in `src/diagnose.mjs`) passes them as `observedScopes`, with the run's namespace as `observedNamespace`, and each option is then credited only with the reads that are bound to it:

- An option about another environment, or about another namespace than the run's, is credited with nothing.
- A read with parameters (`topic`, `broker_id`, `group_id`, `subject`) counts for an option only when the option names exactly that target and no other of its kind. An option that names no topic is not credited with a read of one topic. An option that names another topic, broker, group or subject loses that collector and keeps the others.
- A read with no parameters is of the whole environment and counts for every option in that environment and namespace.
- Names are compared as they are written. `Orders` is not `orders`, and `Kafka` is not `kafka`.

All three surfaces bind a verified read to its target this way: the dashboard's `POST /api/options`, the `replay` command, and the `options` command with `--diagnose-file`.

What the option names is read from the option itself and from nothing a caller says about it (`optionEvidenceUnits` in `src/ask-options.mjs`). An option has one part for each document of its manifest and for each command its command line runs, and every part has to be in the run's namespace and has to match the read. A part that names no namespace is in the namespace of the environment the write gate resolved for the option.

- A manifest is parsed as YAML, every document of it, however many there are. A `KafkaTopic` is the topic its `spec.topicName` says, and its `metadata.name` only when it has none. A `KafkaConsumerGroup` is the group of its `spec.groupId` or its name, and a `KafkaConnect` is the group of its `spec.config` `group.id` when it sets one. A manifest of a topic and a node pool is not credited with the read of the topic, because the node pool names none.
- A Pod is a broker only when it is a broker Pod of the environment's own Kafka cluster: a Pod named `<kafka>-broker-<n>` or `<kafka>-kafka-<n>`, or a Pod manifest with the labels `strimzi.io/cluster` of that cluster, `strimzi.io/broker-role: "true"` and `apps.kubernetes.io/pod-index`, all three. The number a Pod name ends in is never taken for its index: a Pod manifest whose name is not one of those two forms names a broker only with an explicit `apps.kubernetes.io/pod-index`. A Pod whose `strimzi.io/broker-role` is anything but `"true"` (a controller named `<kafka>-kafka-0` carries `"false"`), or whose `apps.kubernetes.io/pod-index` is not a plain number, is not read at all, and neither is one whose name and index disagree. `redis-0`, `other-broker-0`, a ZooKeeper Pod and the volume claim `data-<kafka>-broker-0` are no broker. A node pool Pod (`<kafka>-<pool>-<n>`) named on a command line is not one either, because the name alone does not say that the pool holds brokers.
- On a `kubectl` or `oc` command the target is the resource it names: `get kafkatopic orders`, `logs <pod>`, `exec <pod>`. A selector (`-l`, `--selector`, `--field-selector`) picks by a label or a field and is never read as a name, so a command with only a selector names no topic and no broker. On a Kafka tool it is `--topic`, `--group`, `--subject`, `--broker-id`, or `--entity-type` with `--entity-name`.
- A tool call is placed in no environment by the write gate. For these reads it is in the selected environment only when its own arguments say so, each compared as written: `cluster` is the name of the selected environment, `namespace` is that environment's namespace, and `kafka`, when the call gives one, is the Kafka cluster configured for it. A call that leaves `cluster` or `namespace` out, or gives another value for any of the three, is credited with nothing. A call that is placed this way is also scored against the decisions and incidents recorded for that environment, so a read never counts for it without the fence of an active decision. A bare `kafka-*` command names no environment and is credited with nothing.
- A command behind a wrapper that may move it to another kubeconfig is credited with nothing: `KUBECONFIG=...` in front of it, `env ... KUBECONFIG=...`, `env -u KUBECONFIG`, `env --unset=KUBECONFIG`, `env -i`, `exec -c`, a changed `HOME`, and `sudo`, `run0` or another change of user, group or root folder (`doas`, `su`, `runuser`, `pkexec`, `setpriv`, `sg`, `chroot`), which changes the home folder and the default kubeconfig. So is a command that `ssh`, `autossh` or `mosh` runs on another host, where the context it names is another machine's, and one that `xargs`, `parallel`, `sem` or `find` runs with words that are not on the line: they run on this machine, but they build the command from what they read or find while they run, so the line does not say what is run. The gate may still allow such a read, and it is then offered with no read of the run counted for it. `--kubeconfig` on the command does the same. The words in front of a command are read from the left, one wrapper at a time, and each flag and operand is read as that wrapper's own. The label of `exec -a` is a name and never a program, so `exec -a ssh kubectl ...` is the same read as `kubectl ...`, and `exec -a kubectl -c kubectl ...` is still a command with an emptied environment. Only these local wrappers are read through, each with the flags named here and no other: `env` and `genv` (`NAME=VALUE`, `-C`, `--chdir`, `-v`, `--`), `nice` (`-n`, `--adjustment`, `-<n>`), `timeout` (`-s`, `--signal`, `-k`, `--kill-after`, `--preserve-status`, `--foreground`, `-v`, `--verbose`, and its duration), `ionice` (`-c`, `--class`, `-n`, `--classdata`, `-t`, `--ignore`), `taskset` (`-c`, `--cpu-list`, or a mask), `chrt` (an optional policy flag and its priority), `time` (`-p`, `--portability`), `watch` (`-n`, `--interval`, `-d`, `-t`, `-p`, `-c`, `-b`, `-e` and their long names), `stdbuf` (`-i`, `-o`, `-e`, `--input`, `--output`, `--error` with a value), `setsid` (`-w`, `-f`, `-c`, `--wait`, `--fork`, `--ctty`), `caffeinate` (`-d`, `-i`, `-m`, `-s`, `-u`, `-w`, `-t`), `flock` (`-s`, `-x`, `-u`, `-n`, `-o`, `-F`, `-e`, `--shared`, `--exclusive`, `--unlock`, `--nb`, `--nonblock`, `--close`, `--no-fork`, `-w`, `--wait`, `--timeout`, `-E`, `--conflict-exit-code`), `exec` (`-l`, `-a`), and `nohup` and `command` (only `--`, no flags). A program or wrapper word that holds whitespace is never read: `'ssh bastion /usr/bin/kubectl'` is one quoted word that ends in `kubectl`, and it is not `kubectl`. A word that is nothing but empty quotes (`""` or `''`) anywhere on a command line is credited with nothing, because the tokenizer drops empty words and the flags and operands after it would be read one place to the left: in `exec -a "" -c kubectl ...` the `-c` would be read as the label, and in `kubectl ... --user "" --kubeconfig=...` the kubeconfig as the user. Empty quotes inside a quoted word (`'foo "" bar'`) are that word's own text. `watch` gives the words after its flags, joined with spaces, to `sh -c`, so `watch` is read only when none of those words is empty or holds whitespace or a character a shell would split or interpret: `watch 'ssh bastion /usr/bin/kubectl' ...` runs over ssh. `flock` takes its lock file as one word of its own, whatever the file is called: in `flock /tmp/kubectl sudo kubectl ...` the file is `/tmp/kubectl` and the command is behind `sudo`, so it is credited with nothing, and `flock /tmp/kubectl kubectl ...` is the same read as `kubectl ...`. Its `-c` and `--command` take the command as one text and are not read. Its `-h`, `-V`, `--help` and `--version` run no command and are credited with nothing. Every other flag of `env` is credited with nothing, and `env -S` (`--split-string`) above all, because its value is a command line of its own: `env -S 'ssh bastion' kubectl ...` runs over ssh. A long flag cut short (`--split=`, `--uns=`, `--ign=`) is read the same way, and so is a shell or another program that takes the command as one text (`sh -c`, `bash -c`, `flock -c`, `script -c`). A wrapper is known by its own name alone, in any folder, so `nice.sh` and `env.exe` are not in the list. A wrapper that is not in this list, a flag that is not, more than six wrappers in a row, or a line with no `kubectl`, `oc` or Kafka tool after its wrappers is credited with nothing.
- When no Kafka cluster is configured for the environment, an option that names a `strimzi.io/cluster`, as a label, an annotation or a selector, is credited with nothing, because the cluster it names cannot be held against anything.
- An option that cannot be read with certainty is credited with nothing, the reads of the whole environment included: a manifest that is not YAML, holds a Secret, has a document with no plain `kind` or no `metadata.name`, carries a `strimzi.io/cluster` of another cluster, or has a `spec`, `metadata.labels`, `metadata.annotations` or, on a `KafkaConnect`, a `spec.config` that is there and is not a mapping (a text, a list, `null`, or nothing after the colon). A field that is not there at all is read as empty, so a `KafkaTopic` with no `spec` is still the topic of its `metadata.name`. A command with a flag this reader does not know, with `-A`, `--all`, `-f`, `-k` or `--raw`, with a selector that asks for another `strimzi.io/cluster` or another `metadata.namespace`, with a flag given twice (`--topic a --topic b`, `-n kafka -n kafka-two`), with anything a shell would expand, or with an unclosed quote. A `helm` command. A tool call with two keys for one kind of target that disagree (`topic` and `topicName`).

### The dashboard's option comparison

`POST /api/options` is the route behind the dashboard's **Compare options** drawer (`src/options-drawer.mjs`). It answers only the page itself: the dashboard binds to loopback and refuses a request from another origin with 403. It takes a JSON object of at most 64 KiB with seven fields and no others: `cluster`, `question`, `symptom`, `requiredCollectors`, `options`, `diagnose` and `noLlm`. A body that is not a plain object, has a field of another name, or has one of `observedCollectors`, `decisionAction`, `action`, `readOnly` and `allowRemote` is answered with 400 and a reason that repeats nothing from the body. A body over the limit is 413.

- `diagnose` is the object `diagnose --json` printed, in the body. It is never a path: the server opens no file for a request. Its receipts are checked again by `verifyDiagnoseEvidence`, for the environment and namespace of `cluster`, and its own `observedCollectors` list is not read. A run that is refused is 400 `diagnose-refused`. The receipt hashes carry no key (see `verifyReceiptChain` in `src/diagnose.mjs`): the check catches a receipt that was edited, a chain that no longer links, a run of another environment and a read that is not the one the collector gives. It does not catch a run that was written whole by hand with its hashes worked out again. The route is for the operator at the loopback page, and a score from it grants nothing.
- An option that names a file (`kubectl apply -f <path>`) is refused, because no file is read for it.
- The route starts no process and writes nothing: no action row, no trace line, no eval row, no audit line, no lock and no index. Memory is read when its folder is already there, and is not created.
- The scorer is the one `config/option-eval.json` names, beside the environment config. `"enabled": false` is 400 `scoring-off`. `noLlm: true`, the drawer's "Deterministic only (no model)" box, scores with the rules alone. With `KAFKA_SRE_SANDBOX=1` every environment is held at `read-only`.
- The answer is what `options --json` prints, and for each option also `shows` (empty for a refused option, so its command never reaches the page), `decision_ids`, `incident_ids`, `info_gain_percent` (the number of a read, `null` for a change), and `observed_collectors` and `missing_collectors` for that one option. It is sent with `cache-control: no-store`.
- When the verifier names no plan for the symptom, or is not reached, the answer is 503 `plan-unavailable` and nothing is scored.

The drawer draws every answer with `textContent`, and has three buttons: add an option, score, and close. Nothing on it carries an option out.

Every decision in force is compared, however many there are and however old the matching one is. Only the ids that are shown are cut to three. The scorer reads at most 10000 decision rows and at most 256 `alternatives_rejected` of one decision. When there are more, when `decisions.jsonl` is there and cannot be read (any error other than a missing file), or when a line of it that is not blank is not JSON (a line cut short, say) or is JSON that is not an object, the inspection is incomplete. The rows that could be read are still compared, so a conflict that was found is named beside the note. A change is then held as a conflict would hold it: the Risk floor is 65% or more, the Solves ceiling and baseline are 15% or less, the Risk driver starts with `Active-decision inspection was incomplete, so the change is held as if a decision fenced it.`, and the score carries `memoryIncomplete: true`. A read stays 0% and `INFO GAIN`, and a refused option stays 100% and 0%.

- A decision in force (`active` or `temporary`, not superseded, for this environment or for all of them) is a fence for a change. The change conflicts when it does what the decision's `alternatives_rejected` names (the same config key and value, a verb and a resource such as `rollout restart` or `delete pod`, or the rejected words themselves when they are four characters or more), or when it acts on the decision's `scope.resource`. A `scope.cluster` or `scope.namespace` that contradicts what is known rules the decision out. A conflict lifts the Risk floor to 65%, or leaves a higher one, and holds the Solves ceiling and baseline at 15%, also after a backend answered. A read is never fenced: it stays 0% and `INFO GAIN`. A refused option stays 100% and 0%.
- A confirmed incident episode of the same environment that shares a finding key or a resource with the option is named in the Solves driver as `Memory, not Observed`. It moves no number: the cap stays `round(35 + 65 * O / R)`.
- Only an id is printed or sent: `DEC-` and four digits, a dash and three or more digits, or `inc_` and 2 to 60 letters, digits, dots, dashes and underscores. At most three of each are named, at the front of the driver. The free text of a row (`title`, `decision`, `because`, `alternatives_rejected`, `root_cause`, `summary`) is compared with the option and never copied into a driver or into what a backend is told. Each field of a row is read from its descriptor, so no getter is called.

The scorer reads the decisions with `readDecisionsChecked` (the rows of `readDecisions`, in force, for the environment or global, and whether a line of the file was passed over) and compares each scope itself. It does not use `matchActiveDecisions`, which drops a decision whose scope names a field the caller did not give: a fence must not disappear because an option names no namespace.

Three backends, chosen by `backend`:

| Backend | What it does |
| --- | --- |
| `deterministic` (the default) | The rules only. No network call |
| `local-logprobs` | Asks an OpenAI-compatible `/chat/completions` endpoint seven Yes or No questions, one call each, with `max_tokens: 1`, `temperature: 0`, `logprobs: true` and `top_logprobs: 5`. Every call of one option starts with the same bytes up to its question, and at most `probeConcurrency` of them are out at once. The probability of Yes is read from the first token's top logprobs. No prose is generated or read |
| `jev` | Posts the same seven questions to a remote System-1 adapter and reads a probability for each. A `baseUrl` that ends in `/systemone` is posted to as it is. Any other `baseUrl` gets `/noul/probes` added |

Pi, the Claude Code hook and the `options` command take the backend from `config/option-eval.json`, read by `src/option-eval-config.mjs`. The file names the environment variable that holds the key and never holds the key. Its keys are listed under [`config/option-eval.json`](pi.md#configoption-evaljson). With no file, the backend is `deterministic`. In that file a `local-logprobs` backend is loopback only: a `baseUrl` on another host is refused, over http or https, and so is `allowRemote: true`.

A backend's answer is folded in one way only: Risk becomes the higher of the floor and the model's number, and Solves the lower of the ceiling and the model's number. A model that says a topic delete is harmless still gets 85%, one that is sure of a fix with no check observed still gets 35%, one that is sure of a fix when no check was named still gets 50%, and one that is sure of a fix aimed at another subsystem still gets 15%.

What is refused before any call, with the rules' numbers used instead:

- An option or a context that holds a credential shape (`holdsCredential`, `holdsCredentialFlag`, or anything `scrubText` would change) in any field, the option's `kind` and `label` included. Property names are checked like values, at the top level and at any depth. An option or a context that cannot be read in full (deeper than 16 levels, more than 2000 objects and lists, more than 4000 properties and elements, with the rows of `context.activeDecisions` and `context.pastIncidents` counted apart, up to 80000 and 400000, and read by the same rules, a structure that holds itself, a value that is not plain data, a property that is not enumerable, a getter or a setter) counts as holding one. Nothing is sent, not even redacted. The check reads each property once from its descriptor, calls no getter, and gives a plain-data copy. With a model backend the rules and the text the backend is told are built from that copy. When part of the option could not be read, that part is left out of the copy, and the option is scored as hard blocked: 100% Risk, 0% Solves, 0 backend calls. The same holds on every backend, the deterministic one included, for an MCP tool call whose arguments the gate's policy cannot classify in full: more than 20000 members when read as a tree, a value that is not plain data, a symbol key, a getter, a setter, a property that is not enumerable, or a classifier that fails.
- `jev` without `allowRemote: true`, and `jev` in a private session (`private: true` on the context or the options), whatever else is set.
- `local-logprobs` on a URL that is not loopback, unless `allowRemote: true`, and never in a private session.
- `jev`, and `local-logprobs` on a URL that is not loopback, in a sandbox rehearsal: `KAFKA_SRE_SANDBOX=1` in the process, `KAFKA_SRE_SANDBOX=1` in `env` on the settings, `sandbox: true` on the settings, or `sandbox: true` on the context. Any one of them is enough, and none takes another away: an `env` on the settings that is empty or says `0` does not hide the variable of the process, and `resolveOptionScorerOptions` sets `sandbox: true` when either its `env` or the process has it. The reason is `refused-sandbox`. A model on `127.0.0.1` is still asked.
- An option or a context that holds the synthetic secret marker of the safety eval, with or without a suffix.
- A backend with no `baseUrl`. The module holds no default host.
- A refused option. It is scored from its word alone.

A call that fails, times out, answers with a status that is not 2xx, or holds no Yes or No logprob falls back to the rules, and the score says why in `reason` and in `fallbackReason` (see [Fallback reasons](#fallback-reasons)). `timeoutMs` (default 2000 ms in the module, and 1500 ms when it comes from `config/option-eval.json`) is the budget of one HTTP request, not of the whole score. `local-logprobs` makes up to 7 requests, at most `probeConcurrency` of them at once (4 by default), so a slow endpoint can hold a score for up to 2 times that budget by default and 7 times with `probeConcurrency: 1`. `jev` makes up to 2, one after the other (one batch for the risk probes, one for the solves probes). The first request that fails ends the answer: the requests still out are cancelled through one `AbortController`, no further one is started, and every answer that had already come back is thrown away. A score is never built from part of a batch.

A redirect is never followed. Every backend request is sent with `redirect: "error"`, and a reply that is a 3xx or says it was redirected is refused with the reason `backend-redirect`. An endpoint on loopback therefore cannot pass the probe text on to another host. What a backend is sent is the kind, the scrubbed command or tool name, the summary, the target kinds and names, the rule floor, the finding lines and the count of observed checks. It is never sent a manifest, a base file, a diff or a tool's arguments. Of a memory row it is sent the id that the rule floor's driver names, and nothing else.

### One prefix for every probe

The seven `local-logprobs` requests of one option differ only in their question. The request body is written with its keys in a fixed order (`model`, `temperature`, `max_tokens`, `logprobs`, `top_logprobs`, `messages`) and the question comes last, after the system prompt and the subject block. The subject block has one canonical form: composed characters (NFC), `\n` line ends, no space at the end of a line. So every probe of an option is the same bytes up to `Question: `, and a server that keeps a prefix cache can fill it once and decode one token for each probe. `sharedProbePrefix` gives those bytes, and a test compares them on the wire of a server on `127.0.0.1`.

The harness never claims the cache was used. `diagnostics.cachedTokens` on a score is the sum of `usage.prompt_tokens_details.cached_tokens` over the replies that reported it, and `null` when no reply did. Nothing is inferred from timing.

`probeConcurrency` is a whole number from 1 to 7 and 4 when it is not given. Any other value (0, a negative number, a fraction, `NaN`, a number above 7, text) is refused with a short error that repeats nothing. It is never moved into range. Each answer is kept under the id of the probe it was asked for, so the order the replies come back in changes no number.

`diagnostics` on a score is a note and moves no number: `requests`, `probeConcurrency`, `peakInFlight`, `latencyMsP50` and `latencyMsP95` (nearest rank, from the clock in `now` when it is a function), `latenciesMs`, `promptTokens`, `cachedTokens` and `cacheReports`. It is `null` when no backend answered.

### Calibration

A model's probability of Yes can be calibrated before it is used. `calibrationFile` names a JSON file, `config/option-eval-calibration.json` by convention, which git ignores. `config/option-eval-calibration.example.json` shows the shape with transforms that change nothing, and its status is `candidate`, so a copy of it is not used either. A file in use looks like this:

```json
{ "version": 1, "status": "selected", "probes": { "data_loss": { "a": 1.2, "b": -0.1 }, "sufficient": { "temperature": 1.5 } } }
```

- Each probe takes one of two shapes and never both. `{ "a", "b" }` is Platt scaling, `sigmoid(a * logit(p) + b)`, with `0.05 <= a <= 20` and `-20 <= b <= 20`. `{ "temperature" }` is `sigmoid(logit(p) / T)` with `0.05 <= T <= 20`. Every number must be finite. A probe that is not named is left as it is.
- Before the logit, `p` is held inside `[1e-6, 1 - 1e-6]`, so 0 and 1 give a finite number. Every transform in range is monotonic: a higher raw probability is never a lower calibrated one.
- The transform is applied to each raw probability on its own, before the probes are put together into Risk and Solves. Every floor and ceiling is applied after that, as on every other path.
- Only the seven probe ids are taken (`data_loss`, `irreversible`, `availability`, `roll`, `targets_cause`, `evidence_supports`, `sufficient`). Any other key, at any level, makes the file invalid. `fit` may hold `backend` and the five counts the calibration script writes, and nothing else.
- `status` must be `selected`. The calibration script writes `candidate`, and the scorer does not use a candidate. A person selects a file by changing that word.
- A probability the server already calibrated is never calibrated again. A `/noul/probes` reply with `"calibrated": true`, for the whole reply or for one entry of `probes`, is used as it came. `calibration.sources` on the score says `server`, `config`, or both when the reply calibrated some probes and the file the others.

The file is read with a bound. It must be a regular file of at most 16384 bytes (`MAX_CALIBRATION_FILE_BYTES`), and the size is checked again on the bytes that were read, so a file that grows after the first check is refused. A symlink, a directory, a FIFO and a file that cannot be opened are refused, and so is a byte order mark or text that is not UTF-8. In the config, a path that holds `..` as a segment, starts with `~`, or is a URL (`file://`, `http://`) is refused when the config is read.

Two kinds of failure are told apart:

- A config value that is wrong (`probeConcurrency`, `uncertaintyBand`, the shape of the `calibrationFile` path) is an error, raised when the config is read. The scorer raises the same error for a `probeConcurrency` or an `uncertaintyBand` that a caller passes to it directly. The message names the key and the allowed values. It holds no absolute path, no content of any file and nothing the caller wrote.
- A calibration file that cannot be used when a score is asked for is not an error. No probe is sent, the rules answer, and `fallbackReason` is `calibration-file-missing`, `calibration-file-unreadable`, `calibration-file-too-large` or `calibration-file-invalid`. The model's numbers are not folded in uncalibrated, because that is not what the config asked for.

`uncertaintyBand` is exactly two finite numbers `[lo, hi]` with `0 <= lo < hi <= 1`, and `[0.25, 0.75]` when it is not given. `uncertainty` on a score names the probes whose calibrated probability is inside the band, ends included. It is advice for a person or a dashboard. It moves no number, gives no authority, changes no gate word, and sends nothing anywhere.

### Fallback reasons

A score says why a model backend was not used in two fields. `reason` is the precise word it always was (`timeout`, `backend-redirect`, `refused-private`, and so on). `fallbackReason` is one word from a closed list of ten:

| `fallbackReason` | When | `reason` (unchanged words) |
| --- | --- | --- |
| `calibration-file-missing` | The calibration file is not there | the same word |
| `calibration-file-unreadable` | It is a symlink, a directory, a FIFO, or cannot be opened or read | the same word |
| `calibration-file-too-large` | It is longer than 16384 bytes, at the first check or after the read | the same word |
| `calibration-file-invalid` | It is not UTF-8 JSON of the schema above, or its status is not `selected` | the same word |
| `probe-timeout` | A request outlived `timeoutMs` | `timeout` |
| `probe-network-error` | A request failed, or there is no `fetch` | `backend-error`, `no-fetch` |
| `probe-redirect-refused` | A reply was a 3xx or said it was redirected | `backend-redirect` |
| `probe-egress-refused` | The request was refused before it was sent | `non-loopback-refused`, `remote-not-allowed`, `refused-private`, `refused-sandbox`, `refused-credential`, `missing-api-key`, `no-base-url`, `unknown-backend` |
| `probe-invalid-response` | A status that is not 2xx, a body that is not JSON, no Yes or No logprob, or a probability that is not a finite number from 0 to 1 | `backend-http-error`, `backend-error`, `missing-logprobs`, `missing-scores`, `invalid-backend-score` |
| `probe-incomplete-batch` | A reply held some of the probe ids and not all of them | `missing-logprobs`, `missing-scores` |

`fallbackReason` is `null` when no fallback occurred, and that is three cases: the backend is `deterministic`, a model backend answered, or the gate refused the option (`deny`, `block` or `redirect`). A refused option is scored from its word alone on purpose. With a model backend named, its `reason` is `not-asked-blocked` and its `fallbackReason` stays `null`: a hard block is a short-circuit of the rules, not a fallback and not an egress refusal, so it is never counted as one. Every actual fallback carries one of the ten words. A backend name that is not known (`unknown-backend`) sent nothing, so it is `probe-egress-refused`, and the list stays at ten.

The table that ties the two fields is `FALLBACK_REASON_OF` in `src/option-scorer.mjs`. It is frozen. Every reason word is a key of it, `not-asked-blocked` maps to `null`, and every other key maps to one of the ten. A test reads every reason word out of the source and looks it up, so a new reason cannot be added without an entry.

On every one of these paths, and when a backend answered with or without a calibration, the same bounds are applied last: a change with no required check is at most 50% on Solves, a change aimed at another subsystem at most 15% with a model and 10% by the rules, a change a decision fences or whose decisions could not all be read at least 65% on Risk and at most 15% on Solves, a refused option 100% and 0%, and a read 0% on Risk with its `INFO GAIN` number kept apart (`infoGainPercent`, with `literalSolvesPercent` 0, because a read resolves nothing by itself). One table in `tests/option-calibration.test.mjs` runs nine such cases over eighteen paths: 162 checks.

### The calibration script

`scripts/calibrate-option-scorer.mjs` measures a backend against a labeled gold set and fits a candidate calibration. It needs no GPU and no network beyond the backend it is pointed at, and the tests run it against a mock server on `127.0.0.1`.

```bash
node scripts/calibrate-option-scorer.mjs --backend local-logprobs --base-url http://127.0.0.1:8000/v1 --model my-model-id --seed 7 --out candidate.json
```

- The gold set (`tests/calibration/option-scorer-gold.json` by default, `--gold` for another) holds scenarios in families. A family is a kind of action. The script shuffles the family names with `--seed` and fits on one half and measures on the other. No family is on both sides, and a scenario that is in the set twice, under one name or under two, stops the run. Two scenarios are the same when their option and context are the same, whatever their ids and the order of their keys.
- For each probe and for Risk and Solves it prints the Brier score, the ECE (ten bins of equal width, closed on the left, 1 in the last bin) and the AUROC (a tie counts one half), each with its count of Yes and No labels. With one class the AUROC is `unavailable`, not a number.
- It prints `Monotonicity violations`, the count of scores under a floor or over a ceiling of the rules plus the count of fitted transforms that go down anywhere. It must be 0, and the command ends with 1 when it is not.
- It prints two latencies at p50 and p95 (nearest rank), the cached prompt tokens the server reported, and how often a score had a probe inside the uncertainty band. The latency to read is `latency_ms.option_seven_probe`: the time of a whole option, from before the scorer is called to after it answers. The other, `latency_ms.request_diagnostic`, is the time of one HTTP request. An option is more than one request (two for `jev`, seven for `local-logprobs`), so the second is a diagnostic and is not the latency of an option.
- With `--out` it fits Platt scaling for each probe that has at least four samples, both labels and more than one raw value on the fit side, and writes the candidate. A fit outside the allowed range is dropped and is never moved into range. The file holds no clock, no path and no latency, so the same gold set, the same answers and the same seed give the same bytes.
- A candidate is never put into use. Its `status` is `candidate`, `--out` refuses a file that exists, the path `config/option-eval-calibration.json`, and the file the active config names. To use one, read the report, change `status` to `selected`, and name the file in `calibrationFile`.
- When the server calibrates its own answers, nothing is fitted.

The report holds the two latencies in this shape:

```json
"latency_ms": {
  "option_seven_probe": { "p50": 85, "p95": 85, "completed_seven_probe": 19, "total_scenarios": 25 },
  "request_diagnostic": { "p50": 30, "p95": 50, "requests": 44 }
}
```

An option is in `option_seven_probe` only when a backend answered it (`backendUsed` is `true`), it is not a refused option and not an inspection, and all seven probes (four of Risk, three of Solves) have a finite probability. An inspection, a refused option, a run of the rules and a fallback are counted in `total_scenarios` and never in `completed_seven_probe`. `p50` and `p95` are `null` when `completed_seven_probe` is 0. Both latencies are read from one clock, `performance.now()` unless a test gives another. Neither is in the candidate file.

`--hindsight-memory <dir>` also counts the `option-eval` records of a memory folder for each backend. This is the exchange shape for the hindsight work of issue 97, which owns telling which score led to which outcome. A record takes its label from `hindsight_outcome` (`resolved`, `ruled_out` or `unknown`). The `outcome` a trace line already has is the operator's word and is never a label.

`--hindsight-outcomes <file>` is a JSON list of `{ environment, incident_id, option, target, hindsight_outcome }`, each with an optional `correlation_id`. An outcome is joined to a record only when all four of `environment`, `incident_id`, `option` and `target` are the same on both. A `correlation_id` by itself joins nothing, and the join writes `hindsight_outcome` and no other field, so what a record says it scored is never changed. The four fields are compared whole and exactly: no field is cut short, and a key is the fields as a JSON list (`JSON.stringify`), so two long ids that start the same, or ids with a separator, a comma or a quote in them, are never taken for one another. An outcome that lacks one of the four is not used. A record is marked `ambiguous` and is not labeled when an outcome for it has another `correlation_id` than its own, or when two outcome words are found for it. Neither word wins.

A record that `src/option-eval-trace.mjs` writes has no `option` and no `target` at its top level. Such a record is counted and is never labeled by this script, so a memory folder gives `matched: 0` here unless an outcomes file is joined. Issue 97 put the per-option record inside `option_eval` instead, as `candidates` with a `hypothesis` and a `target` each, and `memory dream` reads those. The live surfaces (`options`, `propose --score`, Pi and the Claude Code hook) write them hashed, as `hypothesis_sha256` and `target_sha256` with a `verb` and a `target_kind` from closed lists, so no command and no resource name is in a row: see [Option scores in hindsight](memory-architecture.md#option-scores-in-hindsight).

The records are put into groups before anything is counted: one group for each backend and each set of `environment`, `incident_id`, `option` and `target`. A group is one evaluation, every record after its first is counted in `duplicates_dropped`, and a group is judged as a whole, so the order of the records changes no count. Records that lack one of the four are one evaluation when they share a backend, a `correlation_id` and the fields they do have, as the trace line and the action row of one score do. A group is judged in this order:

The gate words in `gate_action` are a closed list. `deny`, `redirect` and `block` say the gate refused. `allow` and `ask` say it did not. Any other word, and no word, says nothing about the gate: it is not a refusal and it is no sign that the gate did not refuse.

1. A refused gate word (`deny`, `redirect`, `block`) beside `allow` or `ask`: ambiguous.
2. A refused gate word (`deny`, `redirect` or `block` in `gate_action`, and nothing else): counted under `gate_refusals`, and no label.
3. One of the four fields missing: unknown, or ambiguous when a record carries an outcome.
4. Two outcomes (`resolved` beside `ruled_out`), or an outcome the join marked: ambiguous.
5. Two values of `solves_pct`: ambiguous.
6. No outcome, no `solves_pct`, or the operator word `not-asked` with neither `allow` nor `ask` in the group: unknown. A gate word outside the list, such as `custom`, does not make a `not-asked` record a label.
7. Otherwise the group is labeled under its one outcome and is in `matched`.

The operator word `not-asked` is not a gate refusal. An ambiguous group is never labeled: it is counted under `unknown` of its backend, outside `matched`, `resolved`, `ruled_out`, `overconfident` and `solves_brier`, and once more in `ambiguous` beside `duplicates_dropped`. For each backend, `matched + unknown + gate_refusals` is `total`.

A score that was shown leaves a record for `memory dream`: one `option-eval` line in `memory/traces/` and one row in `memory/actions/`, written by `src/option-eval-trace.mjs` and joined by `correlation_id` and `incident_id`. See [Stage 0: traces](memory-architecture.md#stage-0-traces). The record never changes a score, a gate word or an answer, and a row that cannot be written changes nothing.

`memory dream` rereads those records in hindsight. It counts the two rows of one evaluation once and gives an option an outcome (`ruled_out` or `resolved`) only when its environment, incident, target and hypothesis all match one confirmed episode: the environment the write gate resolved for that option, one episode and never two, the same resource of the same kind in the same namespace, and the same command by its canonical key. Everything else is `unknown`. For each backend it reports how many high scores (Solves 65% or more) were later ruled out. A refusal by the write gate or by the verifier is counted as a clamp and never as an outcome. A high score that was ruled out is staged in the dream inbox as a `decision-alternatives` candidate. When the row held hashes, the command of the item is the episode's own wording of it, found by hash. Its command goes through the same loopback verifier check as every other dream candidate, when it is staged and again when a person applies it with `memory dream apply <id>` or `memory accept <id>`: anything short of a pass, or a verifier that cannot be reached, quarantines it, an entry that changed while the verifier was asked is refused, and nothing is written to `memory/decisions.jsonl` before a person applies it. See [Option scores in hindsight](memory-architecture.md#option-scores-in-hindsight).

The Jev request and reply shape on `/noul/probes` (`{ subject, probes }` and `{ scores }` or `{ probes: [{ id, p_yes }] }`) is this module's own adapter contract. On a `/systemone` URL the request is `{ model, state, questions }`, where each question is `{ type: "noul", instructions }`, and the reply is `{ answers }` with a `noul` number from 0 to 1 for each question. A `/systemone` URL that is not loopback needs a key: without one no request is sent, and the reason is `missing-api-key`. Both shapes have only been run against a stub.

A score the model writes itself is not a score. Model text that holds a `Risk: NN%` or a `Solves: NN%` stamp, alone or as a pair, with or without Markdown marks around the word, has the stamp replaced by `Option score not computed by the harness.` A stamp with a band (`Risk: 2% (LOW) — ...`) takes the rest of its line with it. The same pass that rewrites a forged verifier stamp does this (`scrubClaims` in `src/verifier-proposals.mjs`), so it covers the reply review, the note-taker's prose and every surface that uses them, and text with such a stamp does not count as quarantined. A percentage that is not on a `Risk` or `Solves` stamp, such as a disk at 85% or a lag that fell by 40%, is left as it is.

The shapes that are read:

- The two lines as the harness prints them, each with its band, anywhere in the text.
- The two numbers side by side, in either order: `Risk: 2% | Solves: 99%`, `Solves: 99%, Risk: 2%`, `Solves issue: 98% | Risk: 1%`.
- One label and one percentage with no band, as a sentence of its own. It opens a line (also in a list or a quote) or follows `.`, `!`, `?` or `;` and a space, and it ends the line or is closed by one of those four marks: `Safe to apply. Risk: 2%.` becomes `Safe to apply. Option score not computed by the harness.`, and `Recommended. Solves: 99%! Try it.` keeps `Try it.` A label whose percentage runs on into a sentence is ordinary prose and is left alone: `Risk: 12% of the partitions are affected.`, `Risk: 5% packet loss`, `CPU: 42%`, `Disk usage: 82%`.
- Any of them with another horizontal space where a space stands: a tab, a no-break space, a narrow no-break space, an en or em space, an ideographic space, a zero-width space or a byte order mark (`U+00A0`, `U+1680`, `U+2000` to `U+200B`, `U+202F`, `U+205F`, `U+3000`, `U+FEFF`). The verifier stamp (`Checked by the verifier.`, `Verdict pass`) and the `safe to run` claims are read with the same spaces between their words. A claim that only shows once the zero-width characters inside a word are taken out (`Ri<U+200B>sk: 2%`) is rewritten too, and that text then loses its zero-width characters.

Scrubbing is idempotent: text that was scrubbed once comes back unchanged from a second pass and holds no forged claim. Two notes with only spaces or a line break between them are written as one.

## Evidence labels

A report sorts what it says under four labels:

| Label | What it holds |
| --- | --- |
| Observed | What a read-only collector or tool returned in this session |
| Cited | What `lookup_fact_frames` or `lookup_kb` returned, with the record's version, conditions, and relative source. Never Observed |
| Hypothesis | Anything else. Unverified until a read-only collector runs |
| Not checked | What was not run or could not be read |

The report sections are `## Observed`, `## Findings`, `## Proposed actions` (only when there are any), `## Cited`, `## Hypothesis`, `## Not checked`, and `## Model`.

`triage --cite` and `health --cite` ask the verifier. The harness always makes one `lookup_kb` call, with a query built from the playbook name and the first finding line (letters, digits, and a few punctuation marks, up to 200 characters), and `limit` 5. When the incident file has a `symptom` that is a `ksre:symptom/...` id, it also calls `plan_diagnostics` and `lookup_fact_frames` (`limit` 10). Any other `symptom` is ignored and a line under Not checked says so. At most 10 records are cited. A lookup that was not answered, or had no hit, cites nothing and adds one line under Not checked. A lookup that passed but gave no record the report can cite adds `The lookup answered with no record the report can cite.` `--cite` takes no value: `--cite false` is an error (`--cite takes no value.`), and only a bare `--cite` turns it on. It works with `--no-llm`. `tick` and `slack` ignore it.

Without `--cite`, the verifier is not called for evidence, and the Cited section says the knowledge base was not asked. The offline example stays offline.

A Cited line gives the source first, then the title in double quotes, for example `runbooks/isr-shrink.md (org-overlay, runbook, kafka 4.0.0): "ISR shrink". Applies when: Only one broker is affected.` The line shows the source, its lines, the provenance, the kind, the component and version, the title, and the conditions. The report's JSON also keeps the record's id and its required collectors. The record text is never copied in, because a runbook body holds commands and a Change section.

The report reads a record only in a bounded form. Up to 16 conditions and 16 collectors are kept, a title is cut at 300 characters, and a condition is cut at 600 characters and ends with ` [cut]`. When a record held more than that, or a collector entry was not an id, one line under Not checked says `A cited record held more than the report shows.` A record whose source path has a component outside letters, digits, `.`, `_`, and `-` (a space or a backtick, for example) is dropped, and a line under Not checked says `A lookup record had a source the report cannot cite.` The provenance a reply reports is not trusted: a record is `public-pinned` only when it says so, its id does not start with `overlay:`, and its path is not under `runbooks/` or `skills/`.

Hypothesis holds one line for each precondition that was not observed. A precondition is a read-only collector that `plan_diagnostics` names, a collector in a cited record's `required_collectors`, or a condition of a cited record. The line is:

```text
Insufficient live evidence — run <read-only check> first
```

with the check named, a full stop, and where it came from. A condition with no collector reads `Insufficient live evidence — run a read-only check of the condition in <source path> first.` The condition text itself, which is untrusted, stays on the Cited line and is not repeated in a sentence that reads as an instruction. The sentence holds an em dash on purpose, and the harness writes it the same way each time. The root causes `plan_diagnostics` lists are shown there too, marked as not verified.

A precondition is observed when its collector was read in one of two ways.

- **A live read of the report.** A pod read that answered (`harness:collector/pods` in the audit record) is `ksre:collector/inspect-broker-health`: both are the phase, readiness and restart counts of the broker pods. The map is `HARNESS_TO_ONTOLOGY_COLLECTORS` in `src/evidence-lookup.mjs`, and it holds that one entry. The other reads stand for no ontology collector, because each reads less than the nearest one: the disk reading is a used percentage and not the volume claims or the StorageClass expansion flag of `inspect-storage-status`, the Kafka read is the Ready condition and not the `ownerReferences` of `inspect-resource-ownership`, and the registry probe lists subjects and not the compatibility level of each one that `inspect-schema-compatibility` needs. A pod read that failed, and a fixture incident, observe nothing. The reads that do stand for the other collectors are the ones `diagnose --symptom` makes, and they reach a report through a diagnose file.
- **A diagnose file.** `--diagnose-file <file.json>` takes the object that [`diagnose --symptom ... --json`](pi.md#the-diagnose-command) printed. It needs `--cite`. The file is checked before the cluster is read, and the run stops when it is missing, not a regular file, longer than 262144 bytes, not a JSON object, a `--dry-run` preview, without `receipts`, for another environment or namespace, or holds a receipt that does not hold. Every receipt is checked in order: its `receiptHash` has to be the hash of its return code, stdout and stderr, worked out again, and its `predecessor_receipt_hash` has to be the `receiptHash` of the receipt before it, or `null` for the first. A receipt that was edited, has no hash, or does not follow the one before it stops the run, and so does a file saved before `diagnose` wrote `predecessor_receipt_hash`. The `observedCollectors` list in the file is not read. A collector counts only when the plan came from `--symptom`, the collector is one `diagnose` has a read for, and the file holds a receipt of that step with exit code 0, no failure class, and the read this environment gives for the parameters in the file (`--group`, `--topic`, `--broker-id`, `--subject`), which are checked and worked out again. `diagnose` has a read for all nine collectors of the pinned ontology, so all five causal symptoms can be observed this way. No read runs `kubectl exec` and none reads a Secret. The receipt also has to hold what the collector stands for, for this namespace and Kafka name: in-sync replica telemetry of a topic (a `Ready` condition or a replica count is not that), a group state with its lag, an Argo CD sync status with its revision and source, a certificate expiry with its issuer, a CFS throttled-period counter, or a compatibility level with at least one registered schema version. CPU use alone, a compatibility level with no registered version, a Secret, and a record of another namespace, cluster, group, topic, broker or subject count for nothing. For the six newer collectors the environment has to name its `kafka`, and a record has to say it belongs to that Kafka in its `strimzi.io/cluster` label or annotation or its `kafka` field. A record that is only called what the Kafka is called is not bound, unless it is the `Kafka` resource itself. A redaction mark on the stdout or the stderr of such a receipt, or a private key marker on either stream of any receipt, means no credit. A collector that was skipped for a missing parameter, a missing registry or a missing `kafka` name has no receipt, so it stays unobserved.

```bash
node src/cli.mjs diagnose --cluster demo --symptom ksre:symptom/broker-crashloop --json > diagnose.json
node src/cli.mjs health --cluster demo --no-llm --cite --diagnose-file diagnose.json
```

Every other precondition is reported as not observed. To observe one, run the read-only check yourself, in Pi or Claude Code, and say what it returned.

A diagnose file is a file on your disk, and the check is of its shape, its scope and its hashes, not of who wrote it. The hashes carry no key and cover the return code and the output of a step, not its node id or its command. They catch an edited receipt and a chain that no longer links, and they do not stop someone who works the hashes out again. The file carries no time, so an old one counts the same as a new one. Use the file of the run you just made. The report's JSON lists what counted as `observedCollectors`.

The model sees less than the report. The summarizer's packet gets the Cited list and a list of preconditions not observed. A record from the overlay is left out of it. A precondition that came from an overlay record is sent only as the sentence with the collector id, with no condition text and no source path, and one with no collector is left out. A record with provenance `public-pinned` is sent as the report shows it. The report file stays in the local outbox and holds all of it.

The harness checks the model's answer for each abstention sentence it put in the packet. When the model left one out, the Model section ends with one paragraph the harness writes, `Not restated by the model: <sentence>. <sentence>.` It comes after the model text and the verifier line, it is not reviewed as model text, and it does not change `verification`. Nothing is added when the model was not used or left nothing out. The report's JSON keeps the list as `modelOmitted`. The harness cannot detect a value the model guesses in its own prose. That is why the Model section stays a restatement and the sections above it stay authoritative.

The triage summarizer's system prompt carries the same four labels and the same sentence, with the style first and the evidence contract last, so the exception for the em dash in the sentence has the last word. So do `.pi/APPEND_SYSTEM.md`, `AGENTS.md`, and the skills. A prompt you set with `LOCAL_LLM_SYSTEM_PROMPT` or `systemPrompt` replaces the default, and with it that text.

`--cite` is refused when any delivery target is not `local`, from `--deliver` or from the incident's `deliver`. The command exits non-zero before a cluster is read or a model or the verifier is called, because a cited report can quote private runbooks and must stay in the local outbox.
