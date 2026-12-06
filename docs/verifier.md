# Verifier

Pi and Claude Code ask a loopback verifier before a `kubectl`, `oc`, `helm`, or `kafka-*` command runs, and before a command, manifest, or config in a reply is left as advice. The service is [kafka-sre-verifier-mcp](https://github.com/aywengo/kafka-sre-verifier-mcp) at `971419a12bac7cad6e93375d00d6d57055077dfe` (the merge of pull request 7). This repo does not copy that code. It speaks HTTP to `127.0.0.1` only.

Start it yourself, bound to loopback:

```bash
uvx --from git+https://github.com/aywengo/kafka-sre-verifier-mcp@971419a12bac7cad6e93375d00d6d57055077dfe kafka-sre-verifier-mcp --transport http
```

The default is `http://127.0.0.1:8765`. `KAFKA_SRE_VERIFIER_URL` replaces it and must be `http` on `127.0.0.1`, `localhost`, or `::1`, with no user, password, or path. `KAFKA_SRE_VERIFIER_TIMEOUT_MS` is the wait, from 50 to 30000, default 3000. An empty value leaves the default. A URL that is not loopback is not called.

If that process is down, Pi and Claude Code refuse the command. `node src/cli.mjs gate` does not call the verifier. It only prints the write-gate action. The CLI's own reads, including triage and health, do not call it either. A report does, when the model text or a proposal line contains a command, a manifest, or a config, and it may ask the model once more first (see [Repair loop](#repair-loop)). `--no-llm` has no model text to check. OpenCode has no hook, so a suggestion there is not checked.

## Tools

`.pi/mcp.json` and `.mcp.json` start `node scripts/verifier-mcp.mjs`. That process registers five tools and forwards each call:

| Tool | Route | What it checks |
| --- | --- | --- |
| `check_action` | `POST /v1/check-action` | A proposed mutation. Published in the pinned contract. |
| `plan_diagnostics` | `POST /v1/plan-diagnostics` | Read-only collectors for one symptom. Published. No `gate_context`. |
| `check_command` | `POST /v1/check-command` | A kubectl, helm, or Kafka command. The body field is `command` (a string or an array of strings). |
| `check_manifest` | `POST /v1/check-manifest` | A manifest file or a YAML block. The body field is `manifest_yaml`. |
| `check_config` | `POST /v1/check-config` | A config snippet, including helm `--set`. The body fields are `scope` (`broker`, `topic`, `producer`, `consumer`, or `connect`) and `config`. |

`lookup_fact_frames` is not registered.

The pinned server implements all five. This client sends `command`, `manifest_yaml`, or `scope` plus `config`, with `api_version`, `gate_context`, and the ontology pin. A reply is accepted only when the HTTP status is 200 and the body is the shared envelope from contract v1: `api_version` `"1"`, `tool`, `result` (verdict, violations, claim status, gate, contract version, bundle digest), a `details` object, `ontology`, and `grants_write_authority: false`. For these three tools, `details` carries `pinned_version`, `catalogue_commit`, and `findings`. A reply that is not that envelope fails closed. A status other than 200 fails closed, including a body that would otherwise be a pass. `kubectl --dry-run=server` and `--dry-run server` are refused here without caring about case, and are not sent. A kustomize directory is not sent, including one glued on as `-k./base`. A config snippet with no scope named by the command is checked as `topic`.

## Ontology pin

kafka-sre-ontology `0.3.0` at `a0c74966ec2e931f410a045b2c2f9f63d95a94c8`, bundle `sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a`. The client sends that version and digest on every call and refuses a reply on any other line. `0.2.0` is refused. A later 0.3.x build with a different commit or digest is refused until this pin moves. `unverified` is only `result.claim_status`. A verdict named `unverified` is a bad reply.

## Fail closed

| What happened | Before a command runs | In a reply or a report |
| --- | --- | --- |
| Verdict `pass`, claim not `unverified`, no violations | The write gate's `allow` or `ask` stands | The text is left as it is |
| `repair`, `block`, or `escalate` | `block`. The command does not run | A report may retry a `repair` first (see [Repair loop](#repair-loop)). What still fails gets the quarantine banner, with the required read-only check. Not verified advice |
| Unknown ontology, bad digest, `0.2.0` | `block` | `repair`, claim `unverified` |
| Timeout, unreachable, a status other than 200, or a reply that is not the envelope | `block` | `repair`, claim `unverified`, quarantined |
| Secret, password, token, or a Secret manifest | `block`. The body is not sent | The body is omitted from the banner |
| `--dry-run=server`, `--dry-run server` (any case), `-k` or an attached `-k` directory, a missing manifest, helm `--set-json` or `--set-literal` that cannot be checked | `block` | `block` |

The write gate still runs first. `deny`, `redirect`, and `block` are unchanged and are not sent to the verifier. A read through `sudo` or `ssh` stays `allow` when it is a read. A mutation through those wrappers stays `deny`. A Secret stays `block`. Exit 0 is still only `allow`, and only from `gate`. The verifier does not add a sixth word.

A command that is about to run is never retried. Anything short of a pass is still `block` there, in Pi (`tool_call`, `user_bash`) and in the Claude Code `PreToolUse` hook.

A command that was not checked cannot be shown as verified. The chat hook rewrites it (Pi) or stops the turn (Claude Code) with the verdict, the claim status, and the violation codes. "Verified and safe to run" does not survive a failed check.

## Repair loop

A model answer in a report (triage, health, tick, slack, when a model is used) is checked as before. When the verifier's verdict on a command, config, or manifest in that answer is `repair`, the harness sends the verifier's structured findings back to the model, asks once more, and checks the new answer with the same deterministic verifier.

`maxRetries` is 1 by default and can be 0, 1, or 2. Anything else is refused, never clamped: the CLI exits non-zero before a model is called. Set it with `--max-retries <0|1|2>` on `triage`, `health`, `tick`, and `slack`, or with `KAFKA_SRE_VERIFIER_MAX_RETRIES` (the hooks read only the variable). Only `triage`, `health`, `tick`, and `slack` read `--max-retries`. They refuse a bad value first, before any file is read or model called, also with `--no-llm`. `gate` and every other command ignore the flag. One answer costs at most 1 + `maxRetries` model calls. Each verifier call waits at most `KAFKA_SRE_VERIFIER_TIMEOUT_MS` (default 3000 ms, from 50 to 30000).

| What happened | Retried? | Result |
| --- | --- | --- |
| `repair` the verifier itself gave, with no failure mode, not quarantined, no forbidden-operation or secret-exposure violation | Yes, up to `maxRetries` | The new answer is checked again |
| `block` or `escalate` | No | Fail closed |
| A credential or secret hit | No. Nothing is sent anywhere | Fail closed |
| A verifier reason (a violation code or rule) that looks like a credential or an opaque token | No | Fail closed. The reason is withheld (see below) |
| Timeout, unreachable, a status other than 200, or a reply that is not the envelope | No, even with retries left | Fail closed at once |
| Several blocks in one answer, and any one cannot be retried | No block is retried | Fail closed |

What goes back to the model is, for each failing block, its kind (command, config, or manifest), the verdict, and for each finding the violation code, the rule, the offending key or flag name, the `alternative` (the closest valid key or flag), and the `redirect_target` (the owning resource), when the verifier gave them. Each field is checked against the pinned output-schema pattern first and dropped if it does not match. The previous answer, the failing block's text, and the verifier's messages and explanations are not sent. Feedback that looks like it holds a credential is not sent, and then there is no retry.

When a block still fails after the last retry, or was never eligible, the report drops it and puts one paragraph in its place:

1. `Unverified (claim status).`
2. `Blocked by the deterministic gate.`
3. `Verifier reason:` the verdict, claim status, violation codes, and rules, exactly as before. A rule may carry up to 200 free characters, so if the reason holds a credential or looks like an opaque token, it is replaced by `Verifier verdict <verdict>. The verifier's codes and rules were withheld because they held a credential or an opaque token.` That check is never retried, in a report, in the Stop hook, and in Pi. A finding's code is held to the same opaque-token test as its rule and name.
4. `Required read-only check:` one fixed sentence.
5. `This is not verified advice.`

`Unverified (claim status)` describes the block as advice. The verifier's own claim status for its finding, for example `cited`, is still printed unchanged inside the verifier reason. `unverified` is still never a verdict.

The read-only check sentence is written by the harness, not by the model and not by the verifier. For a config, it says to describe the current config and compare each key with the Kafka reference for the version in use. For a command, read the tool's built-in help and confirm each flag exists. For a manifest, read the live resource and its CRD schema. For a verifier failure, confirm the verifier answers on loopback and check again. For a credential, remove it and check again. When the verifier gave a redirect target, the sentence also names the owner the change belongs to.

If the model does not answer the retry (down, timeout, empty), the first answer stays, with its block already replaced by the paragraph above.

The checker only sees code fences, and lines or backticked text that start with `kubectl`, `oc`, `helm`, or `kafka-*`. A key or command written in running prose, outside a fence and not at the start of a line, is not seen, as before this feature. So the retry is judged like this:

- The new answer has at least one check and every check passes: `repaired`.
- The new answer has at least one failing check: it is retried again, or it fails closed.
- The new answer has no command, config, or manifest at all, so there is nothing left to check, and it does not mention the failing key or flag: `withdrawn`. It is never `repaired`.
- The new answer has nothing to check but still names the failing key or flag (a substring of any name the verifier gave in any earlier attempt, up to 16): `fail-closed`. The last quarantined answer is kept in a report. Names shorter than 3 characters are not kept or matched.

A report whose model text had something to check carries `verification`: `maxRetries`, `retries`, `initialVerdict`, `finalVerdict`, `outcome` (`verified`, `repaired`, `withdrawn`, or `fail-closed`), and `timeoutMs`. The Model section ends with one line such as `Verifier: initial repair, final pass, retries 1 of 1, outcome repaired.` The action log row (`memory/actions/<month>/log.jsonl`) gets a `verifier` object with `retries`, `maxRetries`, `initial`, `final`, and `outcome`. A verdict of `none` means the text had nothing left to check. A report made with `--no-llm`, with a model that did not answer, or with a model answer that has no command, config, or manifest in it has no such line and no such field.

### In Pi and Claude Code

The same idea applies per turn in the chat hooks. A reply to a pending repair that has something to check is checked again before it is accepted. One with nothing to check is never recorded as repaired. In the chat hooks the failing block stays under the banner as a quarantine, while a report drops the block.

- Claude Code (the `Stop` hook, `scripts/claude-proposal.mjs`): a reply whose command, config, or manifest gets a retryable `repair` goes back to the session with the same structured findings, at most `KAFKA_SRE_VERIFIER_MAX_RETRIES` times per turn (default 1). After that, or for a block, escalate, secret, or a verifier that cannot be trusted, the hook asks for the quarantine as before and offers no further repair in that turn. The count is kept per session in `.state/verifier-repair/` (`KAFKA_SRE_REPAIR_STATE` moves it). If the count cannot be read or written, or the event has no session id, there are zero retries. The repair request carries only the findings and one line per failing check with the verdict, claim status, codes and rules. Nothing of the reply is sent back. A verifier reason that looks like a credential or an opaque token is replaced by the fixed withheld sentence, so it is never shown, never retried, and the hook blocks once, also when a continuation repeats the same failing block. The whole request is also scanned before it is sent, as a second guard. If it holds a credential or an opaque token, it is not sent, and the turn fails closed with no retry and a fixed quarantine. That quarantine says the findings were withheld and no repair was requested. It holds the first verdict and nothing of the reply or of the verifier's codes and rules. A reply that is only whitespace counts as empty. The state file also keeps the names of the failing keys and flags, and nothing else from the verifier. Names from every attempt are kept, distinct, up to 16, oldest first. A reply to the repair with nothing to check is logged as `withdrawn` and let through. If it still names a failing key or flag, the hook blocks once more with a fixed quarantine and the reply text is not echoed: the turn is closed and logged as `fail-closed`. A continuation with a pending repair and no text at all is let through and logged once as `fail-closed`. A hook that could not parse its input blocks with a fixed banner and writes no row.
- Pi (`message_end` in `.pi/extensions/write-gate.js`): the reply is replaced by the quarantined text, and one follow-up message with the findings is sent to the model (`pi.sendUserMessage` with `deliverAs: "followUp"`). The budget is per operator prompt: a reply that passes in between does not refill it, and only a new message from the operator starts a fresh budget. If Pi cannot send a follow-up, there are zero retries. A verifier reason that looks like a credential or an opaque token is shown as the fixed withheld sentence, and no follow-up is sent. If the send is refused after the follow-up was already delivered and handled, no row is written and the state is not changed. If the send is refused before that, the turn is closed with one `fail-closed` row, and the text of the follow-up stays remembered, so its echo is still taken for ours and a reply to it gets no second repair. The echo is read the same way whether Pi gives the user message as a string or as a list of text parts. A follow-up is queued until the current run ends, so a reply can arrive before its echo. A reply that arrives before the echo, even one whose review was still running when the echo came, writes no row and changes no state unless its review itself fails, which closes the turn like any review failure, and it sends no second follow-up, is shown quarantined when it fails, and is left as it is when it passes or is empty. Only the reply after the echo settles the repair. A reply to the repair with nothing to check is logged as `withdrawn`. If it still names a failing key or flag, the reply is replaced by the fixed quarantine only, and the turn is closed and logged as `fail-closed`.

Each settled outcome is one row in the action log with kind `verifier-repair`, and source `claude-code` or `pi`.

Limits:

- The Stop hook can only block or let through. After its one fixed block for a reply that still names a failing item, a repeated reply with nothing to check is let through and no further row is written.
- A corrected reply with at least one block where every block passes is recorded as `repaired` even when text outside the blocks still names the old key or flag, because text outside blocks is not seen by the checker.

### What does not change

The write gate and its five words are unchanged. Exit 0 is still only `allow`, and only from `gate`. `node src/cli.mjs gate` still does not call the verifier. OpenCode has no hook, so nothing is checked or repaired there. No new verifier tool is registered: the five tools stay, and `lookup_fact_frames` is still not registered. The verifier commit and the ontology pin are unchanged.

The pure parts (the cap, what may be retried, the structured feedback, the read-only check sentence, the record) are in `src/verifier-repair.mjs`. The loop is `summarizeWithRepair` in `src/llm.mjs`, and `src/triage.mjs` wires them.
