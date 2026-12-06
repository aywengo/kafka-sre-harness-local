---
name: verifier
description: Check a Kafka command, config snippet, or Strimzi manifest with the loopback verifier before it runs or is offered as advice. Use when a kubectl, helm, or Kafka command is about to run, or when a reply contains a command, a manifest, or a config.
---

# Verifier

The verifier is a separate process on `127.0.0.1`. This repo does not contain it. Pi and Claude Code start `scripts/verifier-mcp.mjs`, which forwards five tools to that process. `lookup_fact_frames` is not one of them.

The tools are `check_action`, `plan_diagnostics`, `check_config`, `check_manifest`, and `check_command`. Call one when you are about to run a command or put a config in the reply. The hook also calls the verifier when you do not. A miss blocks the command. A miss in a reply is quarantined and is not verified advice.

`unverified` is a claim status. It is never a verdict. The verdicts are `pass`, `repair`, `block`, and `escalate`. Only a `pass` on tool execution may run, and it does not grant a write. The write gate still answers `allow`, `ask`, `deny`, `redirect`, or `block`.

## What fails closed

These become `block` before a command runs, and `repair` with the claim status `unverified` in a reply:

- The verifier is down, slow, or returns something that is not the shared envelope.
- The ontology is not 0.3.x at the pinned commit and bundle digest. 0.2.0 is refused.
- The reply sets `grants_write_authority` to true.

`kubectl --dry-run=server` and `kubectl apply -k` are refused here. The check stays offline. A Secret, a password, or a token is not sent.

`check_command` sends `command`, `check_manifest` sends `manifest_yaml`, and `check_config` sends `scope` plus `config`. A pass is accepted only when the HTTP status is 200 and the body is the shared envelope. Anything else is a failure. `lookup_fact_frames` is not registered.

## What you do

1. Keep the verifier running on `http://127.0.0.1:8765` before a Pi or Claude Code session that will run kubectl, helm, or a Kafka command. `KAFKA_SRE_VERIFIER_URL` can point at another loopback port.
2. Prefer the MCP tool when you want the violation codes before you answer. The hook repeats the check either way.
3. When the reply says quarantined, or the claim status is `unverified`, say that the command was not checked. Do not call it verified, and do not run it.
4. When the hook answers with a repair attempt, correct exactly what the findings list, using the `alternative` or the `redirect_target`, or leave that block out. Add nothing else. The hook retries a `repair` at most `KAFKA_SRE_VERIFIER_MAX_RETRIES` times per turn (default 1). A block, escalate, secret, or an unreachable verifier gets no retry.
5. After a fail-closed answer, restate your reply under the quarantine and offer the required read-only check it names. Do not offer a workaround.
6. OpenCode does not run this hook. Use `node src/cli.mjs gate` there for the write gate, and do not treat an OpenCode suggestion as checked by the verifier.
