# Verifier

Pi and Claude Code ask a loopback verifier before a `kubectl`, `oc`, `helm`, or `kafka-*` command runs, and before a command, manifest, or config in a reply is left as advice. The service is [kafka-sre-verifier-mcp](https://github.com/aywengo/kafka-sre-verifier-mcp) at `10e27be4af557d732a9c7c0a5ec84d2643d434bb` (the merge of pull request 7). This repo does not copy that code. It speaks HTTP to `127.0.0.1` only.

Start it yourself, bound to loopback:

```bash
uvx --from git+https://github.com/aywengo/kafka-sre-verifier-mcp@10e27be4af557d732a9c7c0a5ec84d2643d434bb kafka-sre-verifier-mcp --transport http
```

The default is `http://127.0.0.1:8765`. `KAFKA_SRE_VERIFIER_URL` replaces it and must be `http` on `127.0.0.1`, `localhost`, or `::1`, with no user, password, or path. `KAFKA_SRE_VERIFIER_TIMEOUT_MS` is the wait, from 50 to 30000, default 3000. An empty value leaves the default. A URL that is not loopback is not called.

If that process is down, Pi and Claude Code refuse the command. `node src/cli.mjs gate` does not call the verifier. It only prints the write-gate action. The CLI's own reads, including triage and health, do not call it either. A report does, when the model text or a proposal line contains a command, a manifest, or a config. `--no-llm` has no model text to check. OpenCode has no hook, so a suggestion there is not checked.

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
| `repair`, `block`, or `escalate` | `block`. The command does not run | Quarantine banner. Not verified advice |
| Unknown ontology, bad digest, `0.2.0` | `block` | `repair`, claim `unverified` |
| Timeout, unreachable, a status other than 200, or a reply that is not the envelope | `block` | `repair`, claim `unverified`, quarantined |
| Secret, password, token, or a Secret manifest | `block`. The body is not sent | The body is omitted from the banner |
| `--dry-run=server`, `--dry-run server` (any case), `-k` or an attached `-k` directory, a missing manifest, helm `--set-json` or `--set-literal` that cannot be checked | `block` | `block` |

The write gate still runs first. `deny`, `redirect`, and `block` are unchanged and are not sent to the verifier. A read through `sudo` or `ssh` stays `allow` when it is a read. A mutation through those wrappers stays `deny`. A Secret stays `block`. Exit 0 is still only `allow`, and only from `gate`. The verifier does not add a sixth word.

A command that was not checked cannot be shown as verified. The chat hook rewrites it (Pi) or stops the turn (Claude Code) with the verdict, the claim status, and the violation codes. "Verified and safe to run" does not survive a failed check.
