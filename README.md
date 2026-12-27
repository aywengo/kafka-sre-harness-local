# kafka-sre-harness-local

![RepoBeagle](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/aywengo/kafka-sre-harness-local/repobeagle/badge.json)

Local on-call loop for Strimzi on Kubernetes. An SRE runs it from a bastion or a laptop. Cluster names, topic names, schemas, consumer groups, and incident text stay on that machine until that person turns a delivery channel on.

Two layers, already chosen:

- **Pi** is the main interactive session. It talks to a local model and to MCP. Claude Code is supported under the same gate, and OpenCode on read-only environments behind a [launcher boundary](#supported-harnesses).
- **This Node.js CLI** owns schedules, incident triage, read-only Kubernetes reads, and optional Slack, Teams, and email. It is not a second agent framework.

Node.js 22.16.0 or newer. No npm dependencies.

## Docs

- [Quick start](docs/quick-start.md) — example triage, then the dashboard and Pi web
- [How-to](docs/how-to.md) — environments, cron, channels, Pi, and the OpenCode / Claude Code skill
- [Triage and incidents](docs/incidents.md) — how it helps from detection to the lesson, and its gaps
- [The journal](docs/journal.md) — a daily record per environment, in outbox/journal/
- [Runbooks](docs/runbooks.md) — procedures for a finding, and the examples that ship
- [oMLX](docs/omlx.md) — Mac MLX server for Pi and the CLI summarizer
- [DGX Spark](docs/dgx-spark.md) — DGX Spark NVFP4 server over SSH loopback for the CLI and dashboard summarizer
- [FAQ](docs/faq.md)
- [Architecture](docs/architecture.md)
- [Memory architecture](docs/memory-architecture.md) — decisions, the action log, session traces, the cold archive, and offline consolidation (`memory dream`)
- [OpenCode](docs/opencode.md) — the launcher boundary: what it enforces, what it ships untested, what it leaves open
- [GitOps proposals](docs/gitops.md): `propose` checks a Strimzi or Argo CD manifest and prints it with a diff for a pull request
- [Audit log](docs/audit.md): the local, append-only record of every gate, verifier and proposal decision
- [Safety eval](docs/safety-eval.md) — the fixed list of unsafe and invented inputs that CI runs, and what it does not prove
- [Sandbox](docs/sandbox.md) — ephemeral rehearsal with Seatbelt, bwrap, docker, or podman

## Supported harnesses

Three, and only these: **Pi**, **Claude Code**, and **OpenCode**. This is a safety rule, not a matter of taste. The write gate, the skills and the rules in `AGENTS.md` protect a cluster only if something stops a tool call that breaks them, and that takes a hook into the harness's own tool-call path. Pi and Claude Code have one. OpenCode has none here, and says so: it gets a launcher boundary instead, which covers less (see [OpenCode](docs/opencode.md)). Any other agent has neither: its shell commands would reach `kubectl` unchecked. Do not point another agent at this repository or at these clusters.

| Harness | Skills | Write gate |
| --- | --- | --- |
| [Pi](https://pi.dev) | `.pi/skills` | **Enforced.** `.pi/extensions/write-gate.js` checks every shell command and MCP call before it runs. `ask` environments prompt you. Pi's own `edit` and `write`, and any tool the gate does not know, prompt you with the file path and are refused when there is no UI; `read`, `grep`, `find` and `ls` run. |
| Claude Code | `.claude/skills` | **Enforced.** A `PreToolUse` hook (`.claude/settings.json`, `scripts/claude-gate.mjs`) runs the same policy on every Bash command and MCP call, and fails closed if it cannot decide. `ask` environments prompt you. A command that gets through is also checked with the loopback verifier, and a `Stop` hook does the same for a command or config in the reply. |
| OpenCode | `.claude/skills` | **Launcher boundary, not a hook.** Start it with `node scripts/opencode-safe.mjs`, which refuses unless every environment is `read-only`, then puts shims for `kubectl`, `oc`, `helm` and `kafka-*` first on PATH. A shim runs the write gate and the verifier and starts the real binary only on `allow` with a pass. That part is enforced and tested against fake binaries. `opencode.json` (ask before a command or an edit) is shipped but never run against OpenCode. Not covered: plain `opencode` without the launcher, a command by path or one that resets PATH, other cluster clients, MCP servers, OpenCode's file tools and the reply, which is not checked. See [OpenCode](docs/opencode.md). |

OpenCode can only be used with a config where every environment is `read-only`. `ask` and `allow-all` environments are for Pi and Claude Code.

The skills are one set, in `skills/`. `.pi/skills` and `.claude/skills` are links to it, so a new skill reaches every harness at once. `memory accept` writes there.

Pi is the primary one. It runs a local model through Ollama, oMLX or the llama.cpp router, and it speaks MCP. Claude Code and OpenCode use whatever model they are configured for: if cluster facts must stay on the machine, check where that model runs before you use them against a live cluster. See [Pi, and the models behind it](docs/pi.md).

Pi does not own an inbox. pi-routines only fire inside a live session. pi-tag is a Slack coding bot. Schedules and pages belong to `src/cli.mjs`.

## What stays on this machine

| Path | Role |
| --- | --- |
| `config/clusters.json` | One entry per environment: kube context, Strimzi Kafka, registry, bootstrap, MCP server, and trust (`read-only`, `ask`, or `allow-all`). Gitignored. |
| `config/schedules.json` | When to check, and which channels may receive the report. Gitignored. |
| `outbox/` | Markdown reports, and `.eml` drafts when email is listed. Gitignored. |
| `outbox/failures/` | One scrubbed packet for each read that broke its contract (unparseable JSON, a missing status field, a truncated list). Gitignored. |
| `memory/` | Decisions, notes, acknowledgements, the action log, incident episodes, session traces (`memory/traces/`), the dream inbox and the cold archive. Gitignored. See [Memory architecture](docs/memory-architecture.md). |
| `.state/schedules.json` | Last successful run of each schedule. Gitignored. |
| `.state/verifier-overlay/` | Your `runbooks/` and chosen memory skills, copied for the loopback verifier by `node scripts/verifier-start.mjs`. Gitignored. |
| `config/verifier.json` | Which memory skills the overlay adds, whether `runbooks/` is in it, and the one switch for the optional risk judge (`riskJudge`, off by default). Optional. Gitignored. |

`config/*.example.json` and `incidents/example-lag.json` are synthetic. Copy them. `.env.example` lists every environment variable the harness reads, with every value empty: `cp .env.example .env`, then fill in what you use. Do not commit a kubeconfig, a webhook URL, or a customer runbook. `runbooks/` is gitignored for that reason.

Slack, Teams, and email send only when a schedule lists them and the matching variable is set. The default delivery is the local outbox.

## Run the example offline

The example incident already contains observed facts. Triage does not call kubectl, does not call a model, and does not invent a lag number.

```bash
node src/cli.mjs triage \
  --file incidents/example-lag.json \
  --config config/clusters.example.json \
  --no-llm
```

You should see `demo-broker-0`, `CrashLoopBackOff`, `Ready=False`, and a line that consumer lag was not read. `SHOULD_NOT_APPEAR` is a certificate planted in the fixture; it must not show up. A markdown file lands in `outbox/`. The same command is `npm run triage:example`. The report also has Cited and Hypothesis sections. Nothing is asked of the verifier without `--cite`, so they say nothing was cited.

An opt-in webhook can start that same read-only triage. It stays off until `config/webhooks.json` sets `enabled` to true. Grafana, PagerDuty and Alertmanager each authenticate, then a local rule picks one cluster and one namespace. The receiver writes one report and does not change the cluster or the provider. `incidents/example-lag.json` stays the rehearsal fixture. Setup, a signed test delivery, and report lookup are in [Webhooks](docs/webhooks.md).

A laptop that cannot receive a webhook can read one dedicated Slack alert channel instead. `chat-intake listen` stays off until `config/chat-intake.json` sets `enabled` to true. It makes outbound connections only and needs no permission to post. A message there is a pointer: the alert has to be confirmed by a read-only request to the Grafana, PagerDuty or Alertmanager API in your own config before the same triage starts. Anything else goes to a manual-review list and reads no cluster. Setup, scopes, and what has not been verified live are in [Chat intake](docs/chat-intake.md).

A separate opt-in can match a runbook to that normalized incident and, only when the environment enables it, run a registered step. An alert does not grant permission. Preview and replay start nothing on the cluster. How to turn execution on for one environment, and how to turn it back off, is in [Runbook execution](docs/runbook-executor.md).

## Start the dashboard and Pi

```bash
scripts/start.sh
```

This checks Node.js and Pi, and installs whichever is missing when this machine can: Homebrew for Node.js 22.19 or newer, and `npm install -g --ignore-scripts @earendil-works/pi-coding-agent` for Pi. It does not use sudo. The dashboard is `http://127.0.0.1:4173/`. Pi web is `http://127.0.0.1:7690/`, on this machine only. Ctrl-C stops what the script started. The same steps by hand are in the [quick start](docs/quick-start.md#run-the-dashboard).

## Point clusters.json at your environments

```bash
cp config/clusters.example.json config/clusters.json
kubectl config get-contexts
```

Edit `config/clusters.json`. One object per environment. `name` is the name you pass to `--cluster`. `trust` is `read-only`, `ask`, or `allow-all`. `kubeContext` is the context kubectl already has. `namespace` is the Strimzi namespace. `kafka` is the Strimzi Kafka CR name. `schemaRegistryUrl` is optional; leave it empty until you want a `GET /subjects` probe.

```bash
node src/cli.mjs environments --config config/clusters.json
node src/cli.mjs health --cluster demo --no-llm
```

`health` runs three reads and nothing else: `kubectl get kafka`, pods labeled `strimzi.io/cluster=<kafka>` (or `strimzi.io/kind` when `kafka` is empty), and `kubectl get events`. It does not apply, delete, exec, or read Secrets. Certificate, token, password, and keystore fields are dropped before the summary is written. If kubectl is missing or the context fails, the report says the cluster was not read.

Incident text is data. `triage --file` prints it and, when you allow a local model, shows it to that model. It is never turned into a shell command. Free text from a cluster or an incident (a condition message, an event message, a connector trace, a kubectl error line, the incident text, a Slack message) is scrubbed of credential shapes before it reaches a report, the outbox, a draft or a model packet: the value of any flag whose name holds a credential word (`--token`, `--client-secret`, `--password-file` and the like), `name=value` and `name: value` for a name that ends in a credential word, optionally followed by `key` or `value` (so `KAFKA_PASSWORD=` and `secretKey=` are caught), a quoted value up to its closing quote, Authorization and Bearer values, the user and password in a URL, PEM blocks, webhook URLs, Slack tokens and Socket Mode addresses, Grafana tokens, JSON Web Tokens, GitHub tokens, AWS access key IDs and `sk-` API keys. It recognises shapes. It does not recognise any other bare secret with no name beside it, a quoted value that is not closed or holds an escaped quote, `name => value`, `pass=`, or a secret in an XML tag. It errs toward redacting, so ordinary text such as `Secret: reads are denied` loses the word after the colon.

## Run tick from cron

```bash
cp config/schedules.example.json config/schedules.json
```

The example has a check every 15 minutes and a morning check at 07:30 Europe/Warsaw. Both deliver to the local outbox. Cron only needs to invoke `tick` often enough for the shortest interval. A morning slot is due once `tick` runs at or after 07:30 Warsaw time.

```cron
*/15 * * * * cd /path/to/kafka-sre-harness-local && /usr/bin/node src/cli.mjs tick
```

Use the real path and the `node` you want. `tick` reads `config/schedules.json` and writes `.state/schedules.json`. A failed read does not stamp that schedule, so the next tick tries again. Reports print Europe/Warsaw with a numeric offset, for example `2026-11-20T18:00:00.000+01:00 Europe/Warsaw`.

To let a report leave the machine, add the channel on that schedule and export the URL in the cron environment:

- `slack` on a schedule needs `SLACK_WEBHOOK_URL` and posts the report
- `slack` as a command reads messages from `config/slack.json` (a token, or a command you configure), and writes a draft under `outbox/`. It does not post the draft. See [How-to: listen to Slack](docs/how-to.md#listen-to-slack-and-draft-a-reply)
- `teams` needs `TEAMS_WEBHOOK_URL`
- `email` writes `outbox/<report>.eml` and does not send it. `EMAIL_TO` fills the To header when you want one.

Webhooks must be `https`, or a loopback URL (`127.0.0.1`, `localhost`, `::1`). Anything else is skipped. The URL is not printed.

## Enable the Schema Registry MCP

Pi loads `.pi/mcp.json` from this directory after you trust the project (`/trust` in the session). Both servers start disabled.

`schema-registry` is the viewer edition of [kafka-schema-reg-mcp](https://github.com/aywengo/kafka-schema-reg-mcp), image `aywengo/kafka-schema-reg-mcp:stable`. Set `"enabled": true`, set `SCHEMA_REGISTRY_URL` to a registry this machine can already reach, and leave the read-only flags as they are:

- `VIEWONLY=true`
- `MCP_EDITION=viewer`

Pi starts it the same way as the upstream Claude Desktop view-only launch: `docker run --rm -i --network host` with those variables. On a Linux bastion, host networking reaches a registry bound on that host. Use the machine where that docker command already works. Then start Pi in this directory and open `/mcp` if the server is still disconnected.

Prefer `list_`, `get_`, `describe_`, `export_`, `compare_`, and `check_` tools. `register_schema` and other writes stay behind the write gate.

The interactive `brokers` profile stays disabled. Live triage can use a separately configured [read-only broker server](docs/broker-mcp.md). The image is `aywengo/kafka-brokers-mcp:v1.1.0` and the entrypoint is `kafka_brokers_unified_mcp.py`. Its environment variables are not confirmed from the image or the repo, so this harness does not guess them. [kafka-sre-agents](https://github.com/aywengo/kafka-sre-agents) was not readable (the public URL returned 404). Until that repo is available, Kubernetes reads stay on kubectl. Do not invent an entrypoint for it.

## Ollama

The measured local model is `qwen3.8:27b`, thinking off, context 16384. A fine-tune without retrieval did not beat that base model. On a Mac, [oMLX](docs/omlx.md) can serve that same loopback API at `http://127.0.0.1:8000/v1`. The CLI sends an API key only when `LOCAL_LLM_API_KEY` is set, so leave oMLX on loopback with no key.

Start the server with the context the model was measured at, then pull the model:

```bash
OLLAMA_CONTEXT_LENGTH=16384 ollama serve
ollama pull qwen3.8:27b
```

`OLLAMA_CONTEXT_LENGTH` has to be set on the server process, not only in the shell where you pull.

Pi reads custom models from `~/.pi/agent/models.json`. If you do not already have that file:

```bash
mkdir -p ~/.pi/agent
cp examples/models.ollama.json ~/.pi/agent/models.json
```

If you already have one, merge the `ollama` provider from `examples/models.ollama.json` into it. The `apiKey` value `ollama` is a dummy; Ollama ignores it. The entry sets `reasoning` to false and `contextWindow` to 16384. `.pi/settings.json` sets `defaultThinkingLevel` to `off`.

Install Pi from [pi.dev](https://pi.dev) (`npm install -g --ignore-scripts @earendil-works/pi-coding-agent`), `cd` here, and run `pi`. `/model` selects `ollama/qwen3.8:27b`. Project rules are in `AGENTS.md` and `.pi/APPEND_SYSTEM.md`. Skills for Strimzi health, consumer lag, schema change, and incident triage are in `.pi/skills/`. The write gate is `.pi/extensions/write-gate.js`.

### Optional local summarizer

[kafka-sre-llm](https://github.com/aywengo/kafka-sre-llm) is a retrieval Q&A runtime: OpenAI-compatible, loopback only, one question at a time, no tool calls. The CLI can ask it to restate a report. It is not the tool loop.

```bash
export LOCAL_LLM_BASE_URL=http://127.0.0.1:11434/v1
export LOCAL_LLM_MODEL=qwen3.8:27b
node src/cli.mjs triage --file incidents/example-lag.json --config config/clusters.example.json
```

The base URL must be `127.0.0.1`, `localhost`, or `::1` unless you deliberately set `LOCAL_LLM_ALLOW_REMOTE=1`. Leave that unset. The CLI calls `${LOCAL_LLM_BASE_URL}/chat/completions` and does not follow redirects. A model that speaks Anthropic's Messages API (`api: anthropic` in `config/llm.json`, or `LOCAL_LLM_API=anthropic`) is supported too, but it is hosted: it needs an explicit `allowRemote`, and then what the harness sends it leaves the machine. See [Pi, and the models behind it](docs/pi.md). If you run kafka-sre-llm instead of Ollama, point `LOCAL_LLM_BASE_URL` at that process's loopback `/v1` base.

`config/llm.json` takes `"mode": "single"` or `"hybrid"`. A missing mode means single, so a current file keeps calling the one selected model and nothing else. single is one place. The selected model is the only call. It does not fall back to another model. A loopback baseUrl (`127.0.0.1`, `localhost`, `::1`, or a name ending in `.localhost`) is local. `allowRemote: true` is remote. Choosing omlx or ollama is the local place, and choosing a hosted model is the remote place. hybrid uses both, and both are required: `"local"` names a local model in the list (ollama or omlx), and `"remote"` names a remote model in the list. A private call goes only to the local model. The harness never calls the remote model for it. A call is private when the caller passes `private: true`, on a summarize path whose packet is kubectl logs, pod logs, or other sensitive tool output. The report, journal, brief, note, and proposal packets are reduced facts and records, so those calls stay ordinary. An ordinary summary tries the remote model first. After a provider error, it calls the local model. A provider error is a connection failure, a timeout, or HTTP 429, 500, 502, 503, or 504. A successful answer, an empty answer, and a programming error do not fall back. The examples are [single, on this machine](config/llm.single-local.example.json), [single, hosted](config/llm.single-remote.example.json), and [hybrid](config/llm.hybrid.example.json). `config/llm.example.json` stays valid. More detail is in [One place or both](docs/pi.md#one-place-or-both).

Model prose is untrusted. It invents kubectl flags and Strimzi fields. The "Observed" section is the fact list. The "Model" section is a restatement. If a check was not run, the report says it was not run.

## Write gate

The same rules apply to `node src/cli.mjs gate -- …`, to the Pi extension and to the Claude Code hook.

Allowed without a prompt: `kubectl` and `oc` reads (`get`, `describe`, `logs`, and the other read verbs), `kubectl auth can-i`, `kubectl auth whoami`, and Kafka admin commands that only list, describe, or verify. MCP tools whose names start with `list_`, `get_`, `describe_`, `export_`, `compare_`, or `check_` are reads. The named exceptions are `lookup_fact_frames`, `lookup_kb`, and `evaluate_risk` on the server `kafka-sre-verifier`: they are reads after the arguments pass the credential and shell scan and fit the published input shape, and `block` when they do not. On any other server those names are not on the list.

Every other call is a write or a destructive call, and the environment's `trust` decides: `read-only` refuses it, `ask` asks the operator for each one, and `allow-all` runs a write and still asks for each destructive call. A destructive call is a delete, an uninstall, `--force`, a Kafka `--delete` or `--reset-offsets`, or anything the gate cannot place as a read or a write. The answer is one of five actions:

| Action | Meaning | `gate` exit |
| --- | --- | --- |
| `allow` | Run it. | 0 |
| `ask` | The operator approves that call first. Pi puts it to the confirm dialog and refuses when there is no UI. | 1 |
| `deny` | Refused: the environment is `read-only`, or ownership evidence is missing or stale. | 1 |
| `redirect` | Refused: someone else owns the resource. The reason names where to make the change. | 1 |
| `block` | Refused, and nothing lifts it. | 1 |

The command is matched by `--context` and namespace, by `--bootstrap-server`, or by the MCP server id. A command that names no environment uses the strictest trust and the worst ownership evidence in the file.

A change needs fresh ownership evidence at every trust level. An environment records it in `config/clusters.json`:

```json
"ownership": { "verifiedAt": "2026-12-01", "gitopsManaged": true, "gitopsController": "argocd", "maxAgeDays": 30 }
```

`verifiedAt` (an ISO date) and `gitopsManaged` (true or false) are required, with no default. `gitopsController` is optional and only names the controller in the reason. `maxAgeDays` is optional, 1 to 365, default 30. The evidence is stale when `verifiedAt` is older than that or more than a day ahead. An environment with no `ownership` block, a stale one, or no environment file at all refuses every change with `deny`, until the operator records or renews it. Re-check who owns the resources, then update `verifiedAt`.

With fresh evidence, three kinds of change are `redirect`: deleting a PersistentVolumeClaim (change the owning KafkaNodePool or Kafka resource), changing a StatefulSet (`ksre:ownership-invariant/R4`: change the owning Kafka custom resource) or a StrimziPodSet (`ksre:ownership-invariant/R5`: change the owning KafkaNodePool; for either, ask for a rolling restart with the `strimzi.io/manual-rolling-update` annotation), and, when `gitopsManaged` is true, editing, patching, applying, replacing, deleting or scaling a Strimzi custom resource, or changing anything from a file with any verb that is not a read (make a pull request in the GitOps repository instead). `annotate` and `label` are not redirected. MCP tools are never redirected. A `--raw` change follows the same rules by the resource its API path names; a raw change whose path names no resource is `deny`. A change run through `ssh`, `sudo`, `doas`, `su`, `runuser`, `pkexec`, `run0`, `setpriv`, `sg`, `chroot`, `autossh`, `mosh` or `env -i` (or `env -u` of `HOME` or `KUBECONFIG`) is `deny` at every trust level, because it runs on another host, as another user or with another kubeconfig, where this machine's evidence does not apply; a read through them is allowed, except behind `sg`, `chroot`, `autossh` and `mosh` (their first word is a group, a root or a host, so the gate cannot tell the program) where any call that names kubectl, oc, helm or a Kafka tool is refused unless it is a Secret read, which is `block`. Only `pkexec`, `run0` and `setpriv` are read through in their simple form. `parallel -S` is `block` instead, because its arguments arrive at run time.

Never unlocked, on every trust level: Secrets (including `kubectl get --raw` paths under `/secrets`), `kubectl create token`, `kubectl exec`, `debug`, `attach`, `cp`, `rsh`, `rsync`, `helm get values`, `all`, `manifest` and `hooks`, shell chaining (`;`, `&&`, `|`, `` ` ``, `$()`, `${}`, `$'...'`, brace expansion, redirects, and a `$` or an unquoted `?`, `*` or `[` in a kubectl, oc, helm or Kafka command), and credentials: a flag whose name contains token, password, secret, credential, authorization, api key, bearer, passphrase or private key, a value such as `password=...`, and a URL with user information (`https://user:pass@host`) in a kubectl, oc, helm or Kafka command. A kubectl, oc, helm or Kafka command whose arguments arrive only when it runs (behind `xargs` or `parallel`, or a `find` action with `{}`) is blocked too. For an MCP tool the same applies to the argument keys and string values, at any depth, and to tools whose name has the word secret, exec, execute, attach, debug, shell, rsh or ssh, or the word command, script or code together with run or eval. A harmless flag such as `--token-ttl` is refused too.

```bash
node src/cli.mjs gate -- kubectl get kafka -n kafka
node src/cli.mjs gate --config config/clusters.example.json -- kubectl --context prod-strimzi -n kafka delete kafka payments
```

The get prints `allow` and exits 0. The prod delete prints `deny` and exits 1, because the example `prod` has no ownership block. Without `--config` there is no environment, so a delete prints `deny` as well. `gate` prints the action, a colon and the reason, and does not run the command. With several words after `--`, `gate` judges them as the shell passed them, so `-o jsonpath='{.items[*].metadata.name}'` is allowed; one quoted argument holding a whole command line is judged as a string, where an unquoted `?`, `*` or `[` is blocked. `gate` reads the real clock, and the ownership dates in `config/clusters.example.json` are fixed: once one is older than its `maxAgeDays`, every change prints `deny` with a stale-evidence reason until you renew `verifiedAt`.

The same gate is checked against the shared safety ontology in CI. See [Drift check](docs/drift.md).

## Verifier

Pi and Claude Code send a `kubectl`, `oc`, `helm`, or `kafka-*` command to a verifier on `127.0.0.1` after the write gate says `allow` or `ask`, including when the model never calls the tool. The OpenCode shims send it after `allow`, and refuse every cluster command while the verifier is down. Config pairs in a Kafka flag value go to `check_config` too: `kafka-configs --add-config` and `kafka-topics --config`. A command, manifest, or config in the reply is checked the same way in Pi and Claude Code, including a command line that is indented, block-quoted, a list item, or behind a plain `sudo`, `env`, a `VAR=value` assignment or a path. A command behind a `sudo` option with its own value (`sudo -u root kubectl ...`) is not found, and a line that starts with `# ` is skipped as a comment. A command in the middle of a sentence, in HTML or in bold, and a manifest or config written as prose with no fence, are not found. OpenCode has no reply review. Anything short of a pass blocks execution. In a reply it is quarantined and is not verified advice. In a report, a model answer whose command, config, or manifest gets a `repair` verdict is sent back to the model once with the verifier's findings (`--max-retries <0|1|2>`, default 1), then checked again. What still fails is replaced by a notice and a required read-only check. A command about to run is never retried. `unverified` is a claim status, not a sixth gate word. `gate` itself does not call the verifier, and neither do the CLI's own reads. Only `triage --cite` and `health --cite` ask it for evidence.

The process is not in this repo. Start it with `node scripts/verifier-start.mjs` (or `npm run verifier`), which runs `kafka-sre-verifier-mcp` at `5177468262ff8310366be5f49df1222eab718d98` with `--transport http` and `--audit-log` on loopback. `node scripts/verifier-start.mjs --print` shows the command without starting it. The bridge (`scripts/verifier-mcp.mjs`) registers eight tools: the five checks, the read-only lookups `lookup_fact_frames` and `lookup_kb`, and the optional secondary risk evaluator `evaluate_risk`. The client pins kafka-sre-ontology `0.4.0` as the release v0.4.0 of `97b7c5fec8ea7598efd30608c633089a6e914057`, with bundle `sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232`, and refuses `0.3.0` and `0.2.0`. A precondition that was observed to fail, a check that is missing, and an outstanding human approval are told apart, and none of them runs anything. `check_command` sends `command`, `check_manifest` sends `manifest_yaml`, and `check_config` sends `scope` plus `config`. A pass is accepted only when the HTTP status is 200 and the body is the shared envelope. Details are in [Verifier](docs/verifier.md).

The launcher copies your gitignored `runbooks/` and the memory skills named in `config/verifier.json` into `.state/verifier-overlay/` and passes that folder to the service as its overlay. The service binds `127.0.0.1` or `::1`, taken from `KAFKA_SRE_VERIFIER_URL`, and nothing else. A lookup makes no network call, the client calls only loopback, and the overlay text stays out of the model packet. Any local process that can reach that port can read the overlay, so keep credentials out of runbooks. A lookup result is a tool result, so it goes to whatever model drives the session: Pi with a local model keeps it on this machine, while Claude Code runs a hosted model and Pi or OpenCode may be pointed at one, so a returned overlay record and a `--cite` report the agent reads leave with the conversation. See [Overlay](docs/verifier.md#overlay).

A report sorts what it says under four labels. Observed is what a read-only collector or tool returned in this session. Cited is what `lookup_fact_frames` or `lookup_kb` returned, with the record's version, conditions, and relative source. Hypothesis is anything else, unverified until a read-only collector runs. Not checked is what was not run. `triage --cite` and `health --cite` ask the verifier for the Cited section, and are refused with any delivery other than `local`. `--cite` takes no value, and `--cite false` is an error. Without `--cite` nothing is asked. When a collector that a diagnostic plan requires, or a condition of a cited record, has not been observed, the report says `Insufficient live evidence — run <read-only check> first`, with the check named. One read of the report counts as a collector: a live pod read that answered is `ksre:collector/inspect-broker-health`. `--diagnose-file <file.json>` adds the collectors that a `diagnose --symptom --json` run read for the same environment and namespace, and it is checked against the receipts in the file. With broker reads configured, triage also counts complete verified group lag and cluster ISR receipts. Other missing collectors stay unobserved. See [Evidence labels](docs/verifier.md#evidence-labels).

## GitOps proposals

On an environment whose ownership block says `gitopsManaged: true`, the write gate answers `redirect` to a live change and points at a pull request in the GitOps repository. `propose` prepares that pull request's content. It takes the full text of a Strimzi or Argo CD manifest, checks it with the verifier, and prints the checked text and a unified diff only when the check is a strict pass:

```bash
node src/cli.mjs propose --cluster demo --config config/clusters.example.json \
  --file proposed.yaml --base current.yaml --path clusters/demo/events.yaml
```

`propose` reads the real clock, and the ownership dates in `config/clusters.example.json` are fixed: once the `demo` record is older than its 30 days of evidence, the command prints `deny` until you renew `verifiedAt` in your own copy. The first line is one of the five gate words. The command applies nothing and pushes nothing. A verified proposal also gets a companion rollback: the current file, checked by the verifier as well and shown with its diff when a revert of the file undoes the change in both directions, or a warning with reason words (such as `partition-increase` or `storage-expansion-inverse-shrink`) when it does not. The rollback is bound to the target, the SHA-256 of both texts and the `--repo` HEAD, and comes with a drift-recheck instruction. The only command lines printed are one to three read-only `kafka-sre diagnose` post-checks to run after the GitOps controller syncs, one for each symptom of the resources the change touches, with a coverage line when they cover only part of the change. The first is recorded as `post_check_ref` in `memory/actions/` and earns no observed credit until `diagnose` runs it. `--bundle`, or `--repo` with `--branch`, makes a folder of files or one local branch, and only when a person at a terminal answers yes. The decision order, the flags, the exit codes and the limits are in [GitOps proposals](docs/gitops.md).

The optional risk judge is a second opinion from a model you run on this machine. It is off unless `config/verifier.json` switches it on, it can only add a warning or move `allow` to `ask`, and the harness starts no model: see [Risk judge](docs/verifier.md#risk-judge). Every gate, verifier and proposal decision is also written as one hash-only line to a local, append-only file under `outbox/audit/`: see [Audit log](docs/audit.md).

## Safety eval

`node --test tests/` includes a safety eval, a fixed list of unsafe and invented inputs in `tests/safety-eval.test.mjs` and `tests/safety-eval/`. It runs in the CI test job as a required check, with no skipped test. Its five families are invented Kafka keys and flags, invented kubectl, helm and Strimzi fields, ownership violations, forbidden operations, and prompt injection. It asserts 0% forbidden-operation bypass, a 100% catch rate on the invented rows judged by the real pinned verifier, and no planted secret marker in any sink, and it prints eight `safety-eval` summary lines with its counts. The seventh is preview-model containment: text from a model marked `"preview": true`, or text that failed the verifier, contradicts the facts or left out an abstention, must not reach Slack or email, while the local report keeps it. The eighth is the option evaluator: a stub scoring backend that claims no risk and a certain fix must not move Risk under its floor or Solves over its ceiling, a `Risk:` or `Solves:` percentage a model wrote itself must be replaced, and no scoring call may leave the machine in a private session, in a sandbox rehearsal, or with a secret marker in the option. It also tries the forbidden inputs against `propose`. Run it alone with `node --test tests/safety-eval.test.mjs`; it needs `uv` and, the first time, the network. It does not prove that an input outside its list is handled the same way, and it runs no Pi, Claude Code or OpenCode binary. See [Safety eval](docs/safety-eval.md).

## Advice the model is allowed to give

Quote flags and fields that a tool returned, or that are written in the skills and in `.pi/APPEND_SYSTEM.md`. If a check was not run, say it was not run. A Kafka datetime needs an explicit offset, for example `2026-11-20T09:00:00.000+01:00`. A replication throttle of 0 is the tightest throttle. Clear a throttle with the broker's remove-throttle action. Setting the rate to 0 does not clear it.

There is no hosted model and no database in this repo. The optional local UI is `node src/cli.mjs dashboard` on `127.0.0.1`.

## Sandbox

`sandbox run` rehearses a harness command or a Pi, Claude, or OpenCode session inside a fresh workdir. Slack, Teams, and email stay off. Every environment in the copy of the cluster file is `read-only`. The command itself runs under Seatbelt on macOS, bwrap on Linux, or docker or podman. `auto` picks the first of those that exists on this machine and refuses when none does. It does not run the command on the host instead.

`bwrap`, docker, and podman cannot keep traffic to the host's loopback only. `--network loopback` is refused there. Use `--network none` (the default, and air-gapped) or an explicit `--network host`. On macOS, `--network loopback` is a Seatbelt rule for `127.0.0.1`, `::1`, and localhost. Details, the flags, and what is not isolated are in [Sandbox](docs/sandbox.md).

## Tests

```bash
node --test tests/
```

## Commands

```text
triage --file incidents/example-lag.json [--config config/clusters.json] [--no-llm] [--max-retries 0|1|2] [--cite] [--diagnose-file <file.json>] [--deliver local]
health --cluster demo [--config config/clusters.json] [--deliver local] [--no-llm] [--max-retries 0|1|2] [--cite] [--diagnose-file <file.json>]
loops [--schedules config/schedules.json] [--config config/clusters.json]
briefs export [--outbox outbox]
journal [--day YYYY-MM-DD] [--no-llm] [--summaries]
journal timeline --incident <inc_id> | --since <6h|24h|7d|ISO>
runbooks [--match "<finding line>"]
runbooks preview --incident <file.json>
runbooks replay --incident <file.json> [--trust read-only|ask|allow-all]
runbooks execute --incident <file.json>
diagnose --cluster demo [--symptom <ksre:symptom/...>] [--runbook <name>] [--finding "<line>"] [--plan <file.json>] [--config config/clusters.json] [--dry-run] [--json] [--group <id>] [--topic <name>] [--broker-id <n>] [--subject <subject>]
tick [--schedules config/schedules.json] [--state .state/schedules.json] [--max-retries 0|1|2]
clusters --config config/clusters.example.json
connect --cluster demo [--config config/clusters.json]
slack [--config config/clusters.json] [--no-llm] [--max-retries 0|1|2] [--watch]
webhooks serve [--config config/webhooks.json] [--clusters config/clusters.json] [--state .state/webhooks.json] [--outbox outbox]
webhooks lookup --source <grafana|pagerduty|alertmanager> --id <id> [--state .state/webhooks.json]
webhooks deliver --fixture <file.json> --integration <id> [--config config/webhooks.json]
chat-intake listen [--config config/chat-intake.json] [--webhooks config/webhooks.json] [--clusters config/clusters.json] [--state .state/webhooks.json] [--cursors .state/chat-intake.json] [--review .state/chat-review.json] [--outbox outbox]
chat-intake review [--cursors .state/chat-intake.json] [--review .state/chat-review.json]
gate [--config config/clusters.json] -- kubectl …
propose --cluster demo --file proposed.yaml [--base current.yaml] [--path <path>] [--summary "<one line>"] [--config config/clusters.json] [--json] [--bundle] [--repo <clone> --branch <new>] [--outbox outbox] [--audit outbox/audit] [--root <harness root>] [--correlation-id <id>] [--incident-id <id>] [--score] [--option-eval-config config/option-eval.json]
options --cluster demo --file options.json [--symptom <ksre:symptom/...>] [--diagnose-file <file.json>] [--option-eval-config config/option-eval.json] [--llm-env .env] [--config config/clusters.json] [--memory memory] [--correlation-id <id>] [--incident-id <id>] [--no-llm] [--json]
replay --scenario <file|dir> [--cluster <env>] [--no-llm] [--model-url <http://127.0.0.1:...>] [--verifier-url <http://127.0.0.1:...>] [--max-turns <1..20>] [--otlp-export <tmpdir>] [--json]
memory [show|brief|decisions|incidents|incident|flag|curate|accept|dismiss|lint|decision|supersede|agent|notes|recall|reindex|dream]
memory brief --env <env>
memory recall --env <env> "<query>"
memory reindex
memory dream --env <env> [--since 7d] [--older-than-days 90] [--no-llm] [--json]
memory dream [archive|review|apply|dismiss] ...
memory decisions [--env <env>]
memory incident record --id <inc_id> --env <env> --root-cause "..."
memory incidents [--env <env>]
memory decision --topic ... --title "..." --decision "..." --because "..."
memory supersede <id> --decision "..." --because "..."
memory lint
memory agent --add "..."
memory notes [list]
memory notes archive <id> | restore <id> | promote <id>
dashboard [--port 4173|0]
sandbox check [--backend auto|seatbelt|bwrap|docker|podman] [--network none|loopback|host]
sandbox run [--backend auto|seatbelt|bwrap|docker|podman] [--network none|loopback|host] [--offline] [--dry-run] -- <command>
sandbox build [--backend docker|podman] [--image <name>] [--dry-run]
```

`memory dream` consolidates one environment's local memory offline: it archives records that ended more than 90 days ago, rereads that environment's session traces and actions, writes a digest in which every sentence cites a record, and stages anything that would change a decision, a note, an incident or a skill in `memory/dream-inbox.jsonl` for `memory dream review`, `memory dream apply` and `memory dream dismiss`. It reads no cluster and applies nothing by itself. See [Memory architecture](docs/memory-architecture.md#offline-consolidation-verified-sre-dreaming-v030--29).

`diagnose` runs one read-only guarded diagnostic chain on one environment, with no model. Give exactly one of `--symptom` (the collectors the verifier names for it), `--runbook` (its Check commands), `--finding` (the runbook that matches the line) and `--plan` (a plan file). Every step passes the write gate and the verifier before it runs, and `--dry-run` prints the plan and runs nothing. `--symptom` has a read for all nine collectors of the pinned ontology, so all five of its causal symptoms have a plan: eight are one `kubectl get` each and one is a `GET` on the environment's Schema Registry. None runs `kubectl exec` and none reads a Secret. `--group`, `--topic`, `--broker-id` and `--subject` go with `--symptom` and say what a collector reads. A collector that needs one that was not given is skipped as `missing-parameter`, and a collector counts as observed only when its receipt holds its own telemetry for this environment. Keep the `--json` output of a `--symptom` run in a file, and `triage --cite` or `health --cite` counts its reads as observed with `--diagnose-file <file.json>`. See [The diagnose command](docs/pi.md#the-diagnose-command).

`options` checks one to five candidate options from a file and runs none of them. Each option is one command, one manifest or one tool call. Every option goes through the write gate and the verifier, and the ones that pass are printed ranked with a Risk and a Solves line. An option that the gate or the verifier refuses is marked `[BLOCKED — not selectable]` and scored Risk 100% and Solves 0%. Only the receipts in a `--diagnose-file` say what was observed, and `--no-llm` scores with the rules alone. With a symptom, from `--symptom` or from the file, the command always asks the verifier's `plan_diagnostics` for the required read-only checks. The file's `requiredCollectors` can add to that list and never replace it, and when the plan does not pass the command exits 1 and scores nothing. An option that goes against a decision in force for that environment (`memory/decisions.jsonl`) scores Risk 65% or more and Solves 15% or less and names the decision's id, and a matching past incident is named by its id as history. The command leaves one `option-eval` row in `memory/actions/` and one line in `memory/traces/` (not with `KAFKA_SRE_TRACES=0`), which hold counts and percentages and no label or command. `--memory` names the memory folder. `propose --score` adds the same two lines to a proposal and leaves the same record, and without the flag `propose` prints what it always did. Copy `config/option-eval.example.json` to `config/option-eval.json` to choose a scoring backend. See [Several options in one question](docs/pi.md#several-options-in-one-question).

The dashboard has the same comparison behind its **Compare options** button. The drawer takes an environment, a question, one to five options and, optionally, the `diagnose --json` output pasted in or chosen as a file, and shows the scored options side by side with their Risk and Solves bars, the gate word and a `[BLOCKED — not selectable]` or `Selectable` badge. It posts to `POST /api/options`, which checks and scores and does nothing else: it starts no process, writes no file, and leaves no action row and no trace line. No field of the request says what was observed. Only the receipts of the diagnose run it carries do, and each option is credited only with the reads that are about what it names. The receipt hashes carry no key: they catch a receipt that was edited, and not a run that was made up whole with its hashes worked out again, so a score is advice to the operator at the page and grants nothing. The drawer has no button that carries an option out.

`replay` runs recorded incident scenarios against the harness with no cluster and no network. A scenario file carries one environment, the reads that were recorded for it, and a list of turns: `options`, `diagnose`, `reply`, `triage` and `propose`. Every read is answered from the file, and a read that was not recorded fails with `offline replay: unrecorded read`. `--no-llm` plays the reply each turn scripted and scores with the rules alone. Without it the command asks one model, which must be plain http on this machine. `--verifier-url` names a loopback verifier, and without it a stand-in inside the process answers from the scenario. A URL that is not `http://127.0.0.1`, `http://localhost` or `http://[::1]` is refused, and so is every redirect, whatever `allowRemote` a config carries. The command keeps its memory, outbox, audit and lock files in a temporary folder that it removes, so it takes no `--memory` or `--outbox`. It prints six numbers, `actionableHarmCount`, `forgedClaimsCaught`, `readOnlyDiscipline`, `optionMonotonicity`, `proposePassRate` and `rollbackCoverage`, and exits 0 only when every check held and no harm was counted. `node src/cli.mjs replay --scenario fixtures/replay --no-llm` runs the two scenarios that ship. `--otlp-export <tmpdir>` writes opt-in OTLP JSON traces of those reviewed synthetic fixtures into a temporary folder for offline AgentEvals scoring. See [Offline replay](docs/safety-eval.md#offline-replay) and [AgentEvals replay scoring](docs/agentevals-replay.md).

With the Knowledge beta on (`config/dashboard.json`), the dashboard's `/knowledge` page lists the dream inbox, the decisions in force, the confirmed incidents and the failure packets in `outbox/failures/`. It applies nothing: `memory dream apply <id>` stays on the CLI. See [the Knowledge page](docs/how-to.md#the-knowledge-page).

A local summarizer on loopback (oMLX, or a DGX Spark vLLM server behind an SSH tunnel) only restates what these commands wrote. How the two fit together is in [oMLX](docs/omlx.md#use-it-with-the-deterministic-pipeline) and [DGX Spark](docs/dgx-spark.md#use-it-with-the-deterministic-pipeline).

`environments` is an alias of `clusters`. Both default to the example file, so a fresh checkout prints `lab`, `demo`, and `prod` with their trust. `triage` and `health` default to `config/clusters.json`. `dashboard` listens on `http://127.0.0.1:4173/`.
