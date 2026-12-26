# FAQ

## Where do cluster names and incident text go?

Into the report on this machine: stdout and a markdown file under `outbox/`. They also go to Slack, Teams, or an `.eml` draft when that run's delivery list includes the channel and the matching variable is set. There is no database and no hosted model in this repo.

## Why is there a CLI and a Pi session?

Pi is the keyboard session. It can call a local model and MCP tools. It has no inbox: pi-routines only fire while a session is open, and pi-tag is a Slack coding bot. Cron, paging, kubectl reads, and optional delivery are the CLI in `src/cli.mjs`.

## The example report has no lag number. Is that a bug?

The playbook is `consumer-lag` because the text says lag. The CLI does not run `kafka-consumer-groups`. The "Not checked" section says the lag was not read. Quote a number only after a describe you trust returns one.

## Why did consumer lag win when the broker is also down?

Classification checks lag wording before pod wording. `orders-group consumer lag is climbing and demo-broker-0 is not ready` is `consumer-lag`. Set `"playbook": "pod-not-ready"` or `"strimzi-health"` on the incident when you want a different section. The observed lines still include the pod and the Ready condition.

## Why does `Cluster read` say `fixture`, `live`, or `unread`?

`fixture` means the incident JSON included `observed`, so kubectl was not started. `live` means at least one of the three `kubectl get` calls returned JSON. `unread` means none did. `tick` does not stamp a schedule whose read is `unread`.

## Why is a schedule still due after cron ran?

The state file records successes only. A thrown error, an unknown cluster name, or `Cluster read: unread` leaves that id out of `.state/schedules.json`. The next `tick` tries it again. A `dailyAt` slot is due only at or after `HH:MM` in its timezone. A tick at 07:00 Europe/Warsaw does not run a 07:30 slot. After a success at 07:40, that id waits for the next day's slot.

`every` measures from the last success timestamp, not from the cron minute. A `15m` schedule that succeeded at 07:02 is due again at 07:17.

## What does `tick` write, and what does it refuse to write?

It writes `.state/schedules.json` by renaming a temp file into place. It stores the UTC time of `now` for each due schedule that returned a report and whose cluster read was not `unread`. It does not store webhook URLs. Exit status is 1 when any due schedule failed. Schedules that succeeded in that same run are still stamped. When nothing is due, the state file is left as it was.

## Where does the harness remember what it did?

In `memory/`, which is gitignored. Each UTC month has `memory/actions/<YYYY-MM>/log.jsonl`. `memory/actions/index.json` lists the months. `memory/index.json` points at that index, at `memory/decisions.jsonl`, `memory/flags.jsonl`, `memory/proposals/`, and `memory/agent.md`. Decisions are architecture or infra choices. Flags record missing or wrong knowledge and skill ideas. `memory curate` turns open flags into proposals. `memory accept <id>` creates a new skill directory after you name the id. `agent.md` is how the agent should work next time. `node src/cli.mjs memory` prints the newest lines. The example shape is `examples/memory/`.

## Is there a GUI?

`node src/cli.mjs dashboard` serves a page on `http://127.0.0.1:4173/`. It shows harness files, local model availability, the latest environment loop results, open Jiras when credentials are set, and Slack drafts with `Status: not sent`. OpenCode and Claude Code remain the interactive session (`/kafka-sre` or `@kafka-sre`). Reports stay markdown files in `outbox/`.

## Can it read Slack and answer?

`slack` polls the source in `config/slack.json` (the Slack API with `SLACK_TOKEN`, or a command you configure). It drafts a local reply for a direct message or an @mention, including a thread reply. It does not call `chat.postMessage`. The first poll only stores cursors in `.state/slack.json`. A message that does not name exactly one environment does not start kubectl. A bot token cannot read DMs you have with other people. Outbound reports still use `SLACK_WEBHOOK_URL` and only when a run lists `slack`.

## Why was Slack or Teams skipped?

The schedule's `deliver` array must include `slack` or `teams`, and `SLACK_WEBHOOK_URL` or `TEAMS_WEBHOOK_URL` must be set in that process. The URL must be `https`, or loopback (`127.0.0.1`, `localhost`, `::1`, or `*.localhost`). `http://example.com/...` is skipped. A redirect is a failed request, not a second post. The URL is not printed. The markdown file is still written to the outbox.

## Does email send?

It writes an `.eml` draft next to the markdown report. You send it from your mail client. `EMAIL_TO` fills the To header. Without it, the status is `drafted-without-address`.

## Can the model call OpenAI, DeepSeek, or another remote API?

The CLI refuses a `LOCAL_LLM_BASE_URL` whose host is not loopback, unless `LOCAL_LLM_ALLOW_REMOTE=1`. Leave that unset: a hosted model, including one on Anthropic's API (`LOCAL_LLM_API=anthropic`, or `"api": "anthropic"` in `config/llm.json`), receives the facts and notes the harness sends it. Pi's Ollama example points at `http://127.0.0.1:11434/v1`. An oMLX server on a Mac uses `http://127.0.0.1:8000/v1`. The steps are in [oMLX](omlx.md). The CLI sends no API key by default, so oMLX stays on loopback with no key configured. Set `LOCAL_LLM_API_KEY` if oMLX requires one; the CLI then sends `Authorization: Bearer <value>` on `/chat/completions` and the dashboard sends it on `/models`.

## The Model section invented a kubectl flag. Which part do I trust?

The Observed section, the findings, the Cited lines when `--cite` ran, and the gaps. The model is told to restate those and it still invents flags and Strimzi fields. A fine-tune of the measured model without retrieval did not beat `qwen3.8:27b`. Thinking stays off: Pi's `defaultThinkingLevel` is `off`, and the Ollama entry sets `reasoning` to false.

## What kubectl commands does health run?

Three gets, with `--context` and `-n` from the cluster entry: `kafka`, `pods -l strimzi.io/kind`, and `events --sort-by=.lastTimestamp`, all `-o json`. It does not describe, log, exec, apply, or read Secrets. Follow-up reads such as `kubectl logs` are for you or for Pi, and the write gate still applies.

## How do I run more than one cluster?

Put one object per environment in `config/clusters.json`. Each has its own kube context, Strimzi Kafka name, Schema Registry URL, and bootstrap address. `health --cluster <name>` and a schedule's `cluster` field select one of them. `node src/cli.mjs environments` prints the names and trust levels. The example file has `lab` (`allow-all`), `demo` (`ask`), and `prod` (`read-only`).

## What does trust change?

`read-only` denies mutations. `ask` makes Pi prompt before a mutation. `allow-all` runs a write without a prompt, but still asks for each destructive call (a delete, an uninstall, `--force`, a Kafka `--delete` or `--reset-offsets`). Every mutation also needs fresh ownership evidence in the environment's `ownership` block, or it is denied at every trust level. Secrets, `kubectl exec` / `debug` / `attach` / `cp`, credentials on a command line or in tool arguments, and shell chaining stay denied on every trust level, including `allow-all`. A command with no `--context` or `--bootstrap-server` is judged by the strictest environment in the file.

## Will it show a certificate or a Secret?

Summaries drop object fields whose names match certificate, private key, password, token, secret, keystore, or truststore, and they replace PEM bodies with `[redacted]`. The collector does not `kubectl get secret`. The gate blocks `kubectl get secret`, `Secret`, and `--raw` URLs under `/secrets` or `/secret`. `kubectl config` and `kubectl create token` are blocked. A flag whose name contains token, password, secret or credential, and a value such as `password=...`, are blocked in kubectl, oc, helm and Kafka commands, so `helm --set auth.password=...` is refused. An MCP tool's argument keys and string values get the same check at any depth, and an MCP string with a shell character (`;`, `&`, `|`, a backtick, `<`, `>`, a newline, `$(` or `${`) is blocked. Environment trust does not unlock those.

A Ready message that merely contains the word "certificate" is still a message. Field names and PEM blocks are what get removed.

## Why is the broker MCP off?

`.pi/mcp.json` ships `brokers.enabled` false. The image is `aywengo/kafka-brokers-mcp:v1.1.0` and its entrypoint is `kafka_brokers_unified_mcp.py`. The variables it needs are not confirmed, so none are filled in. Schema Registry is the viewer image `aywengo/kafka-schema-reg-mcp:stable`, also disabled until you set `enabled` and a real `SCHEMA_REGISTRY_URL`.

## What happened to kafka-sre-agents?

The public repo URL returned 404. This tree does not guess an entrypoint. Cluster reads are kubectl.

## Does `gate` run the command?

No. It prints `allow`, `ask`, `deny`, `redirect`, or `block` and exits. With `--config`, the action follows that file's trust and ownership evidence. Pi uses the same rules before the `bash` tool, the PowerShell tool, and a `!` command. `ask` runs the command only after you accept the prompt. `deny`, `redirect` and `block` never run.

Shell chaining is `block` even around a read: `;`, `&&`, `|`, backticks, `$()`, `${}`, and redirects. Run one command.

## What is a replication throttle of 0?

The tightest throttle. It is not a cleared throttle. Clear a throttle with the broker's remove-throttle action. Setting the rate to 0 tightens it.

## Which clock is in the report?

`When:` is Europe/Warsaw, with a numeric offset, including on a `dailyAt` schedule that uses another `timezone` for its slot. The state file stores UTC (`toISOString`). Pass Kafka tool arguments with an explicit offset, for example `2026-11-20T09:00:00.000+01:00`.

## Why did the registry get called on a health check?

`health` and `tick` turn the registry probe on. `triage` turns it on when the incident's `playbook` field is `strimzi-health`, when the playbook is `schema-registry`, or when you pass `--probe-registry`. Wording that only falls through to `strimzi-health` does not probe. The probe is `GET /subjects` on `schemaRegistryUrl`, with a 5 second timeout and no redirect. Up to 15 subject names are included in the report. An empty URL adds a line that the URL is not set. A schema playbook also adds a gap that the registry was not called.

## Can I commit `config/clusters.json`?

The filename is gitignored, together with `config/schedules.json`, `outbox/`, `.state/`, kubeconfigs, `runbooks/`, and `*.eml`. Commit `config/*.example.json` only. Those examples use the synthetic context `kind-strimzi` and the cluster name `demo`.

## The local model was not reached, and the schedule did not fail. Is the report usable?

Yes. Facts are collected before the model call. A refused URL, a down port, or a timeout leaves `Model` unused and still writes the outbox. `tick` stamps that run when the cluster read succeeded.

## Which Node versions run the tests?

Node.js 22.16.0 or newer. `node:sqlite` needs a flag before 22.13.0, and it has no FTS5 search until 22.16.0, which the memory index uses. The suite is not run on an earlier 22. `node --test tests/` is the command, and the directory is loaded through `tests/index.js`.
