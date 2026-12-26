# Quick start

Run one incident on this machine. You need Node.js 22.16.0 or newer. You do not need a cluster, kubectl, Docker, or a model.

[Pi](https://pi.dev) is the harness to use. Claude Code and OpenCode are the other two this repository supports. [`scripts/start.sh`](#run-the-dashboard) installs Pi when it is missing, then starts the dashboard and Pi web.

From a checkout of this repo:

```bash
node --version
node src/cli.mjs triage \
  --file incidents/example-lag.json \
  --config config/clusters.example.json \
  --no-llm
```

`npm run triage:example` is the same triage with the report written under `outbox/`.

## What the report is telling you

The example file already contains observed facts, so the CLI does not call kubectl. Stdout is the report. Stderr is the delivery result, `local: written` plus a path.

Check these lines:

- `Playbook: consumer-lag`. The text mentions lag, so that playbook wins over the broker not being ready.
- `Cluster read: fixture`. Facts came from the incident file.
- `Pod demo-broker-0` and `CrashLoopBackOff`.
- `Ready=False (NotReady): Under-replicated partitions`.
- `Consumer lag was not read`. The report must not contain a lag number. The fixture does not have one, and the CLI does not query consumer groups.
- The certificate planted in the fixture is the text `SHOULD_NOT_APPEAR`. It must be absent.
- `When:` is Europe/Warsaw with a numeric offset, for example `2026-11-20T18:00:00.000+01:00 Europe/Warsaw`.
- `Cited` says nothing was cited, and `Hypothesis` reads `- None.` Nothing is asked of the verifier without `--cite`.
- `Model` says it was skipped.

The markdown copy is the file named on stderr. `outbox/` is gitignored.

## Run the dashboard

The dashboard is the local page for harness health, each environment's last check, and Slack drafts waiting for review. Pi web is the chat beside it.

From this directory:

```bash
scripts/start.sh
```

The script checks Node.js and Pi. Pi needs Node.js 22.19 or newer. When either is missing, Homebrew installs Node and npm installs Pi (`npm install -g --ignore-scripts @earendil-works/pi-coding-agent`). It does not use sudo. It then starts both pages. Ctrl-C stops what the script started. A page that is already up is left as it is.

- Dashboard: `http://127.0.0.1:4173/`
- Pi web: `http://127.0.0.1:7690/`

Pi web stays on this machine, and LAN mode stays off. It is the published `pi-rpc-web` page behind `scripts/pi-web.mjs`, which runs every chat in this project with its write gate, answers only its own page, and fills the message box when the dashboard's Pi button opens it ([Pi](pi.md#the-ways-to-use-it) has the details). Its first start fetches `pi-rpc-web` from npm. When `~/.local/share/kafka-sre/pi-web` exists, that launcher is started instead.

The steps below are the same thing by hand.

1. Install a harness. Pi is the recommended one:

   ```bash
   npm install -g --ignore-scripts @earendil-works/pi-coding-agent
   ```

   Claude Code and OpenCode are the other two. Install one of those when that is the tool you already use. Pi and Claude Code run every command through the write gate. OpenCode starts through `node scripts/opencode-safe.mjs`, which needs every environment to be `read-only`, and its gate covers less (see [OpenCode](opencode.md)), so keep it to reads. Which harnesses are supported, and how each is guarded, is in [Supported harnesses](../README.md#supported-harnesses). Starting Pi on a local model is [How-to: start Pi on Ollama](how-to.md#start-pi-on-ollama). Claude Code and OpenCode are [How-to: use OpenCode or Claude Code](how-to.md#use-opencode-or-claude-code).

2. From this directory, start the page and leave the process running:

   ```bash
   node src/cli.mjs dashboard
   ```

   Stderr prints `dashboard: http://127.0.0.1:4173/`. Open that address. It listens on `127.0.0.1` only. `--port` chooses another port.

3. The page reads `config/clusters.json`. With that file absent it still opens and says no environments are loaded. The synthetic environments are:

   ```bash
   node src/cli.mjs dashboard --config config/clusters.example.json
   ```

The Pi, Claude, and OpenCode buttons on a cause appear once `config/debug.json`, `config/claude.json`, or `config/opencode.json` exists. Copy each from the matching file in `config/` whose name ends in `.example.json`. What the rest of the page shows is in [How-to: open the local dashboard](how-to.md#open-the-local-dashboard).

## What to do next

| You have | Read |
| --- | --- |
| A kube context for a Strimzi namespace | [How-to: point at a cluster](how-to.md#point-at-a-cluster) |
| A cron host or a bastion that should check on a timer | [How-to: run tick from cron](how-to.md#run-tick-from-cron) |
| Pi and a local model for an interactive session | [How-to: start Pi on Ollama](how-to.md#start-pi-on-ollama), or [oMLX on a Mac](omlx.md) |
| A question about a result you did not expect | [FAQ](faq.md) |

`node src/cli.mjs help` prints the commands. `clusters` with no flags lists the synthetic environments (`lab`, `demo`, `prod`) and their trust, and does not contact Kubernetes:

```bash
node src/cli.mjs clusters
```
