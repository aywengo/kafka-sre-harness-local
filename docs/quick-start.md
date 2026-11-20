# Quick start

Run one incident on this machine. You need Node.js 20 or newer. You do not need a cluster, kubectl, Docker, or a model.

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
- `Model` says it was skipped.

The markdown copy is the file named on stderr. `outbox/` is gitignored.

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
