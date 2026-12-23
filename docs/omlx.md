# Run the local model on oMLX

[oMLX](https://github.com/jundot/omlx) is an MLX inference server for Apple Silicon. It speaks the OpenAI chat API on loopback. Choosing omlx or ollama is the local place, and choosing a hosted model is the remote place. See [single and hybrid](pi.md#one-place-or-both). Pi uses it as the interactive model. The CLI uses it as the optional one-shot summarizer. oMLX does not replace the CLI, and it does not run the Schema Registry MCP. That MCP stays in Pi.

Use this on a Mac. A Linux bastion keeps the [Ollama](how-to.md#start-pi-on-ollama) path. oMLX needs Apple Silicon and macOS 15 or newer.

The original measured setup for this repo is thinking off and a 16384-token context. That 16384 figure is the historical measured context. The Ollama tag for that setup is `qwen3.8:27b`. oMLX does not use that tag. Its model id is the directory name under the model folder, or the id returned by `GET /v1/models`. The Pi screen recipe below uses a 32768-token window.

## Install and start on loopback

Homebrew:

```bash
brew tap jundot/omlx https://github.com/jundot/omlx
brew install jundot/omlx/omlx
omlx start
```

Or install the macOS app from the [oMLX releases](https://github.com/jundot/omlx/releases). The app adds `~/.omlx/bin/omlx`.

The default server is `127.0.0.1` port `8000`, with models in `~/.omlx/models`. Leave the bind on loopback. oMLX refuses a non-loopback bind unless an API key is set.

If oMLX has no key configured, leave `LOCAL_LLM_API_KEY` unset. If you do set an API key on the oMLX server, also set `LOCAL_LLM_API_KEY` to the same value in the CLI's environment. The CLI summarizer (`src/llm.mjs`) and the dashboard's Models panel (`src/dashboard.mjs`) both send it as `Authorization: Bearer <value>` when it's set, and send no `Authorization` header when it's unset. A key on the server with no matching `LOCAL_LLM_API_KEY` makes the CLI summarizer fail with HTTP 401. Pi has its own key setting in `~/.pi/agent/models.json` (`apiKey`), independent of `LOCAL_LLM_API_KEY`.

Check the process:

```bash
curl -sS http://127.0.0.1:8000/health
curl -sS http://127.0.0.1:8000/v1/models
```

`/v1/models` lists the ids you may pass as `LOCAL_LLM_MODEL` and as the Pi model id. Place an MLX checkpoint in its own subdirectory of `~/.omlx/models`, or download one from the admin UI at [http://127.0.0.1:8000/admin](http://127.0.0.1:8000/admin). A Qwen 3.8 27B MLX build is the same family as the measured Ollama model. Use the id oMLX prints, not `qwen3.8:27b`, unless that string is actually the directory name.

## Turn thinking off and set the context

This CLI posts `model`, `temperature`, `max_tokens`, and `messages`, plus `chat_template_kwargs` when the model in `config/llm.json` sets `chatTemplateKwargs`. For a model that reasons before it answers, set it there:

```json
{ "name": "reasoner", "baseUrl": "http://127.0.0.1:8000/v1", "model": "MODEL_ID", "chatTemplateKwargs": { "enable_thinking": false } }
```

oMLX honours `chat_template_kwargs`. [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records the whole change: a configurable budget for the state brief, digest, note suggestion, and notes tidy, a clear error when the call stops on the token limit, and `chatTemplateKwargs`. A direct call at 1500 tokens still returned no answer, only reasoning, with `finish_reason=length`. The same request with `enable_thinking` set to `false` returned a normal answer in about 22 seconds. The field is sent only on the `openai` API, and only a few plain values are accepted (true or false, a number, short text). When `chatTemplateKwargs` is unset, the request leaves it off. Thinking can also be switched off in the oMLX admin UI. With thinking left on, the budget is spent on reasoning and `<think>` blocks are stripped before the answer is kept.

`maxTokens` is a whole number from 100 to 8000. `taskMaxTokens` is an object whose only keys are `brief`, `digest`, `note`, and `tidy`, each the same kind of number. For one of those tasks the budget is `taskMaxTokens` for that task, then the model's `maxTokens`, then 1500. Report summaries and Curate still send 600 and do not read those fields. There is no `LOCAL_LLM_MAX_TOKENS`. One environment variable cannot give different models different budgets, and `llm.json` is already where per-model settings live. See [Several models](how-to.md#several-models-and-choosing-one).

A fine-tune or any other model you are still evaluating can be marked as a preview, in `config/llm.json` or with `LOCAL_LLM_PREVIEW=1` beside the other `LOCAL_LLM_*` variables:

```json
{ "name": "candidate", "baseUrl": "http://127.0.0.1:8000/v1", "model": "MODEL_ID", "preview": true }
```

The report's *Model* section then starts with `A preview local model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.`, the dashboard's Model chip shows a `preview` tag, and the model's text is withheld from Slack, Teams and email, which get one line that says why. The local `outbox/` report keeps the whole text. `KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1` withholds every model's text from those channels, preview or not. See [Several models](how-to.md#several-models-and-choosing-one).

When a brief-type task uses that budget and nothing remains after thinking blocks are stripped, the error names the stop (`finish_reason=length` on the OpenAI shape, `stop_reason=max_tokens` on the Anthropic shape) and says to raise `maxTokens` or `taskMaxTokens` for that model, or to turn thinking off. A report summary or Curate, which stay at 600, says to turn thinking off with `chatTemplateKwargs` in `config/llm.json` or in the model server. An empty answer that did not hit the limit still says the model returned an empty answer.

In the admin UI, open the model and set:

- max context window to `32768` (`max_context_window`)
- thinking off (`enable_thinking` false)

The recommended Pi screen uses 32768. At 16384 Pi reserves 4096 tokens and clamped turn-1 `max_completion_tokens` to 59, whereas at 32768 Pi sends the full 2048 on initial and follow-up turns. The 16384 window in the measured setup at the top of this page is the original measured context. The server `max_context_window` has to match the Pi recipe below.

Those values are stored in `~/.omlx/model_settings.json` under the model directory name. If a force lock is holding `enable_thinking` on, turn that lock off and set the value to false. The global sampling default is often larger than 32768. The per-model window is the one that must match this harness.

Confirm a short completion has no reasoning body:

```bash
curl -sS http://127.0.0.1:8000/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"MODEL_ID","temperature":0,"max_tokens":32,"messages":[{"role":"user","content":"Reply with the word ok."}]}'
```

Replace `MODEL_ID` with the id from `/v1/models`. The `content` field should be the short answer. A long `reasoning_content`, or a `<think>` block, means thinking is still on. Fix the model setting before pointing the harness at it.

oMLX also has its own MCP switch. Leave it off. Schema Registry tools are started by Pi from `.pi/mcp.json`, not by the model server.

## Point Pi at oMLX

Install Pi if you have not already (`npm install -g --ignore-scripts @earendil-works/pi-coding-agent`). Merge an `omlx` provider into `~/.pi/agent/models.json`. Create the file from this snippet when you do not already have one. Replace `MODEL_ID`.

```json
{
  "$schema": "https://pi.dev/schemas/models.schema.json",
  "providers": {
    "omlx": {
      "baseUrl": "http://127.0.0.1:8000/v1",
      "api": "openai-completions",
      "apiKey": "omlx",
      "models": [
        {
          "id": "MODEL_ID",
          "name": "oMLX local",
          "reasoning": false,
          "input": ["text"],
          "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
          "contextWindow": 32768,
          "maxTokens": 2048
        }
      ]
    }
  }
}
```

`apiKey` is a dummy so Pi will call the endpoint. With no oMLX key configured, loopback accepts the request. `reasoning: false` is Pi's thinking level. `.pi/settings.json` already sets `defaultThinkingLevel` to `off`. The Qwen template is controlled by the oMLX setting above, not by this flag.

From this repo:

```bash
pi
```

Trust the project (`/trust`) so the write gate and skills load. `/model` selects `omlx/MODEL_ID`.

## Point the CLI summarizer at oMLX

The summarizer restates a finished report. It does not call kubectl and it does not choose flags. The sections above Model stay authoritative.

```bash
export LOCAL_LLM_BASE_URL=http://127.0.0.1:8000/v1
export LOCAL_LLM_MODEL=MODEL_ID
node src/cli.mjs triage \
  --file incidents/example-lag.json \
  --config config/clusters.example.json
```

The example incident includes observed facts, so this command does not need a cluster. Stdout should still name `demo-broker-0` and say consumer lag was not read. The Model section is a restatement from oMLX. Leave `LOCAL_LLM_ALLOW_REMOTE` unset. The host must stay `127.0.0.1`, `localhost`, or `::1`. The CLI refuses redirects.

For cron, export the same two variables in the crontab environment and keep `omlx start` running before `tick`. A down server still writes the fact sections. Model then says it was not reached, and a successful cluster read is still stamped.

`node src/cli.mjs triage ... --no-llm` skips oMLX even when the variables are set. `npm run triage:example` passes `--no-llm`.

### Use it with the deterministic pipeline

The reads, the write gate, the verifier and the memory stores work with no model. oMLX restates what they wrote. The same holds for a DGX Spark vLLM server behind an SSH loopback tunnel (see [DGX Spark](dgx-spark.md#use-it-with-the-deterministic-pipeline)): only the base URL differs.

```bash
node src/cli.mjs diagnose --cluster demo --symptom ksre:symptom/broker-crashloop --json > diagnose.json
node src/cli.mjs health --cluster demo --cite --diagnose-file diagnose.json
node src/cli.mjs sandbox run --offline -- triage --file incidents/example-lag.json --config config/clusters.example.json --no-llm
node src/cli.mjs memory dream --env demo
node src/cli.mjs memory dream review --env demo
```

- `diagnose` runs one guarded chain of reads and never calls a model. The loopback verifier has to be running: it names the collectors for the symptom, and the write gate and the verifier pass each read. See [The diagnose command](pi.md#the-diagnose-command).
- `health --cite --diagnose-file` (or `triage`) writes the fact sections from the reads, the verifier's lookups and the receipts in the diagnose file. oMLX writes the Model section under them. `--cite` asks the loopback verifier, says so under Not checked when it is not running, and is refused with any delivery other than `local`.
- `sandbox run --offline` rehearses a command with `KUBECONFIG=/dev/null`. Its default `--network none` reaches no model, and no `LOCAL_LLM_*` variable is passed to the command, so give the rehearsed command `--no-llm`. On macOS, `--network loopback` is the mode that can reach `127.0.0.1`. See [Sandbox](sandbox.md).
- `memory dream --env <env>` asks oMLX for the digest prose, because it is on loopback. The verifier gate and the citation lock then decide which sentences are kept. `--no-llm` writes one fixed sentence for each record. See [Offline consolidation](memory-architecture.md#offline-consolidation-verified-sre-dreaming-v030--29).
- The dashboard's [`/knowledge` page](how-to.md#the-knowledge-page) shows the dream inbox, the decisions in force, the confirmed incidents and the failure packets. It reads local files and asks no model for those lists.

In Pi, with `KAFKA_SRE_PI_DIAGNOSTIC_PLAN=1`, the harness runs a `<DIAGNOSTIC_PLAN>` when the model writes one (see [Guarded diagnostic chains](pi.md#guarded-diagnostic-chains)). The fine-tuned `kafka-sre-gemma4-31b-nvfp4` checkpoint was not trained to call tools or to write that block, so with it interactive Pi tool calling and a model-written plan wait for tool-call fine-tuning (M10). See [Why not Pi yet](dgx-spark.md#why-not-pi-yet).
