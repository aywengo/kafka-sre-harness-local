# Pi, and the models behind it

## What Pi is here

[Pi](https://pi.dev) is the coding agent that does the interactive, tool-using work in this project. The harness has two halves with different jobs:

| | Pi | The CLI and dashboard (`node src/cli.mjs`) |
| --- | --- | --- |
| Job | An open-ended session: read a cluster, follow a lead, run commands, ask you before changing anything | Fixed procedures: health checks, ticks, grouping findings, drafts, memory |
| Tools | Yes: `kubectl`, Kafka tooling, optional MCP servers | None. The model is asked one question and answers with text |
| Writes | Only through the write gate | Only the actions you press, or a schedule's own checks |
| Model | Pi's own provider list (`~/.pi/agent/models.json`) | The harness's model list (`config/llm.json`, or `LOCAL_LLM_*`) |

The CLI finds and records the facts. Pi is where you work from them. The project makes the two meet in three places: Pi loads the project's rules, skills and write gate from `.pi/` and `AGENTS.md`; the dashboard's **Debug** button opens a Pi chat with a cause's bundle already typed in; and both read and write the same `memory/`.

## The ways to use it

The skills Pi loads are the shared set in `skills/`; `.pi/skills` is a link to it, as `.claude/skills` is for Claude Code. Pi and Claude Code both run commands through the write gate. The README's [Supported harnesses](../README.md#supported-harnesses) says which harnesses are supported and how each is guarded.

**In a terminal.** Start `pi` in the project folder and `/trust` the project once, so `.pi/extensions/write-gate.js` and `.pi/skills/` load. The gate classifies every tool call and shell command before it runs: reads pass, anything that changes state or touches Secrets is held for your confirmation or blocked. That covers Pi's own file tools too: `edit`, `write` and any tool the gate does not know ask you first, naming the tool and the file path, and are refused when there is no UI to ask; `read`, `grep`, `find` and `ls` run without a question. See [Architecture](architecture.md#write-gate) and [FAQ](faq.md).

**In the browser, the Pi web UI.** A chat page on `http://127.0.0.1:7690/`, from the published `pi-rpc-web` extension, started by `scripts/start.sh` through this project's launcher, [`scripts/pi-web.mjs`](../scripts/pi-web.mjs). The extension runs unmodified behind it, pinned to the version the launcher was written for, on a loopback port of its own. The launcher is what makes it fit this project:

- **Every chat runs in this project's folder, with the write gate and skills.** `pi-rpc-web` starts one `pi --mode rpc` per chat, in whatever folder the page names. Such a process cannot ask whether to trust the project, so on its own it skips `.pi/` and the gate with it. The launcher points it at [`scripts/pi-web-child.sh`](../scripts/pi-web-child.sh) instead, which runs `pi --approve --no-session --mode rpc` here, whatever folder, session or flags the page asked for. The page's folder picker does not change where a chat runs. Chats are not saved.
- **It answers only its own page.** A request whose `Host` is not its loopback address, or whose `Origin` is another site, gets a 403, and so does the WebSocket the chat runs over, so a web page open in the same browser cannot start an agent that has a shell. No other site can put the page in a frame. The port `pi-rpc-web` listens on behind it is closed to everything but the launcher: [`scripts/pi-web-guard.js`](../scripts/pi-web-guard.js), a small extension loaded only into the pi that hosts `pi-rpc-web`, refuses any request or WebSocket without the key the launcher makes for each run, and takes the key out of the environment the chats inherit.
- **It reads `#prefill=`**, the text the dashboard's Pi button sends, into the message box. It only fills the box and takes the text out of the address bar. Nothing is sent until you press Enter.
- It binds to loopback only and never enables LAN mode. The page always opens on this project (`?cwd=<project>`), so a plain `http://127.0.0.1:7690/` is a ready chat.

Stock `pi-rpc-web` on its own does none of this, so do not start it with `pi --rpc-web` for this project. A launcher of your own at `~/.local/share/kafka-sre/pi-web` (or named by `PI_WEB_LAUNCHER`) is started instead when it is there. `PI_WEB_PORT` changes the port.

**From the dashboard, the Pi button** (called Debug before). Next to **Dig** on a cause. It opens `http://127.0.0.1:7690/?cwd=<project>#prefill=<text>`, a new chat whose message box holds the bundle. Nothing is sent until you read it and press Enter. Set it up with `config/debug.json` (see [How-to](how-to.md#open-the-local-dashboard)).

The dashboard has no chat of its own. Pi is the only conversational surface.

## Two model lists, on purpose

Pi and the harness each have their own, and they are configured separately. Changing one does not change the other.

### Pi's models: `~/.pi/agent/models.json`

These are for Pi sessions: the terminal and the Pi web UI (and so the dashboard's Pi button). One file, several providers. `/model` in Pi lists them all and selects one.

```json
{
  "$schema": "https://pi.dev/schemas/models.schema.json",
  "providers": {
    "omlx": {
      "baseUrl": "http://127.0.0.1:8000/v1",
      "api": "openai-completions",
      "apiKey": "<key, or a dummy when the server has none>",
      "models": [{ "id": "<id from GET /v1/models>", "name": "oMLX local", "contextWindow": 16384, "reasoning": false }]
    },
    "gateway": {
      "baseUrl": "https://llm-gateway.example.com",
      "api": "anthropic-messages",
      "apiKey": "<key>",
      "models": [{ "id": "<model id>", "contextWindow": 262144, "reasoning": true }]
    }
  }
}
```

- `api` is `openai-completions` for oMLX, Ollama and llama.cpp, and `anthropic-messages` for an Anthropic-style gateway.
- `id` must be one the server lists. `contextWindow` should match what the server really runs with: the local setup measured for this project is thinking off and a 16384-token window.
- Keep the file mode `600`. The key is read from here, never from the repository.
- **Where the text goes.** Pi sends the whole session to its model, including command output. A local provider keeps cluster facts on the machine. A hosted one does not. Use a local model for live cluster work if that matters, and a hosted one for work that does not touch cluster output.
- Restart `pi` (and the Pi web UI's launcher) after editing. Ready snippets: [Ollama](how-to.md#start-pi-on-ollama), [oMLX](omlx.md).

Answers the dashboard's model writes use the same friendly, plain voice as the `no-ai-slop` skill that the agents load (see [How-to](how-to.md#knowledge-and-memory-in-the-dashboard)).

Pi's system prompt for this project comes from `.pi/APPEND_SYSTEM.md` (committed); `~/.pi/agent/APPEND_SYSTEM.md` adds a personal one for every project.

### The harness's models: `config/llm.json`, or `LOCAL_LLM_*`

These are the dashboard's own models, kept apart from Pi, Claude Code and OpenCode, which each have their own model setup in their own tools and are not managed here. They are for the CLI and the dashboard: the restated report in `triage`, `health`, `tick` and `slack`, **Curate with the model**, **Suggest with the model**, **Write a brief**, **Tidy notes**, and scheduled checks that opt in. Each is one question and one answer, with no tools, so the model is never able to run anything.

Copy `config/llm.example.json` to `config/llm.json` (gitignored once copied), and list the models:

```json
{ "default": "omlx",
  "models": [
    { "name": "omlx", "label": "oMLX (local)", "baseUrl": "http://127.0.0.1:8000/v1",
      "model": "my-model-id", "apiKeyEnv": "OMLX_API_KEY", "timeoutSeconds": 600 },
    { "name": "ollama", "baseUrl": "http://127.0.0.1:11434/v1", "model": "my-ollama-model" } ] }
```

- A key is **never written in this file**. `apiKeyEnv` names an environment variable (in `.env`, which the harness loads but you never commit) that holds it. A model with no `apiKeyEnv` sends no key.
- `api` is `openai` (the default: oMLX, Ollama, llama.cpp, most gateways) or `anthropic` (Anthropic's Messages API, or a gateway that exposes it). `config/llm.example.json` has both kinds.
- `baseUrl` must be on this machine (`127.0.0.1`, `localhost`, `::1`), unless that one model sets `allowRemote: true`. A hosted model, Anthropic's included, is never on this machine, so it needs `allowRemote: true`, and then the facts and notes the ✦ buttons and reports send **leave this machine**. Leave it off to keep cluster facts local.
- `timeoutSeconds` is how long each call may take. A 27B local model takes about 30 seconds per answer, so give the slow ones a generous value.
- `maxTokens` (a whole number from 100 to 8000) and `taskMaxTokens` (`brief`, `digest`, `note`, `tidy`) set the output budget for the state brief, the digest, a suggested note, and tidy notes. The task's own value wins, then `maxTokens`, then 1500. Report summaries and Curate do not read them. `chatTemplateKwargs`, such as `{"enable_thinking": false}`, is sent on an OpenAI-style request when it is set, and left off when it is not. [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records that 1500 tokens still returned no answer on a reasoning model, and that turning thinking off did. There is no `LOCAL_LLM_MAX_TOKENS`. One environment variable cannot give different models different budgets, and this file is where per-model settings live.
- **`LOCAL_LLM_BASE_URL`, `LOCAL_LLM_MODEL`, `LOCAL_LLM_API_KEY` and `LOCAL_LLM_API` are the fallback**, always one of the choices (named `env`). With no `config/llm.json` they are the only model.

### One place or both

`config/llm.json` takes `"mode": "single"` or `"hybrid"`. A missing mode means single, so a current file keeps calling the one selected model and nothing else.

single is one place. The selected model is the only call. It does not fall back to another model. A loopback baseUrl (`127.0.0.1`, `localhost`, `::1`, or a name ending in `.localhost`) is local. `allowRemote: true` is remote. Choosing omlx or ollama is the local place, and choosing a hosted model is the remote place.

hybrid uses both, and both are required:

- `"local"` names a local model in the list (ollama or omlx).
- `"remote"` names a remote model in the list.

A private call goes only to the local model. The harness never calls the remote model for it. A call is private when the caller passes `private: true`. Set that on a summarize path whose packet is kubectl logs, pod logs, or other sensitive tool output. The report, journal, brief, note, and proposal packets are reduced facts and records, so those calls stay ordinary. An ordinary summary tries the remote model first. After a provider error, it calls the local model. A provider error is a connection failure, a timeout, or HTTP 429, 500, 502, 503, or 504. A successful answer, an empty answer, and a programming error do not fall back.

Examples, with placeholder model ids and no keys: [single, on this machine](../config/llm.single-local.example.json), [single, hosted](../config/llm.single-remote.example.json), and [hybrid](../config/llm.hybrid.example.json). `config/llm.example.json` stays a valid list of both kinds.

In single mode, which one is used, in order: the one you chose (the **Model** chip in the dashboard's top strip, or `--llm <name>` on one command), then `"default"` in the file, then `LOCAL_LLM_*`, then the first model in the file. With more than one to choose from, the chip is a dropdown, and your choice is saved in `.state/llm-selection.json`. hybrid does not use that choice for the call. It uses the `local` and `remote` names in the file.

Scheduled checks use the model only when the schedule says `"llm": true`; `tick --no-llm` overrides it for one run. The cron wrapper loads only `LOCAL_LLM_*` and the variables `apiKeyEnv` names from `.env`, and nothing else from it.

More detail: [How-to, Use the local summarizer](how-to.md#use-the-local-summarizer).

## Which model does what

| You are doing | Model used | Configured in |
| --- | --- | --- |
| Chatting in a terminal `pi` | Pi's selected model | `~/.pi/agent/models.json`, `/model` |
| Chatting in the Pi web UI, or pressing the dashboard's Pi button | Pi's selected model | the same |
| A report summary from `triage`, `health`, `tick`, `slack` | single: the chosen model. hybrid: the remote model, then the local model after a provider error | `config/llm.json` or `LOCAL_LLM_*` |
| A dashboard button marked ✦ | the same | the same, the Model chip |
| A private summary (kubectl logs, pod logs, or other sensitive tool output) | hybrid: the local model only. single: the chosen model | the same |

A model that is down is never fatal to the harness. Reports still carry every fact section, with the *Model* line saying the model was not reached, and a ✦ button says plainly that it failed and changes nothing.
