# Use a DGX Spark NVFP4 server for the CLI and dashboard summarizer

You can run the fine-tuned [`aywengo/kafka-sre-gemma4-31b-nvfp4`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-nvfp4) checkpoint (`v5.0.0-preview.2`, experimental) on an NVIDIA DGX Spark (GB10) and reach it from this harness over an SSH loopback tunnel.

**Scope: CLI and dashboard summarizer only (`config/llm.json` or `LOCAL_LLM_*`).** This guide is for one-shot summaries (`triage`, `health`, `tick`, `slack`, and the dashboard ✦ buttons). Do **not** point Pi's interactive tool-using session at `kafka-sre-gemma4-31b-nvfp4` yet — see [Why not Pi yet](#why-not-pi-yet) below.

## 1. Start vLLM NVFP4 on Spark loopback

Keep vLLM bound strictly to `127.0.0.1:8090` on the Spark (no LAN port opened) and keep request/output logging off so cluster facts are never written to Spark disk.

With the downloaded `aywengo/kafka-sre-gemma4-31b-nvfp4` folder at `$MODEL_DIR` and the pinned Blackwell vLLM image:

```bash
VLLM_IMAGE="eugr/spark-vllm@sha256:d8686cc0da9de31df2df477cebbb3f7f473ac771c8be1c0774f94e477d35220b"

docker run --rm --gpus all --ipc=host --network host \
  -e HF_HUB_OFFLINE=1 \
  -v "$MODEL_DIR:/model:ro" \
  "$VLLM_IMAGE" \
  vllm serve /model \
    --served-model-name kafka-sre-gemma4-31b-nvfp4 \
    --host 127.0.0.1 --port 8090 \
    --max-model-len 32768 \
    --gpu-memory-utilization 0.50 \
    --attention-backend TRITON_ATTN \
    --no-enable-log-requests \
    --no-enable-log-outputs
```

- `--gpu-memory-utilization 0.50` (~60.8 GiB of 121.69 GiB unified memory) leaves room for a second service on the Spark. If startup free memory is slightly under 60.85 GiB, use `0.45`–`0.48`.
- Cold start takes roughly 5.5–7 minutes on GB10. Wait until `curl -sf http://127.0.0.1:8090/health` returns 200 on the Spark.
- Measured capacity at `0.50` utilization and 32k context: `5.05` simultaneous 32k sequences with BF16 KV cache (or `9.98` with `--kv-cache-dtype fp8`, measured for speed/capacity only), holding ~10 tokens/s per stream up to 8 concurrent streams (`73.7–86.7` tokens/s aggregate).

## 2. Forward the Spark loopback port over SSH

On the workstation or bastion running `kafka-sre-harness-local`, forward local `127.0.0.1:18090` to the Spark's `127.0.0.1:8090`:

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18090:127.0.0.1:8090 <your-spark-ssh-alias>
```

Because the tunnel lands on `127.0.0.1:18090`, the harness's loopback guard stays intact and you do **not** need `LOCAL_LLM_ALLOW_REMOTE=1`.

Verify the forwarded endpoint from the workstation:

```bash
curl -sS http://127.0.0.1:18090/health
curl -sS http://127.0.0.1:18090/v1/models
```

Confirm a short completion returns plain text (no reasoning block). The curl below is a check you run yourself. The harness sends `chat_template_kwargs` when that model sets `chatTemplateKwargs` in `config/llm.json`, and leaves the field off the request when it is unset. oMLX honours it. [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records the configurable brief budget, the length-stop error, and this setting.

```bash
curl -sS http://127.0.0.1:18090/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"kafka-sre-gemma4-31b-nvfp4","temperature":0,"max_tokens":32,"chat_template_kwargs":{"enable_thinking":false},"messages":[{"role":"user","content":"Reply with the word ok."}]}'
```

## 3. Point the harness CLI and dashboard at it

Add a `spark-nvfp4` entry to your gitignored `config/llm.json` (copied from `config/llm.example.json`):

```json
{
  "default": "spark-nvfp4",
  "models": [
    {
      "name": "spark-nvfp4",
      "label": "DGX Spark NVFP4 (tunnel)",
      "baseUrl": "http://127.0.0.1:18090/v1",
      "model": "kafka-sre-gemma4-31b-nvfp4",
      "api": "openai",
      "timeoutSeconds": 120
    }
  ]
}
```

Or use the environment-variable fallback against the example incident (no `config/llm.json` or live cluster needed):

```bash
LOCAL_LLM_BASE_URL=http://127.0.0.1:18090/v1 \
LOCAL_LLM_MODEL=kafka-sre-gemma4-31b-nvfp4 \
LOCAL_LLM_API=openai \
node src/cli.mjs triage --file incidents/example-lag.json --config config/clusters.example.json
```

Note that the `LOCAL_LLM_*` environment fallback has no timeout setting and uses the client's 30-second default. Prefer `config/llm.json` with `"timeoutSeconds": 120` for routine runs, since this server decodes at about 10 tokens/s. Report summaries allow up to 600 output tokens. The dashboard's state brief, digest, note suggestion, and notes tidy allow 1500 unless that model sets `maxTokens` or `taskMaxTokens` (`brief`, `digest`, `note`, `tidy`). [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records that 1500 tokens still returned no answer on a reasoning model, so turning thinking off with `chatTemplateKwargs` is the change that produced an answer. There is no `LOCAL_LLM_MAX_TOKENS`. One environment variable cannot give different models different budgets, and `llm.json` is already where per-model settings live. Leave `LOCAL_LLM_API_KEY` unset unless you configure `--api-key` on vLLM. A model server that is down or a closed tunnel is never fatal to the harness: reports still render every fact section and state that the model was not reached.

## Why not Pi yet

`kafka-sre-gemma4-31b-nvfp4` (`dpo_e2`) was fine-tuned for single-turn RAG Q&A and summarization, with no tool-call training. In end-to-end testing against this repository's Pi setup (a ~6,800-token system prompt containing `AGENTS.md`, skills, and Pi's `<tools>` block) on a throwaway Kind cluster:

- The CLI/dashboard summarizer (`src/llm.mjs` over `http://127.0.0.1:18090/v1`) **passed** with a concise, grounded triage summary (~3.7 s).
- Pi's interactive tool-calling loop **failed** (`0` live tool calls across 4 test prompts): on cluster-inspection prompts the model reverted to writing suggested `kubectl` code blocks in prose instead of calling `bash`, and when explicitly told to call `write` it emitted a malformed hybrid tag (`<tool>write{...}</tool>`) instead of Gemma 4's native `<|tool_call>call:write{...}<tool_call|>`.

Keep Pi pointed at a tool-call-capable model (see [Pi](pi.md), [oMLX](omlx.md), or [Ollama](how-to.md#start-pi-on-ollama)) and use the Spark NVFP4 endpoint for the harness summarizer until tool-call training lands in a future milestone.
