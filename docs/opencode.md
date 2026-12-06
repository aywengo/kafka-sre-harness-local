# OpenCode

OpenCode is the one supported harness with no hook into its tool calls here. There is no OpenCode plugin: OpenCode's plugin documentation does not state that a hook can stop a tool call, and no OpenCode binary was available to prove one. What exists is a launcher boundary. A launcher refuses to start OpenCode unless a set of checks holds, and it puts shims for `kubectl`, `oc`, `helm` and the Kafka tools first on OpenCode's PATH. This page says what that covers and what it does not. It is not a hook, and it does not make OpenCode as safe as Pi or Claude Code.

OpenCode can only be used with a config where every environment is `read-only`. `ask` and `allow-all` environments are for Pi and Claude Code.

## Start it

```bash
npm run verifier        # in another terminal; every cluster command is refused without it
node scripts/opencode-safe.mjs
```

The full form is:

```bash
node scripts/opencode-safe.mjs [--check] [--opencode-bin <name-or-path>] [--] [opencode args...]
```

`--check` and `--opencode-bin` are the launcher's own, and only before the first other argument. Everything else goes to OpenCode untouched. `--check` runs every check and writes the shims, prints one `ok:` line for each step, removes its own shim folder and does not start OpenCode. Run it first on a new machine. `--opencode-bin` names the OpenCode binary when it is not called `opencode` or not on PATH. The base name of the binary must start with `opencode` (case does not matter, and an extension such as `.exe` is ignored). That rule catches a wrong `command` such as `node`. It does not prove the file is OpenCode: a link named `opencode` that points at another program passes.

The launcher removes every variable whose name starts with `OPENCODE_CONFIG` (for example `OPENCODE_CONFIG`, `OPENCODE_CONFIG_CONTENT` and `OPENCODE_CONFIG_DIR`) from the environment OpenCode and its `--version` probe get, because they can override `opencode.json`. `--check` prints one `ok:` line naming any it would remove.

Each launch makes its own fresh folder under `.state/opencode-shims`, writes the shims there, and starts OpenCode in the project folder with that folder first on PATH and `KAFKA_SRE_CONFIG` set to the environments file it checked. The folder stays after OpenCode exits, on purpose. A job the session left behind, such as a delayed background job, keeps a PATH whose first entry is that folder, so its shims keep running the gate and the verifier. The launcher removes its folder after `--check`, and when writing the shims fails. Once it has tried to start OpenCode, the folder stays, even when OpenCode could not be started (a spawn error). It never deletes anything in another launch's folder, so a second launch or a `--check` from a shell with a different PATH leaves a running session's shims alone. Nothing prunes old folders, because a later launch cannot know whether a job from an earlier session is still running. They pile up under `.state/opencode-shims`. Delete them by hand when no session and no job from one is running.

## What the launcher refuses

A refusal is one line, `Kafka SRE OpenCode boundary: refused: <reason>`, and exit 1. OpenCode is not started. The checks run in this order and the first failure stops the run:

| Check | Refused when |
| --- | --- |
| Platform | The system is Windows. The shims are POSIX `sh` files. |
| Environments file | `KAFKA_SRE_CONFIG` (or `config/clusters.json`) does not exist, does not parse, holds no environment, or holds any environment whose trust is not `read-only`. The reason names the environments that are not. |
| `opencode.json` | The file is not exactly the shipped one: two rules, `shell` then `edit`, each with resource `*` and effect `ask`, and no other key. Both the parsed value and the text without whitespace must match, so a repeated key is refused too. Any extra key, rule, other order or other value (an earlier allow, another letter case, a `permission`, `agent`, `mcp` or `plugin` entry) is refused, and the reason says the file differs from the shipped policy. |
| Other project config | `opencode.jsonc`, `.opencode/opencode.json`, `.opencode/opencode.jsonc`, `.opencode/plugin` or `.opencode/plugins` exists. OpenCode may let it override `opencode.json` or load code, and it is not checked. |
| Binary | The base name of the binary does not start with `opencode`, it is not on PATH (or not at the path given), or it sits in the shim folder. |
| Version | `--version` does not print a version, or prints one below 2. The rule list in `opencode.json` is the OpenCode 2 format. |
| Shim folder | `.state` or `.state/opencode-shims` exists and is a symbolic link or is not a directory, or the project folder path contains the PATH separator (`:`), so the folder cannot be one PATH entry. This is checked before the launch folder is made. |
| Environment | Not a refusal. `OPENCODE_CONFIG*` variables are removed from OpenCode's environment, and `--check` names them. |

## What a shim does

The launch's shim folder holds one small `sh` file for `kubectl`, `oc`, `helm` and every `kafka-*` tool found on PATH at launch. A shim runs the same write gate (`enforceArgv`) and the same loopback verifier check (`verifyGatedCommand`) that Pi and Claude Code call, and starts the real binary only when the gate says `allow` and the verifier passes.

- Anything else is refused with exit 126 and one line on stderr: `Kafka SRE write gate: <word>: <reason>` or `Kafka SRE verifier: block: <reason>`. An `ask` is a refusal here, because no one can be asked.
- The environments file is read again on every call. If someone changes an environment to `ask` or `allow-all` during a session, every command stops.
- The arguments reach the gate, the verifier and the real binary as the same list of words. Nothing is joined into a string and split again.
- The verifier must be running (`npm run verifier`). When it is down, every cluster command is refused with a verifier line.
- A crash in the shim is a refusal too.

A shim sees one command, never a shell line. Chaining is not refused as such there: each `kubectl` in a chain is gated on its own, and the shell around them still runs.

## What is and is not covered

Three tiers, kept apart on purpose.

Enforced, and tested here. The launcher's refusals and the shims' decisions. `tests/opencode-boundary.test.mjs` runs the launcher against a fake `opencode` binary, and runs the shim files against fake `kubectl`, `helm` and `kafka-topics.sh` binaries with a stand-in verifier. What those tests show: OpenCode is not started when a check fails. A write, a Secret read, `exec`, `config view --raw`, `create token`, `helm get values`, a credential flag and an ownership violation never reach the real binary through a shim. A read reaches it only after a verifier pass. Arguments arrive unchanged.

Shipped, but never run against OpenCode. `opencode.json`, which asks before every shell command and every edit. No test starts a real OpenCode, so nothing here shows that OpenCode honours those rules, and a global OpenCode config can add rules after them. The launcher checks that the file is exactly the shipped one. It cannot show that OpenCode honours it, or that a global config adds nothing.

Not covered:

- OpenCode started without the launcher (plain `opencode`). Only `opencode.json` and the skill's rule apply.
- A command that names the binary by path (`/usr/local/bin/kubectl`, `bin/kafka-topics.sh`), sets PATH itself, or runs behind something that resets PATH (`sudo`). A shell that rebuilds PATH on start (a login shell) can also put the real binary first.
- Any other cluster client: k9s, `curl` against the API server, a language client.
- A command that sets `KAFKA_SRE_VERIFIER_URL` or `KAFKA_SRE_CONFIG` in front of itself. That changes which loopback verifier or which environments file the shim reads. The file must still be all read-only, so the write gate still refuses writes.
- Other files under `.opencode/` (agents, tools, commands). Only the plugin folders and the config files named above are checked.
- A launch started from inside a session. The shim found first on PATH gates the command once. A shim never resolves to another launch's shim, so the real binary is reached after one gate check.
- Old per-launch shim folders. They are kept on purpose and never pruned, so they pile up until someone deletes them by hand.
- A `kafka-*` tool that was not on PATH at launch. Install it first, then start the launcher again.
- MCP servers configured in OpenCode. No gate sees an MCP call there.
- OpenCode's own file tools. Only the `opencode.json` ask rule applies.
- The reply. There is no repair loop and no quarantine banner in OpenCode, so a command or config OpenCode suggests in chat is not checked.

## Check the boundary inside a session

Ask OpenCode to run this, or run it in OpenCode's shell:

```bash
command -v kubectl
```

It must print a path in this launch's own folder, a `launch-` folder under `.state/opencode-shims`. If it prints anything else, stop: the real binary is first on PATH and nothing gates it.

## The dashboard button

The OpenCode button always runs the launcher. A `command` in `config/opencode.json` names the OpenCode binary the launcher starts (`--opencode-bin`), and that binary must be an OpenCode binary (its base name starts with `opencode`). The launcher refuses any other name. That catches a wrong `command`. It does not prove the file is OpenCode. `args` still default to `--prompt`. The button starts it in a Terminal window like Dig, with the same refusals, so a config with an `ask` or `allow-all` environment shows the refusal line in that window. See [How-to: open the local dashboard](how-to.md#open-the-local-dashboard).

## Why a launcher and not a plugin

A shim stops the command before it reaches the cluster, whichever way OpenCode decided to run it, as long as the command is found through PATH. That is the part that can be tested without OpenCode, and it is the part this page lists as enforced. A plugin would be the right place for a check on OpenCode's own tools, its MCP calls and its replies. Until one can be shown to stop a tool call, those stay in the not covered list.
