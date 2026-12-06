# Drift check

The write gate is checked against a shared safety ontology on every pull request. The check fails when any answer of the gate is less strict than the ontology requires for a listed probe. This page says what is checked, how to run it, and what a green run does not prove.

## What the pieces are

The ontology (`kafka-sre-ontology`) defines safety terms: action classes (read, write, destructive), forbidden operations, authority levels and gate decisions. `ksre drift` calls the gate on a fixed list of probes at each trust level and compares each answer with the answer the ontology requires. It counts answers that are less strict (a failure) and stricter (reported, not a failure).

The mapping file says which local word means which ontology term. A reviewer reads it against the code.

| File | What it is |
| --- | --- |
| `drift/drift-gate.mjs` | A shim. It builds one environment for the trust level under test, turns the probe's ownership evidence into an `ownership` block at a fixed clock, calls `enforceShell` or `enforceTool` from `src/environments.mjs`, and returns the gate's `action`. It holds no policy of its own. |
| `drift/drift.config.yaml` | The probe sets, the trust levels, and the decision words: `block` is the only hard-deny word, `redirect` is the only redirect word, and `deny` covers both a trust refusal and the hold for missing or stale ownership evidence. |
| `drift/tool-probes.yaml` | MCP tool probes. The tool names are illustrative, not read from a server's tool list. |
| `drift/command-probes.yaml` | Extra command probes for this repository's own spellings. |
| `drift/mappings/kafka-sre-harness-local.yaml` | The mapping from this repository's words to the ontology's terms. It has its own folder because `ksre validate` reads every YAML file in the folder it is given. |
| `.github/workflows/ci.yml` | Runs the tests, then the digest check, the mapping validation and the drift check. |

## Run it locally

You need `node` 22 and [uv](https://docs.astral.sh/uv/). Check out the ontology at the pinned commit (the `KSRE_ONTOLOGY_REF` in `.github/workflows/ci.yml`) into any folder, then from the repository root:

```bash
uv run --project <ontology checkout> --locked ksre validate --definitions <ontology checkout>/definitions --mappings drift/mappings
uv run --project <ontology checkout> --locked ksre drift --config drift/drift.config.yaml
```

`--project` makes uv install `ksre` from the ontology's own lock file, and `--locked` fails if that lock file is out of date, so the dependencies are the ones the ontology reviewed. CI runs the same form with the checkout at `.ontology`. uv creates a `.venv` folder in the checkout, which the ontology ignores.

`validate` prints a line starting `ok:` when the mapping is well formed and names real terms. `drift` prints, for each gate, the probe and check counts and the less-strict and stricter findings.

Exit codes of `drift`:

| Code | Meaning |
| --- | --- |
| 0 | No answer is less strict than required. |
| 1 | At least one answer is less strict. Each finding names the probe, the level, the decision, the requirement and the rule. Fix the gate, not the probe. |
| 2 | A config or input error, a coverage guard, or a module that cannot be run. |

## Move the pin

The workflow pins the ontology by a full commit SHA, never a branch or a tag, and pins the digest of its contract bundle (`uv run --project .ontology --locked ksre bundle --root .ontology`). The job fails if the checkout does not produce that digest. Move the SHA and the digest together, in a pull request of their own, so the new probes show up as a diff in the result. Also check the mapping's `definitions` version against `definitions/safety.yaml`, and fill in the mapping's `commit` with the commit it was checked against.

## What a green run does not prove

- It covers only the probes listed. A command or tool call outside them can still be answered more loosely. Add probes for what you really run.
- The ownership evidence is handed to the gate by the probe. The check proves the gate acts on it, not that the gate can produce it. In the harness the evidence is a record the operator dates (`ownership.verifiedAt` per environment), not a lookup in the cluster, and not per resource.
- The trust levels in `drift.config.yaml`, the decision words and the mapping are trusted configuration. A reviewer checks them against the code. The levels list must name every trust level the code has.
- The tool names in `tool-probes.yaml` are illustrative. Replace them with names a server lists before relying on the MCP result.
- A stricter answer is counted but does not fail the run.

## Known over-refusals

The checks err on the side of refusing. These cases will surprise you:

- An MCP string argument containing `;`, `&`, `|`, a backtick, `<`, `>`, a newline, `$(`, `${` or `$'` is blocked, at any depth. A multi-line schema, or a Protobuf schema, passed to a registry tool is refused.
- A command string with brace expansion (for example `{a,b}` or `{1..3}`) or `$'...'` quoting is blocked, even where a shell would not expand it.
- A command for any `kafka-*` tool other than `kafka-sre` that has no read flag (`--list`, `--describe`, `--verify`) is destructive and asks, even when it only reads. `--bootstrap-server` and `--bootstrap-controller` do not count as read flags.
- A call that names its target twice (a repeated or overridden `--context`, `-n` or `--bootstrap-server`) has no single target. A change is refused with `deny`; a read is still allowed.
- A `$` anywhere in a kubectl, oc, helm or Kafka command is blocked, even in a harmless place such as `-n $NS`, because a variable can hold a Secret kind or a flag. A command for any other binary may use `$HOME`.
- `kubectl get` or `describe` with a file flag (`-f`, `--filename`, `-k`, `--kustomize`) is blocked: the gate cannot see which resource the file names, so name the resource. `logs -f` and `diff -f` are not affected. A short flag with an attached value (`-lapp=kafka`, `-nkafka`) is not a file flag.
- `helm env` is blocked, because it prints `HELM_KUBETOKEN` when it is set.
- `KUBECONFIG`, `HELM_KUBECONTEXT`, `HELM_KUBEAPISERVER` or `HELM_NAMESPACE` set in front of a command (also through `env`) makes a change refused with `deny`, as a repeated `--context` does. A read is still allowed. A `HELM_KUBETOKEN` assignment is blocked for a read too.
- A program that runs another command and is not in the wrapper list (`find -exec`, `ssh`, a script, an alias, a shell function) is not seen through. This is a gap, not an over-refusal.
- `kubectl create` without a file flag (`-f`, `--filename`, `-k`) is destructive, not a write.
- A flag that takes a value, in front of the verb, that the gate does not know makes the call destructive, because the verb cannot be found.
- A flag whose name contains token, password, secret or credential is blocked in kubectl, oc, helm and Kafka commands, even when harmless (`--token-ttl`). The same goes for an MCP argument key with one of those words. A resource that is named like a kind (a pod called `kafka`) can also be redirected when it need not be.
