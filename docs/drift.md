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
- The drift check reads `redirect` as a deny word, so it proves that a StatefulSet or StrimziPodSet change is refused on fresh evidence and held without it. It does not see which invariant the gate named. The ids `ksre:ownership-invariant/R4` (StatefulSet, to the owning Kafka custom resource) and `ksre:ownership-invariant/R5` (StrimziPodSet, to the owning KafkaNodePool) are asserted in `tests/drift-gate.test.mjs` and `tests/policy.test.mjs`.
- The gate reads no reconciler evidence for a StatefulSet. It applies R4 to every StatefulSet, where the ontology redirects only one that the Strimzi Cluster Operator reconciles. That is stricter, on purpose.

## Known over-refusals

The checks err on the side of refusing. These cases will surprise you:

- An MCP string argument containing `;`, `&`, `|`, a backtick, `<`, `>`, a newline, `$(`, `${` or `$'` is blocked, at any depth. A multi-line schema, or a Protobuf schema, passed to a registry tool is refused.
- A command string with brace expansion (for example `{a,b}` or `{1..3}`) or `$'...'` quoting is blocked, even where a shell would not expand it.
- A command for any `kafka-*` tool other than `kafka-sre` that has no read flag (`--list`, `--describe`, `--verify`) is destructive and asks, even when it only reads. `--bootstrap-server` and `--bootstrap-controller` do not count as read flags.
- A call that names its target twice (a repeated or overridden `--context`, `-n` or `--bootstrap-server`) has no single target. A change is refused with `deny`; a read is still allowed.
- A `$` anywhere in a kubectl, oc, helm or Kafka command is blocked, even in a harmless place such as `-n $NS`, because a variable can hold a Secret kind or a flag. A command for any other binary may use `$HOME`.
- `kubectl get` or `describe` with a file flag (`-f`, `--filename`, `-k`, `--kustomize`) is blocked: the gate cannot see which resource the file names, so name the resource. `logs -f` and `diff -f` are not affected. A short flag with an attached value (`-lapp=kafka`, `-nkafka`) is not a file flag.
- An unquoted `?`, `*` or `[` in a kubectl, oc, helm or Kafka command is blocked, because a shell may expand it to another word. Quote it: `-o jsonpath='{.items[*].metadata.name}'` is allowed.
- A `$` or a glob in the program word (`$SHELL -c "..."`, `kube?tl`, `kubect[l]`) is destructive for every command: the gate cannot tell which program runs. A word like `./scripts/start.sh` or `node` is not affected.
- A shell or wrapper (`sudo`, `time`, `bash -c`, `ssh` and the others in the mapping) that runs words the gate cannot line up, with a word that names kubectl, oc, helm or a `kafka-*` tool anywhere in it, is destructive, even in `sudo grep kubectl README.md`. A command that does not start with a shell or wrapper, such as `grep kubectl README.md`, is not affected.
- A percent-encoded word (`%73ecrets`) in a kubectl or oc command is blocked, because it can hide a Secret path.
- An MCP tool whose name has `command`, `script` or `code` is blocked only together with `run` or `eval` (`run_command`); `get_commands` is a read.
- `helm env` is blocked, because it prints `HELM_KUBETOKEN` when it is set.
- `HOME`, `KUBECONFIG`, `HELM_KUBECONTEXT`, `HELM_KUBEAPISERVER` or `HELM_NAMESPACE` set in front of a command (also through `env`) makes a change refused with `deny`, as a repeated `--context` does. A read is still allowed. A `HELM_KUBETOKEN` assignment is blocked for a read too.
- A change run through `ssh` (another host), `sudo`, `doas`, `su`, `runuser`, `pkexec`, `run0`, `setpriv`, `sg`, `chroot`, `autossh` or `mosh` (another user, home or host), or `env` (also `genv`; `env -S` anywhere in a cluster of short flags and nested; abbreviated long options; `exec -c`) with `-i`, `--ignore-environment`, a bare `-` or `-u`/`--unset` of `HOME`, `KUBECONFIG`, `HELM_KUBECONTEXT`, `HELM_KUBEAPISERVER`, `HELM_NAMESPACE` or `HELM_KUBETOKEN` is `deny` at every trust level, even under `allow-all` with fresh evidence: no config field lets the evidence cover another host, user or home. This holds for a remote command in one quoted word (`ssh host "kubectl ..."`, read as a line for a remote shell, or `ssh -o RemoteCommand=...`), for `su -c "..."`, `su --command=...` and `su --session-command=...` (and any unambiguous abbreviation of the long names) and `runuser -u USER -- ...`, and for a command the gate cannot line up behind them. `flock` and `script` run on this machine, as the same user: their command (`-c`, `--command=...`, `-qc`, in any order, and every command flag when there are several) is resolved like any other command and takes the local trust answer. In a cluster of short flags `c` is the command flag only while every letter before it takes no value (`-qc`); in `-Tc` the letter T takes the value `c`. For `pkexec`, `run0`, `setpriv`, `sg`, `chroot`, `autossh` and `mosh`, whose flags the gate does not parse, only `pkexec`, `run0` and `setpriv` have a simple form that is read through: leading words that start with `-`, then the gated binary (`pkexec kubectl get pods` is a read, and a change is `deny`). For `sg` the first word is a group, for `chroot` the new root, and for `autossh` and `mosh` a host, so the gate cannot tell which word is the program: any form of these four that names a gated binary (`chroot /x kubectl ...`, `sg group -c "kubectl ..."`, `mosh -- kubectl get pods`) is refused, a read as well as a change, and so is any other form of the first three that names one; a command that names no gated binary (`chroot /x ls`) is not affected. In both cases a Secret is always `block`: for every unclear result, under any wrapper, the words from each gated binary to the end are classified, and a `block` among them is the result. A read through the parsed forms is still allowed. `parallel -S` is not in this list: its arguments arrive at run time, so a gated command behind it is `block`, which wins.
- A kubectl, oc, helm or `kafka-*` command run through `xargs` or `parallel` (with or without `-S`), or in a `find` action that holds `{}`, is `block`: its arguments arrive only when it runs, so the gate cannot see them. A command that is not gated (`xargs ls`) is not affected. A `find` with several `-exec`, `-execdir`, `-ok` or `-okdir` actions is as strict as its strictest action, and a change among several gated actions is `deny`, because the target is not one. An action ends only at a word that is exactly `;`, or at a `+` whose previous word is `{}`, or at the end; a `+` elsewhere is an ordinary argument, and so is a `\;` word in a list of words (in a command string, a `;` of any kind makes the whole line `block`). Backslashes are removed before `{}` is looked for, so `\{\}` counts as `{}`. Every word of the action is classified. An action that names a gated binary but cannot be lined up is destructive even when another action resolves. When several commands of interest (gated, unclear or with a variable program word) are in one find and any is not a read, the target is ambiguous and a mutation is `deny`.
- A raw path (`--raw`) is a determined owner only for `.../RESOURCE`, `.../RESOURCE/NAME` and `.../RESOURCE/NAME/status|scale`. Any other subresource, the watch forms and the old proxy form are undetermined, so a mutation is `deny`.
- MCP string values are judged by the key test (one shared function), with this exact reach. A NAME is the whole run of characters directly before an optional closing quote, optional spaces and a `:` or `=`, that are not whitespace, a quote, a backslash, `?`, `&`, `#`, `:`, `=` or `,` (so a URL or path with a query string is judged by its parameter name, not its path: `.../versions?deleted=true` is a read and `.../x?token=X` is `block`); it is judged as a key is (`headers[cookie]=X`, `auth/basic=X`, `basic.auth.user.info=X`). A whole value equal to `authorization`, `proxy-authorization`, `cookie` or `set-cookie` is `block`, and so is a whole value that is a header name starting with `x-` and ending in a credential word or key part (`X-Auth-Token`, `x-api-key`, `X-Auth`; `x-auth-events` is a read). Not covered: a name with a space before the separator (`X-Auth Header: X`), and a credential word with no `:` or `=` after it (`payment-tokens` stays a read).
- When `gate` receives an argv that resolves to a gated command, a chaining character or `$` in any word is `block` (except a word that is exactly `;` which a real `find` consumed as the end of one of its actions). A first word that holds whitespace makes the words be joined with spaces and judged as one command line. A URL with user information in an assignment in front of a gated command (also through `env`), or `//` followed by user information and `@` anywhere in a word of a gated command (`--server=//u:pw@host`, `-s//u:pw@host`), is `block`.
- Over-refusal: a command behind `ssh`, `sudo`, `su` and the like whose inner words cannot be lined up, but which names a gated binary (`sudo cp kubectl /usr/local/bin/`, `ssh host which kubectl`), is refused even though it changes nothing.
- A URL with user information (`https://user:pass@host`) in any argument of a kubectl, oc, helm or Kafka command is blocked, in `--flag value`, `--flag=value` and positional forms.
- An MCP string value that assigns a credential (`apiKey=x`, `api-key: x`, `"password": "x"`, `Authorization: Bearer x`) or holds a flag named with a credential word (`--sasl-password x`) is blocked, like a key. A schema or description string that holds `"token": ` is refused too. A credential word with no `:` or `=` after it is not.
- A `kubectl delete --raw PATH` (or any `--raw` change) follows the ownership rules of the resource its API path names: a PersistentVolumeClaim is redirected (R2), a Strimzi custom resource on a GitOps-managed environment is redirected (R3), a StatefulSet is redirected (R4) and a StrimziPodSet is redirected (R5). A raw change whose path does not name one resource (`/healthz`, a full URL) is `deny`, because its owner cannot be determined. A raw read is allowed.
- `node src/cli.mjs gate -- kubectl get pods -o jsonpath='{.items[*].metadata.name}'` judges the words as the shell passed them, so the quoted glob is allowed. One argument holding a whole command line (`gate "kubectl get pods"`) is judged as a string, and an unquoted `?`, `*` or `[` in it is still blocked. In both, a `$` or a chaining character in a word of a gated command is blocked.
- A command built or hidden by a program the gate does not read (an interpreter such as python or node, a script file, an alias, a shell function, a variable that holds the program name) is not seen through. This is a gap, not an over-refusal; AGENTS.md's rule that a refusal from the gate is final is what covers it.
- `kubectl create` without a file flag (`-f`, `--filename`, `-k`) is destructive, not a write.
- A flag that takes a value, in front of the verb, that the gate does not know makes the call destructive, because the verb cannot be found.
- A flag whose name contains token, password, secret, credential, authorization, api key, bearer, passphrase or private key, or a `name=value` pair with one of those words, is blocked in kubectl, oc, helm and Kafka commands, even when harmless (`--token-ttl`). The same goes for an MCP argument key with one of those words, or named cookie, auth or cred. A resource that is named like a kind (a pod called `kafka`) can also be redirected when it need not be.
