# GitOps proposals

`node src/cli.mjs propose` turns the full text of a Strimzi or Argo CD manifest into a reviewed proposal for a pull request. It checks the text with the verifier, and only when the check is a strict pass does it print the text and a unified diff against the current file. It applies nothing, publishes nothing and prints no command line.

## What it is for

On an environment whose `ownership` block says `gitopsManaged: true`, the Git repository owns the Strimzi resources. A live edit, patch or apply of one is answered `redirect` by the [write gate](../README.md#write-gate), with the pull request in the GitOps repository as the place for the change. `propose` is the other half: it prepares that pull request's content, so the redirect has somewhere to go.

The mode proposes whole files. It does not take a partial patch, and it does not talk to the cluster or to a Git server.

## The command

```bash
node src/cli.mjs propose --cluster <env> --file <proposed.yaml> [--base <current.yaml>]
  [--path <path in the GitOps repository>] [--summary "<one line>"] [--config config/clusters.json]
  [--json] [--bundle] [--repo <local clone> --branch <new branch>]
  [--outbox outbox] [--audit outbox/audit] [--root <harness root>]
```

| Flag | Meaning |
| --- | --- |
| `--cluster` | The environment name in the config. Required. |
| `--file` | The full proposed manifest, as a file. Required. It must be UTF-8, hold no NUL, and be at most 200000 characters. |
| `--base` | The current file, for the diff. Without it (and without `--repo`) the diff is against an empty file, a new file. Cannot be used with `--repo`. |
| `--path` | The path of the file in the GitOps repository. Default: the base name of `--file`. Relative, letters, digits and `. _ @ + -` with `/` between parts, at most 200 characters, no `..` and no `.git` part. |
| `--summary` | One plain line of at most 200 characters. It goes only to the optional [risk judge](verifier.md#risk-judge). It may not hold a credential, a control character, or a semicolon, ampersand, pipe, backtick, angle bracket or dollar sign. |
| `--config` | The environments file. Default `config/clusters.json`. |
| `--json` | Print one JSON object instead of the text. The question, when one is asked, goes to stderr. |
| `--bundle` | Ask a person to write the proposal files to a folder. See [What a person can approve](#what-a-person-can-approve). |
| `--repo`, `--branch` | Ask a person to make a new local branch in a clone. They go together. The current file is read from `HEAD` of the clone, so `--base` is refused. |
| `--outbox` | Where bundles go. Default `outbox`. |
| `--audit` | The audit folder. Default `<outbox>/audit`. See [Audit log](audit.md). |
| `--root` | The harness root whose `config/verifier.json` holds the optional judge switch. Default: the folder that holds `src/`. It means the same as `--root` of `scripts/verifier-start.mjs`. It needs a value. |

A flag such as `--yes`, `--y`, `--approve`, `--approved`, `--auto-approve`, `--force`, `--confirm` or `--assume-yes` is refused. Only a person at a terminal can approve a write, and only by answering its one question.

A usage error (a missing or bad flag, an unreadable file, a proposed file equal to the current one, a bundle folder that already exists, a branch that already exists) prints one line on stderr, exits 1 and sends nothing and writes nothing.

## The decision order

The first step that matches decides. Every refusal prints no patch.

| Step | Condition | Word |
| --- | --- | --- |
| 1 | A credential or a `Secret` in the proposed file or in the current file. Nothing is sent to the verifier. | `block` |
| 2 | A document that cannot be identified. Each document needs `apiVersion`, `kind` and `metadata.name` readable at its top level. | `block` |
| 3 | A kind the Strimzi operator owns: `PersistentVolumeClaim`, `StatefulSet`, `StrimziPodSet` or `Pod`. The reason names the owning Strimzi resource to change instead. | `redirect` |
| 4 | A document outside the API groups `kafka.strimzi.io`, `core.strimzi.io`, `access.strimzi.io` and `argoproj.io`. | `block` |
| 5 | An environment that is not in the config, or whose ownership evidence is missing or stale. | `deny` |
| 6 | An environment that does not say `gitopsManaged: true`, so there is no GitOps repository to commit to. | `deny` |
| 7 | Anything but a strict verifier pass, including a verifier that cannot be reached. | `block` |
| 8 | A strict pass, and the judge (when switched on) raised a concern or did not answer. | `ask` |
| 9 | A strict pass. | `allow` |

`--bundle` or `--repo` turns an `allow` into an `ask`, because creating anything needs a person. The words are the five of the [write gate](../README.md#write-gate): `allow`, `ask`, `deny`, `redirect` and `block`. The mode adds no sixth word.

## What "verified" means

The verifier is asked once: `check_manifest` on the proposal gate, with `mutation: "gitops-commit"`, sent the exact bytes of the proposed file. A strict pass is verdict `pass` and deterministic verdict `pass`, no violation, claim status `observed` or `cited`, not quarantined, no failure mode, no judge member in the reply, and no write authority granted. A pass is not a write: the reply says so on the `Verifier:` line.

The patch that is printed is made from those same bytes, so what a person reads is what was checked. A proposal that is not a strict pass is never printed and never written. The output says `Patch: none. What was not verified is not shown.` and gives the verifier's reason and the required read-only check.

The pinned verifier answers `malformed-payload` to a file with more than one document, so a multi-document file is `block` at step 7. A manifest that holds a credential-shaped key or value is `block` at step 1, before the verifier is asked.

## What is printed

The first line is the word, a colon and the reason. Then come the proposal id (the hash of the proposal), the environment, the targets (kind, name and namespace of each document), the verifier line, and the judge line. For `allow` and `ask` the manifest and the diff follow. For every other word the text says no patch was made. Two closing lines end it:

```text
The change goes through a pull request in the GitOps repository.
The harness neither applies nor pushes it.
```

With `--json` the same facts are one object: `schema_version`, `proposal`, `action`, `reason`, `environment`, `targets`, `verification`, `judge`, `patch` (path, manifest and diff, or `null`) and `created`.

## Ownership rules

The ownership rules are the write gate's. A kind the operator owns is `redirect`, with the invariant named in the reason (`ksre:ownership-invariant/R2` for a volume claim, `ksre:ownership-invariant/R4` for a StatefulSet, `ksre:ownership-invariant/R5` for a StrimziPodSet, and the harness's own `harness:operator-managed-workload` for a Pod, which the ontology gives no invariant). Fresh evidence is needed to propose at all: the `ownership` block of the environment must exist, be recent (`maxAgeDays`, default 30) and say `gitopsManaged: true`. See [how-to: trust per environment](how-to.md#trust-per-environment).

## The judge line

The line is one of `Judge: not enabled.`, `Judge: not asked.`, `Judge: pass.`, `Judge: warn (concerns: ...).` or `Judge: escalate (concerns: ...), because <class>.` The optional [risk judge](verifier.md#risk-judge) is off unless `config/verifier.json` switches it on. The file is `config/verifier.json` under the harness root, the folder that holds `src/`, or under the folder named by `--root`. That is the file the verifier launcher and the MCP bridge read, and `--config` does not change it. A missing file means off, and a file that cannot be parsed is a usage error. The judge sees validated fields only (kind, name, namespace, environment, line counts and your `--summary`), never the manifest text.

A `warn` stays a warning and the word stays `allow`. An `escalate`, or a judge that did not answer (unreachable, too slow, a refused answer), changes `allow` to `ask`: the patch is shown with the line `A person must confirm this patch before it is used.` and nothing is created unless a person approves at a terminal. The judge cannot change `deny`, `redirect` or `block`. Its rationale is model text: it is shown labelled as untrusted, and a rationale that names a command is withheld.

## What a person can approve

With `--bundle`, `--repo` and `--branch`, or both, the mode asks one question, and only when both the input and the output are a terminal:

```text
Approve: write the proposal files to <outbox>/proposals/<12 hex> and create the local branch <branch> in <repo> with one commit? Nothing is applied or published. [y/N]
```

Only `y` or `yes` approves. Any other answer, an empty answer and a closed input mean no. Without a terminal there is nobody to ask, and the text says `Not created: no person was at the terminal to approve it.` No flag, variable or piped input answers for a person.

- **The bundle** is the folder `<outbox>/proposals/<first 12 hex digits of the id>/` (mode 0700) with three files (mode 0600): `proposal.json` (the same facts as `--json`, without the manifest and diff), `manifest.yaml` and `change.diff`. A bundle path that already exists, a symbolic link included, is a usage error before anything is asked: `The proposal folder already exists. Nothing was written.` on stderr and exit 1. A `proposals` folder that is a symbolic link is refused when the bundle is created, so nothing is written through a link: the answer is `Not created: the proposal folder could not be written.` and exit 1.
- **The branch** is one local commit on a new branch of the clone, with the proposed bytes at `--path`. It is made with Git plumbing and a temporary index: the working tree, the real index and the current branch are never touched. Its parent is `HEAD`, and it is refused when `HEAD` moved after the proposal was read or when the branch already exists. The commit message holds the proposal id. Nothing is pushed.

The audit line is written before any of this. An approval that cannot be recorded in the audit log creates nothing.

## Exit codes

| Exit | When |
| --- | --- |
| 0 | `allow` without a write asked for, or an `ask` that a person approved and that was fully created. |
| 1 | Every other word, a not-approved `ask`, a failed write, and a usage error. |

## The audit record

Each run writes one `proposal` record with `tool: propose`, whether or not anything was created. It holds the proposal id as `request_hash`, the environment name only when the config knows it, the gate word and ownership state, the verifier verdict, claim status, codes and rules, the judge's status and verdict, the final word and the operator's answer (`approved`, `rejected` or `not-asked`). It never holds the manifest, the diff, the path, the summary, the branch or the judge's rationale. See [Audit log](audit.md#a-proposal-record).

## Example

Raise a topic from 3 to 6 partitions on the environment `demo`, whose Strimzi resources are applied by Argo CD. `current.yaml` is the file now in the GitOps repository and `proposed.yaml` is the same file with `partitions: 6`.

```bash
node src/cli.mjs propose --cluster demo --config config/clusters.example.json \
  --file proposed.yaml --base current.yaml --path clusters/demo/events.yaml
```

The ownership dates in `config/clusters.example.json` are fixed and the default evidence age is 30 days, so once the `demo` record is stale the same command prints `deny` until you renew `verifiedAt` in your own copy. Your own config needs a fresh `demo` ownership block that says `gitopsManaged: true`. The output below is from a real run against the pinned service, with the verifier running:

```text
allow: The proposed manifest passed the verifier. The patch below is for review. Nothing was applied and nothing was written.
Proposal: sha256:0480119a667e73d0c0ba259db2dee7bdfbedd2d6b63901772484f5e6716f7bdc
Environment: demo (GitOps controller: argocd)
Targets: KafkaTopic events (namespace kafka)
Verifier: check_manifest, mutation gitops-commit, verdict pass, claim status cited. This does not grant a write.
Judge: not enabled.

Manifest (clusters/demo/events.yaml):
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
...

Diff:
--- a/clusters/demo/events.yaml
+++ b/clusters/demo/events.yaml
@@ -7,7 +7,7 @@
     strimzi.io/cluster: my-cluster
 spec:
   topicName: events
-  partitions: 3
+  partitions: 6
   replicas: 3
   config:
     retention.ms: "86400000"

The change goes through a pull request in the GitOps repository.
The harness neither applies nor pushes it.
```

The exit code is 0. To get a local branch for the pull request, add `--repo ../gitops-clone --branch topic-events-6` in place of `--base`. A person at a terminal then sees the one question above, and answers `y`.

With the verifier stopped, the same command prints `block: The verifier did not pass the proposed manifest. ... The verifier was not reached`, the line `Patch: none. What was not verified is not shown.`, and exits 1.

## Limits

- It checks one thing: the verifier's `check_manifest` on the proposal gate. It does not render Argo CD or Helm output, does not diff against the cluster, and does not know whether the pull request will merge or sync.
- It proposes whole files. A multi-document file is `block`, and so is a file with a credential or a `Secret`.
- A document is identified by a strict reader of its top level, not a YAML parser, and a file it cannot read with certainty is `block`. The rules:
  - The first line of a document that is not blank or a comment starts at the first column.
  - Every first-column line is a plain `key:` line, and no key repeats.
  - A carriage return that is not part of a line ending, U+0085, U+2028, U+2029, a control character other than tab and line feed (U+007F included), a tab in the indentation, and a byte order mark anywhere but the very start are refused.
  - A quote or a bracket that opens a value and does not close on its line is refused at any depth, and also inside a block scalar, because a parser lets it run over the lines after it. The reader looks past sequence markers, `?` and `:` indicators, tags, anchors and keys to find it.
  - A continued `apiVersion`, `kind`, `metadata.name` or `metadata.namespace` (a deeper line right after it) is refused, and so is a block scalar on one of them.
  - An `apiVersion`, `kind`, `metadata.name` or `metadata.namespace` that YAML would read as a number, a boolean, null or a date, or that holds a character outside printable ASCII, is refused. Quoting the value makes it a string.
  - The verifier's own parser is the second check, so a file the reader accepts is parsed again there.

  This refuses some ordinary files: a quoted string wrapped over two lines, a flow list split over lines, and multi-line JSON inside a block scalar, such as Helm values in an Argo CD Application. Write them on one line or in block style and they are read.
- Only Strimzi and Argo CD manifests are proposed. A Helm values file, a `ConfigMap` or any other kind is `block`.
- It does not open a pull request, push, or read a remote. The branch is local, and the person who approves it publishes it.
- The reply review treats a manifest pasted into a chat reply as a live manifest, and the pinned service does not pass that on the reply path. An agent therefore hands the operator the command and the proposal id, and not the patch.
- The judge is a second opinion that can only raise `allow` to `ask`. It is off by default, and the harness starts no model.
