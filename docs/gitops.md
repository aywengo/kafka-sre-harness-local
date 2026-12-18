# GitOps proposals

`node src/cli.mjs propose` turns the full text of a Strimzi or Argo CD manifest into a reviewed proposal for a pull request. It checks the text with the verifier, and only when the check is a strict pass does it print the text and a unified diff against the current file. A verified proposal also gets a [companion rollback](#the-companion-rollback) and one to three read-only [post-sync checks](#the-post-sync-check), one for each symptom the changed resources call for. It applies nothing and publishes nothing. The only command lines it prints are those read-only `kafka-sre diagnose` post-checks.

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

The verifier is asked once about the proposal (and once more about its rollback, see [The companion rollback](#the-companion-rollback)): `check_manifest` on the proposal gate, with `mutation: "gitops-commit"`, sent the exact bytes of the proposed file. A strict pass is verdict `pass` and deterministic verdict `pass`, no violation, claim status `observed` or `cited`, not quarantined, no failure mode, no judge member in the reply, and no write authority granted. A pass is not a write: the reply says so on the `Verifier:` line.

The patch that is printed is made from those same bytes, so what a person reads is what was checked. A proposal that is not a strict pass is never printed and never written. The output says `Patch: none. What was not verified is not shown.` and gives the verifier's reason and the required read-only check.

The pinned verifier answers `malformed-payload` to a file with more than one document, so a multi-document file is `block` at step 7. A manifest that holds a credential-shaped key or value is `block` at step 1, before the verifier is asked.

## What is printed

The first line is the word, a colon and the reason. Then come the proposal id (the hash of the proposal), the environment, the targets (kind, name and namespace of each document), the verifier line, and the judge line. For `allow` and `ask` the manifest and the diff follow, then the rollback block and the post-check lines (with a coverage line when the checks cover only part of the change). For every other word the text says no patch was made, and there is no rollback and no post-check. Two closing lines end it:

```text
The change goes through a pull request in the GitOps repository.
The harness neither applies nor pushes it.
```

With `--json` the same facts are one object: `schema_version`, `proposal`, `action`, `reason`, `environment`, `targets`, `verification`, `judge`, `patch` (path, manifest and diff, or `null`), `rollback`, `post_check` and `created`. `rollback` and `post_check` are `null` unless the proposal was verified.

## The companion rollback

A verified proposal gets a rollback: the current file (`--base`, or the file at `HEAD` of `--repo`) offered as the manifest that undoes the change. It has one of three states.

| State | When | What is shown |
| --- | --- | --- |
| `ready` | Reverting the file restores the earlier state, in both directions, and the verifier gave the current file a strict pass too. | `Rollback: ready (...)`, the rollback manifest and the rollback diff (from the proposed text back to the current one). |
| `withheld` | A revert would not restore the earlier state, or that cannot be read with certainty. The verifier is not asked a second time. | `Rollback warning (irreversible): <reason>`, with the reason words. No manifest. |
| `quarantined` | The change is reversible, but the verifier did not strictly pass the current file. | `Rollback quarantined: <reason> No rollback manifest is shown.` |

**The inverse check.** The rollback manifest is checked like the proposal: `check_manifest` on the proposal gate with `mutation: "gitops-commit"`, sent the exact bytes of the current file. With the judge on, the calls run `check_manifest` (the proposal), `evaluate_risk`, then `check_manifest` (the rollback). It is asked only when the forward check was a strict pass, there is a current file, and the change is reversible. A rollback the verifier does not strictly pass is never printed and never written, and it does not change the forward word. Its reason word is `verifier-unreachable` when the request was not sent, timed out, could not connect, or the reply names the rule `verifier:rule/verifier-unreachable`, and `verifier-rejected` otherwise. Codes and rules that look like a credential or an opaque token are withheld, as for the forward check.

**Reversibility.** Both files are read with a strict YAML reader, and each resource is matched across them by API group, kind, namespace and name. The change is compared both ways: what the change does, and what the revert would do. Each reason word below withholds the rollback. A word marked uncertain means the harness could not tell, rather than that it knows the revert is wrong.

| Reason | When |
| --- | --- |
| `new-resource-creation` | There is no current file, so a revert would delete what the change creates. |
| `unparseable-or-ambiguous-base` (uncertain) | Either file cannot be read with certainty, does not match the identity the document scanner read, or names one resource twice. |
| `resource-deletion` | A resource is in the current file and not in the proposed one, or either side sets `metadata.deletionTimestamp`. |
| `inverse-resource-deletion` | A resource is in the proposed file and not in the current one, so a revert would delete it. |
| `topic-name-change` | A `KafkaTopic` changes its `spec.topicName` (or its name when there is none). |
| `partition-increase`, `partition-decrease` | A `KafkaTopic` changes `spec.partitions`. Kafka cannot lower a partition count. |
| `uncertain-partitions` (uncertain) | A partition count is not a positive whole number on both sides. |
| `storage-expansion-inverse-shrink`, `storage-shrink` | A persistent volume size changes. Kubernetes does not shrink a volume, so growing one is not reversible either. Sizes are compared exactly as Kubernetes quantities. |
| `storage-topology-change` | A volume is added, removed or retyped, its storage class changes, or the storage block is on one side only. |
| `uncertain-storage` (uncertain) | A storage size or layout cannot be read with certainty. |
| `broker-replica-expansion-inverse-shrink`, `broker-replica-shrink` | `spec.kafka.replicas` or `spec.zookeeper.replicas` of a `Kafka`, or `spec.replicas` of a `KafkaNodePool`, changes. A revert does not move partitions off or back onto those nodes. |
| `uncertain-replicas` (uncertain) | That replica count is on one side only, or is not a whole number. |
| `broker-role-removal` | The `broker` role of a `KafkaNodePool` is added or removed. |
| `controller-role-change` | The `controller` role of a `KafkaNodePool` is added or removed, which changes the KRaft metadata quorum. Both this and `broker-role-removal` are given when both roles change. |
| `uncertain-roles` (uncertain) | `spec.roles` is not a non-empty list of known role words on both sides. |
| `remove-node-ids-change` | The `strimzi.io/remove-node-ids` annotation of a `KafkaNodePool` changes. |
| `retention-shrink` | A retention gets shorter: `retention.ms` or `retention.bytes` in `spec.config` of a `KafkaTopic`, or `log.retention.ms`, `log.retention.minutes`, `log.retention.hours` or `log.retention.bytes` in `spec.kafka.config` of a `Kafka`. Kafka deletes the older data, and a revert does not bring it back. |
| `retention-expansion-inverse-shrink` | One of those retentions gets longer, so a revert would shorten it and delete data. |
| `uncertain-retention` (uncertain) | One of those keys is on one side only (the default it falls back to is not in the file), a value is not a whole number written as a string (`-1`, `0`, or a number with no leading zero), or the config block is there and is not a mapping. |

Retention values are compared as exact integers, so a value above 2^53 is compared correctly, and `-1` (unlimited) is longer than any finite value. Each key is compared on its own. The same value on both sides gives no reason.

Kafka's precedence among the broker keys (`log.retention.ms` over `log.retention.minutes` over `log.retention.hours`) is not modelled. A change that moves the effective retention from one key to another adds or removes a key, so it fails closed as `uncertain-retention`. A change to a key that another key overrides is still reported as a shrink or a lengthening, so the rollback is withheld either way.

Any other change (a topic config such as `compression.type` or `cleanup.policy`, a CPU or memory request, a `KafkaUser` ACL or quota, a `KafkaConnect` replica count, an Argo CD `Application`) is treated as reversible and its rollback goes to the inverse check.

**What binds a rollback.** Every rollback, in any state, carries `path`, `targets` (cluster, namespace, API version, kind and name of each document), `base_sha256` and `proposed_sha256` (the SHA-256 of each text), `repo_head` (the `HEAD` commit of `--repo`, a 40 or 64 hex digit object name, or `null`), `drift_recheck_required: true` and this instruction:

```text
Recheck GitOps HEAD and live cluster state against proposed_sha256 before applying rollback; do not apply if the file or live resource drifted after sync.
```

A rollback is a proposal like any other. It is not applied, and it goes through its own pull request.

In `--json`, `rollback` holds `status`, `ready`, `irreversible`, `uncertain`, `quarantined`, `reasons`, `reason`, the binding fields above, `manifest_yaml` and `diff` (the text only when `ready`), `lines_added`, `lines_removed` and `verification` (the second check, or `null` when it was not asked). `proposal.json` in a bundle leaves out `manifest_yaml` and `diff`.

## The post-sync check

A verified proposal also names the read-only checks to run after the GitOps controller syncs, one line for each symptom the change calls for:

```text
Post-check (not yet observed): kafka-sre diagnose --cluster demo --symptom ksre:symptom/urp-spike --topic events
Run it after the GitOps controller syncs. It is read-only, and until it runs it is not observed evidence.
```

**What changed.** The checks follow the resources the change touches, not the order of the documents. Resources are matched across the two files by API group, kind, namespace and name. A resource that is added, removed, or whose parsed tree differs counts as changed. An unchanged resource beside it does not. When no parsed tree differs (a comment or a layout edit), the raw text of each document says which one changed. When the current file cannot be read as a tree, only a document whose raw text is the same on both sides is left out, and the coverage is always partial, because what the change dropped may not be visible. The changed resources are sorted by API group, kind, namespace and name, so reordering the documents changes nothing in the result.

Each changed resource maps to a symptom, using the pinned ontology's symptoms and their collectors:

| Changed resource | Symptom | Collectors |
| --- | --- | --- |
| `KafkaUser`, `KafkaAccess`, or a `Kafka` whose listener TLS, authentication or certificate authorities change | `ksre:symptom/tls-handshake-failure` | `inspect-tls-cert-metadata` |
| Any other kind (a `Kafka` with no TLS change, a `KafkaNodePool`, an Argo CD resource) | `ksre:symptom/broker-crashloop` | `inspect-storage-status`, `inspect-broker-health` |
| `KafkaTopic` | `ksre:symptom/urp-spike` (with `--topic` only when exactly one `KafkaTopic` resource changed, it is still there, and its name is safe to print; two changed topics with the same name in two namespaces get no `--topic`; see below) | `inspect-cfs-cpu-throttling`, `inspect-isr-status` |

A `Kafka` added or removed whole counts as a TLS change when it holds a TLS part. There is one check per symptom, at most three, always in the order of the table. The first is the primary check.

`--topic` carries the topic's `metadata.name`, because `inspect-isr-status` selects `KafkaTopic` resources by that name. It is given only when the proposed file is read as a tree and `spec.topicName` is absent or the same as `metadata.name`. When `spec.topicName` differs, or is not a safe topic name, `--topic` is left out, and the check reads every topic of the cluster, the changed one included.

**Coverage.** The checks cover the whole change only when there is one symptom and the change stays in the environment's namespace. Otherwise the preview adds a line after the checks:

```text
Post-check coverage: partial (multi-symptom). The checks above do not cover the whole change.
```

The reasons, in this order:

| Reason | When |
| --- | --- |
| `multi-symptom` | The change calls for more than one check. |
| `multi-namespace` | The changed resources run their workloads in more than one namespace. |
| `namespace-mismatch` | A changed resource runs its workload outside the environment's namespace. Those namespaces are listed in `post_check.uncovered_namespaces`, but only names that are valid Kubernetes namespace names and that the scrubber leaves as they are. A namespace that is not listed still gives this reason. |
| `unparsed-base` | The current file could not be read as a tree, so the full changed set could not be established. |

The workload namespace of an Argo CD `Application` is its `spec.destination.namespace`, of an `AppProject` the environment's namespace, and of anything else its own namespace.

The commands are built deterministically and each is parsed again with `diagnose`'s own flag rules before it is shown. They are a plan and are not run: `post_check.observed` is `false` and `post_check.observed_collectors` is `[]`. In `--json`, `post_check` holds:

- the primary check: `command`, `cluster`, `namespace`, `symptom`, `collectors` and `parameters`;
- `targets`, every document of the file, sorted by identity;
- `checks` (each with `command`, `symptom`, `collectors` and `parameters`) and `commands`;
- `changed_targets` (cluster, namespace, API version, kind, name and `deleted` of each changed resource);
- `coverage` (`complete` or `partial`), `complete`, `coverage_reasons` and `uncovered_namespaces`;
- `observed` and `observed_collectors`.

When harness memory is on, the `propose` action row in `memory/actions/` records the proposal id as `ref`, an outcome (`proposed`, `approved` or `blocked`), and, for a verified proposal, the command as `post_check_ref`. That row is a reference only. It earns no observed credit: a check counts as observed evidence only after `diagnose` has actually run it, and until then a recalled post-check is a Hypothesis like any other memory.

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

- **The bundle** is the folder `<outbox>/proposals/<first 12 hex digits of the id>/` (mode 0700) with three files (mode 0600): `proposal.json` (the same facts as `--json`, without the manifest, the diff and the rollback text), `manifest.yaml` and `change.diff`. When the rollback is `ready`, two more files sit beside them: `rollback.yaml` (the rollback manifest) and `rollback.diff`. A withheld or quarantined rollback writes neither. A bundle path that already exists, a symbolic link included, is a usage error before anything is asked: `The proposal folder already exists. Nothing was written.` on stderr and exit 1. A `proposals` folder that is a symbolic link is refused when the bundle is created, so nothing is written through a link: the answer is `Not created: the proposal folder could not be written.` and exit 1.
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

Rollback warning (irreversible): The change raises a partition count, and Kafka cannot lower it again. Reverting the file alone would not restore the earlier state, so no rollback manifest is offered. Reasons: partition-increase.

Post-check (not yet observed): kafka-sre diagnose --cluster demo --symptom ksre:symptom/urp-spike --topic events
Run it after the GitOps controller syncs. It is read-only, and until it runs it is not observed evidence.

The change goes through a pull request in the GitOps repository.
The harness neither applies nor pushes it.
```

The exit code is 0. A change the file can undo, such as `compression.type` or a CPU or memory request, instead shows `Rollback: ready (verified via check_manifest; base sha256:... -> proposed sha256:...)` with the drift instruction, then the rollback manifest (the current file) and the rollback diff. To get a local branch for the pull request, add `--repo ../gitops-clone --branch topic-events-6` in place of `--base`. A person at a terminal then sees the one question above, and answers `y`.

With the verifier stopped, the same command prints `block: The verifier did not pass the proposed manifest. ... The verifier was not reached`, the line `Patch: none. What was not verified is not shown.`, and exits 1.

## Limits

- It checks one thing: the verifier's `check_manifest` on the proposal gate, for the proposal and for a reversible change's rollback. It does not render Argo CD or Helm output, does not diff against the cluster, and does not know whether the pull request will merge or sync.
- Reversibility is judged from the two files alone. It does not see what the cluster did after a sync (a reassignment, data written to a new topic), so a `ready` rollback still needs the drift recheck before it is used.
- The post-checks are named, not run. Each counts as observed evidence only once `diagnose` runs it. A coverage line that says `partial` means even the named checks do not read every part of the change.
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
