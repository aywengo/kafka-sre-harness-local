---
name: gitops-remediation
description: Propose a fix to a Strimzi or Argo CD manifest as a pull request for a GitOps-managed environment. Use when the write gate answers redirect to a pull request in the GitOps repository, or when the operator asks for a change to a Strimzi or Argo CD manifest on an environment whose ownership says gitopsManaged.
---

# GitOps remediation

On an environment with `gitopsManaged: true`, the Git repository owns the Strimzi resources. A live change is refused: the write gate answers `redirect` and names a pull request in the GitOps repository. This skill is how to help with that pull request. The full reference is `docs/gitops.md`.

## Steps

1. Read the current state with read-only commands and say what you observed. Done when the report names the resource and the field that should change.
2. Write the full proposed manifest to a file outside the cluster, for example under the operator's scratch folder. It holds the whole file as it should be after the change, one document, with no Secret and no credential. If the operator has the current file, use it as `--base`. Done when the file exists.
3. Run the proposal command from this directory.

```bash
node src/cli.mjs propose --cluster <env> --file <proposed.yaml> --base <current.yaml> --path <path in the GitOps repository> --config config/clusters.json
```

   Add `--summary "<one line>"` when the operator gave a reason. Done when stdout, stderr and the exit code are in the conversation.
4. Read the first line. It starts with one of five words. Act on it.

| Word | What you do |
| --- | --- |
| `allow` | The proposed file passed the verifier. Tell the operator the proposal id and that the checked manifest and diff are in the command's output. Say that nothing was applied, and that the pull request is theirs to open. Give the rollback state from the output (`ready`, a `Rollback warning (irreversible)` with its reason words, or `quarantined`) and the drift-recheck instruction. Point the operator at the `Post-check (not yet observed)` lines in the output (one for each symptom the change calls for) as the read-only checks to run after the GitOps controller syncs. When the output has a `Post-check coverage: partial` line, say that those checks do not read every part of the change, and give its reason words. Do not copy that command into your reply: the reply review reads a `kafka-*` command line as a command to verify and quarantines it. |
| `ask` | Stop. The operator decides at a terminal, and only they can approve a file or a local branch. Say which reason the line gave (a judge concern, or a write that needs a person). |
| `deny` | Stop. The environment is unknown, its ownership evidence is missing or stale, or it is not GitOps managed. Tell the operator to record or renew the `ownership` block. |
| `redirect` | Stop. The operator owns that kind (a volume claim, a StatefulSet, a StrimziPodSet or a Pod). Name the owning Strimzi resource from the reason as the place to change. |
| `block` | Stop. Say why from the line, and give the required read-only check it names. A proposal that was not verified is not shown, and it is not advice. |

A refusal is final. Do not look for another way to make the change.

## What you never do

- Never run or suggest a kubectl apply, patch, replace or edit for a resource a Git repository owns, and never push to a Git remote. The only command lines the output holds are the read-only `kafka-sre diagnose` post-checks, for a reason.
- Never paste the rollback manifest or the rollback diff into your reply either, and never apply a rollback. A rollback is a proposal of its own, and it is used only after the drift recheck.
- Never paste the manifest or the diff into your reply. A manifest in a reply is reviewed as a live manifest and is quarantined. Give the operator the command you ran and the proposal id, and let them read the output.
- Never run `propose` with `--bundle`, or with `--repo` and `--branch`, on the operator's behalf. Those ask a person at a terminal one question, and no flag answers it. If the operator wants a bundle or a local branch, give them the command and let them run it.
- Never pass `--yes`, `--force` or any approval flag. The command refuses them.
- Never edit the config or the ownership block to make a proposal pass.

## Evidence

Sort every statement in the reply under the four labels. Observed is what a read-only collector or tool returned in this session, including the output of `propose`. Cited is what `lookup_kb` or `lookup_fact_frames` returned, with its version, conditions and relative source. Hypothesis is anything else, and it is unverified until a read-only collector runs. Not checked is what was not run. The proposal is checked only for what the verifier covers: say that it was not rendered through Argo CD or Helm, and that the cluster was not asked whether the change will sync. The post-check is Not checked until `diagnose` runs it. Until then, say `Insufficient live evidence — run the post-check from the propose output first` about anything the change did.

When the verifier is down, the answer is `block` and the manifest is not verified. Say so, and offer the required read-only check that the line names.

Write the reply in plain prose with the rules of the `no-ai-slop` skill.
