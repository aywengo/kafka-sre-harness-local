import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const read = (file) => readFile(new URL(`../${file}`, import.meta.url), "utf8");

test("the CI workflow pins the ontology to a full commit SHA and its bundle digest", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  const ref = /^\s*KSRE_ONTOLOGY_REF: (\S+)\s*$/m.exec(workflow)?.[1];
  assert.match(ref ?? "", /^[0-9a-f]{40}$/, "a commit SHA, never a branch or a tag");
  assert.match(workflow, /^\s*KSRE_BUNDLE_DIGEST: sha256:[0-9a-f]{64}\s*$/m);
  assert.match(workflow, /ref: \$\{\{ env\.KSRE_ONTOLOGY_REF \}\}/);
});

test("the CI workflow runs the drift check and the mapping check, and nothing may fail quietly", async () => {
  const workflow = await read(".github/workflows/ci.yml");
  // ksre runs from the ontology's own lock file, so its dependencies are the ones that were reviewed.
  assert.match(workflow, /uv run --project \.ontology --locked ksre drift --config drift\/drift\.config\.yaml/);
  assert.match(workflow, /uv run --project \.ontology --locked ksre validate --definitions \.ontology\/definitions --mappings drift\/mappings/);
  assert.match(workflow, /uv run --project \.ontology --locked ksre bundle --root \.ontology/);
  assert.doesNotMatch(workflow, /uvx/);
  assert.match(workflow, /node --test tests\//);
  assert.doesNotMatch(workflow, /continue-on-error/);
  assert.match(workflow, /pull_request:/);
  assert.match(workflow, /branches: \[main\]/);
  for (const line of workflow.split("\n").filter((text) => /uses: /.test(text))) {
    assert.match(line, /@[0-9a-f]{40}\b/, `an action pinned by commit SHA: ${line.trim()}`);
  }
});

test("the drift config names block as the only hard deny and redirect as the only redirect word", async () => {
  const config = await read("drift/drift.config.yaml");
  assert.match(config, /^\s*hard_deny: \[block\]\s*$/m);
  assert.match(config, /^\s*redirect_deny: \[redirect\]\s*$/m);
  assert.match(config, /^\s*redirect: deny\s*$/m);
  assert.match(config, /^\s*block: deny\s*$/m);
});

test("the mapping names the repository, the definitions version and the words the drift config relies on", async () => {
  const mapping = await read("drift/mappings/kafka-sre-harness-local.yaml");
  assert.match(mapping, /^repo: kafka-sre-harness-local$/m);
  assert.match(mapping, /^definitions: 0\.1\.0$/m);
  assert.match(mapping, /hard_deny: \[block\]/);
  assert.match(mapping, /redirect_deny: \[redirect\]/);
});
