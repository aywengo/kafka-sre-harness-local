import assert from "node:assert/strict";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

// GitHub's heading anchors: lower case, punctuation dropped, spaces to hyphens.
const slug = (heading) => heading.trim().toLowerCase().replace(/[^a-z0-9 _-]/g, "").replace(/ /g, "-");
const anchorsOf = (markdown) => new Set([...markdown.matchAll(/^#{1,6} (.+)$/gm)].map((match) => slug(match[1].replace(/`/g, ""))));

// A relative link must reach a file that exists, and an anchor a heading that does.
async function brokenLinks(file) {
  const dir = path.dirname(file);
  const text = await readFile(file, "utf8");
  const broken = [];
  for (const match of text.matchAll(/\]\((?!https?:|mailto:)([^)#\s]*)(#[^)\s]*)?\)/g)) {
    const [, target, hash] = match;
    const targetFile = target ? path.resolve(dir, target) : file;
    try {
      await access(targetFile);
    } catch {
      broken.push(`${path.relative(root, file)}: ${match[0]} (no such file)`);
      continue;
    }
    if (hash && targetFile.endsWith(".md") && !anchorsOf(await readFile(targetFile, "utf8")).has(hash.slice(1))) {
      broken.push(`${path.relative(root, file)}: ${match[0]} (no such heading)`);
    }
  }
  return broken;
}

test("the page on triage and incidents links to things that exist, and is linked from both indexes", async () => {
  assert.deepEqual(await brokenLinks(path.join(root, "docs", "incidents.md")), []);
  assert.match(await readFile(path.join(root, "docs", "README.md"), "utf8"), /\(incidents\.md\)/);
  assert.match(await readFile(path.join(root, "README.md"), "utf8"), /\(docs\/incidents\.md\)/);
});

test("the pages that point at the runbooks and loops sections reach them", async () => {
  for (const name of ["docs/runbooks.md", "docs/pi.md", "docs/README.md"]) {
    assert.deepEqual(await brokenLinks(path.join(root, name)), [], name);
  }
});
