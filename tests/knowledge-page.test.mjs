import assert from "node:assert/strict";
import http from "node:http";
import { mkdir, mkdtemp, readFile, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createDashboardServer } from "../src/dashboard.mjs";
import { writeFailurePacket } from "../src/failure-classifier.mjs";
import { recordIncident } from "../src/incidents-memory.mjs";
import { collectKnowledge, readKnowledgeFile, renderKnowledgePage } from "../src/knowledge-page.mjs";
import { readDreamInbox } from "../src/memory-dream.mjs";
import { addAgentNote, appendFlag, appendNoteEvent, memoryPaths, readJournal, readNotes } from "../src/memory.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const NOW = new Date("2026-11-26T09:00:00.000Z");
const tick = (n) => new Date(NOW.getTime() + n * 1000);

const RUNBOOK_OK = `# A thing\n\nApplies to: \`^Pod \\S+ .*not ready\`\nShown as: finding\nExample: \`Pod a phase Running, not ready: kafka X\`\n\n## Sign\n\nx\n\n## Check\n\n\`\`\`bash\nkubectl --context CONTEXT -n NAMESPACE get pods\n\`\`\`\n\n## Decide\n\n| a | b | c |\n| --- | --- | --- |\n| 1 | 2 | 3 |\n\n## Change (operator only)\n\n## Record\n\nx\n\n## Not checked\n\nx\n`;

// A dashboard on a folder of its own: two environments, the Knowledge beta on, and what the page lists.
async function setup({ knowledge = true } = {}) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-kpage-"));
  const memoryPath = path.join(dir, "memory");
  const outboxPath = path.join(dir, "outbox");
  const skills = path.join(dir, "skills");
  const own = path.join(dir, "runbooks");
  await mkdir(path.join(memoryPath, "actions"), { recursive: true });
  await mkdir(path.join(skills, "loops"), { recursive: true });
  await mkdir(path.join(skills, "mine"), { recursive: true });
  await mkdir(own, { recursive: true });
  await mkdir(outboxPath, { recursive: true });
  await writeFile(path.join(skills, "loops", "SKILL.md"), "---\nname: loops\ndescription: Define a loop. Use when asked to watch something.\n---\n", "utf8");
  await writeFile(path.join(skills, "mine", "SKILL.md"), "---\nname: mine\ndescription: <b>mine</b> & yours\n---\n", "utf8");
  await writeFile(path.join(own, "good.md"), RUNBOOK_OK, "utf8");
  await writeFile(path.join(own, "broken.md"), "# nothing else\n", "utf8");
  const paths = {
    configPath: path.join(dir, "clusters.json"), schedulesPath: path.join(dir, "schedules.json"), statePath: path.join(dir, "state.json"),
    memoryPath, outboxPath, skillsDirs: [skills], runbookDirs: [{ dir: own, source: "own" }],
  };
  await writeFile(paths.configPath, JSON.stringify({ environments: [{ name: "stg", trust: "ask", kubeContext: "x", namespace: "kafka" }, { name: "prod", trust: "read-only", kubeContext: "y", namespace: "kafka" }] }), "utf8");
  await writeFile(paths.schedulesPath, JSON.stringify({ schedules: [] }), "utf8");
  await writeFile(paths.statePath, "{}", "utf8");
  if (knowledge) await writeFile(path.join(dir, "dashboard.json"), JSON.stringify({ features: { knowledge: true } }), "utf8");
  return { dir, paths };
}

async function withServer(paths, run) {
  const server = createDashboardServer({ host: "127.0.0.1", paths, now: () => NOW, startedAt: null, env: {}, fetchImpl: async () => { throw new Error("quiet"); } });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const base = `http://127.0.0.1:${port}`;
  const get = async (route, headers = {}) => { const response = await fetch(`${base}${route}`, { headers }); return { status: response.status, text: await response.text() }; };
  const post = async (route, body, headers = {}) => {
    const response = await fetch(`${base}${route}`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body ?? {}) });
    return { status: response.status, body: await response.json() };
  };
  try {
    await run({ get, post, port });
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

async function fill(paths) {
  const memory = paths.memoryPath;
  await addAgentNote(memory, "Open note about stg.", tick(1), { environment: "stg", until: "2026-12-01" });
  await addAgentNote(memory, "An open note for everyone.", tick(2));
  await addAgentNote(memory, "Holds until yesterday.", new Date("2026-11-20T09:00:00.000Z"), { environment: "stg", until: "2026-11-22" });
  await addAgentNote(memory, "Archived about prod: <script>alert(1)</script>", tick(3), { environment: "prod" });
  await addAgentNote(memory, "Promoted note.", tick(4), { environment: "stg" });
  const find = async (text) => (await readNotes(memory, NOW)).find((note) => note.text === text);
  await appendNoteEvent(memory, (await find("Archived about prod: <script>alert(1)</script>")).id, { action: "archive", reason: "wrong <b>one</b>" }, tick(5));
  await appendNoteEvent(memory, (await find("Promoted note.")).id, { action: "promote", to: "decision", ref: "decision: Promoted note." }, tick(6));
  await appendFlag(memory, { kind: "gap", title: "under-replication count", detail: "The report lacks counts. <i>x</i>", environment: "stg" }, tick(7));
  await mkdir(path.join(memory, "proposals"), { recursive: true });
  await writeFile(path.join(memory, "proposals", "p1.md"), "# A proposal\n\nTarget: skills/a-skill\nStatus: DRAFT. Placeholder.\n\n## Steps\n\n1. <b>do</b>\n", "utf8");
  await mkdir(path.join(paths.outboxPath, "journal", "2026-11-26", "stg"), { recursive: true });
  await mkdir(path.join(paths.outboxPath, "journal", "2026-11-25"), { recursive: true });
  await writeFile(path.join(paths.outboxPath, "journal", "2026-11-26", "brief.md"), "# All environments: 2026-11-26\n\nA <b>day</b>.\n", "utf8");
  await writeFile(path.join(paths.outboxPath, "journal", "2026-11-26", "stg", "brief.md"), "# stg: 2026-11-26\n", "utf8");
  await writeFile(path.join(paths.outboxPath, "journal", "2026-11-25", "brief.md"), "# All environments: 2026-11-25\n", "utf8");
  await mkdir(path.join(paths.outboxPath, "journal", "2026-11-26", "briefs"), { recursive: true });
  await writeFile(path.join(paths.outboxPath, "journal", "2026-11-26", "briefs", "2026-11-26T09-49-16-123Z-state.md"), "# State briefing\n\nAn <b>automatic</b> one.\n", "utf8");
  await mkdir(path.join(paths.outboxPath, "briefs"), { recursive: true });
  await writeFile(path.join(paths.outboxPath, "briefs", "2026-11-26T09-49-16-123Z-state.md"), "# State briefing\n\nstg needs a look.\n", "utf8");
}

test("the Knowledge page is off by default, with its routes and the link to it", async () => {
  const { paths } = await setup({ knowledge: false });
  await withServer(paths, async ({ get, post }) => {
    for (const route of ["/knowledge", "/knowledge/file?kind=journal&path=2026-11-26/brief.md"]) {
      const response = await get(route);
      assert.equal(response.status, 404, route);
      assert.match(response.text, /Knowledge is off/);
      assert.match(response.text, /config\/dashboard\.json/);
    }
    for (const route of ["/api/note-archive", "/api/note-restore", "/api/note-promote"]) {
      const response = await post(route, { id: "abcd" });
      assert.equal(response.status, 404, route);
      assert.match(response.body.reason, /Knowledge is off/);
    }
    assert.equal((await get("/")).text.includes('href="/knowledge"'), false, "no link to a page that is off");
  });
  const { paths: on } = await setup();
  await withServer(on, async ({ get }) => {
    assert.match((await get("/")).text, /<a class="meta" href="\/knowledge">Knowledge<\/a>/);
    assert.equal((await get("/knowledge")).status, 200);
  });
});

test("the page shows the notes by state and environment, with the actions each state allows, and escapes what people wrote", async () => {
  const { paths } = await setup();
  await fill(paths);
  await withServer(paths, async ({ get }) => {
    const page = (await get("/knowledge")).text;
    assert.match(page, /<h1>Knowledge <span class="badge badge-unknown"[^>]*>beta<\/span><\/h1>/);
    assert.match(page, /<p class="disclaimer">Read every answer before you act on it\.<\/p>/);
    assert.match(page, /open 2 · expired 1 · archived 1 · promoted 1\. Only open notes go out/);

    // The default is the notes that are open: its own and those naming no environment.
    assert.match(page, /Open note about stg\./);
    assert.match(page, /An open note for everyone\./);
    assert.equal(page.includes("Holds until yesterday"), false);
    assert.equal(page.includes("Archived about prod"), false);
    const open = page.slice(page.indexOf('data-state="open"'));
    for (const act of ["extend", "promote", "archive"]) assert.match(open.slice(0, open.indexOf("</tr>")), new RegExp(`data-act="${act}"`));
    assert.match(page, /holds until 2026-12-01/);
    assert.match(page, /no end date/);

    const all = (await get("/knowledge?state=all")).text;
    assert.match(all, /<span class="badge badge-warn">expired<\/span><div class="dim">expired after 2026-11-22<\/div>/);
    assert.match(all, /archived: wrong &lt;b&gt;one&lt;\/b&gt;/);
    assert.match(all, /promoted to decision \(decision: Promoted note\.\)/);
    // An expired note can be restored or archived; one put away can only be restored.
    const rowOf = (text, marker) => { const at = text.indexOf(marker); return text.slice(text.lastIndexOf("<tr", at), text.indexOf("</tr>", at)); };
    assert.match(rowOf(all, "Holds until yesterday"), /data-act="restore"[\s\S]*data-act="archive"/);
    assert.match(rowOf(all, "Archived about prod"), /data-act="restore"/);
    assert.equal(/data-act="archive"/.test(rowOf(all, "Archived about prod")), false);
    assert.equal(/data-act="promote"/.test(rowOf(all, "Holds until yesterday")), false);

    // What someone typed cannot become markup.
    assert.equal(all.includes("<script>alert(1)</script>"), false);
    assert.match(all, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/);

    const prod = (await get("/knowledge?state=all&environment=prod")).text;
    assert.match(prod, /Archived about prod/);
    assert.match(prod, /An open note for everyone\./, "the notes that name none apply to prod too");
    assert.equal(prod.includes("Open note about stg"), false);
    assert.match((await get("/knowledge?state=expired")).text, /Holds until yesterday/);
    assert.match((await get("/knowledge?state=nonsense&environment=nowhere")).text, /Open note about stg\./, "an unknown filter is the default");
  });
});

test("the page lists flags, proposals with the command to accept them, skills, runbooks with their problems, the journal and the briefings", async () => {
  const { paths } = await setup();
  await fill(paths);
  await withServer(paths, async ({ get }) => {
    const page = (await get("/knowledge")).text;
    assert.match(page, /under-replication count/);
    assert.match(page, /The report lacks counts\. &lt;i&gt;x&lt;\/i&gt;/);
    assert.match(page, /data-act="dismiss" data-id="[^"]+" title="Close it without making a skill"/);

    // A proposal is read in full, marked as a draft, and accepted by the command, never by the page.
    assert.match(page, /<details class="kb-proposal">\s*<summary><strong>A proposal<\/strong> <span class="dim">skills\/a-skill<\/span> <span class="badge badge-warn"[^>]*>draft<\/span>/);
    assert.match(page, /1\. &lt;b&gt;do&lt;\/b&gt;/);
    assert.match(page, /<code>node src\/cli\.mjs memory accept p1<\/code>\. The page never writes a skill\./);
    assert.equal(/data-act="accept"/.test(page), false);

    assert.match(page, /<strong>loops<\/strong> <span class="badge badge-ok"[^>]*>protected<\/span>/);
    assert.match(page, /&lt;b&gt;mine&lt;\/b&gt; &amp; yours/);
    assert.match(page, /<strong>mine<\/strong><\/td>/, "a skill of your own is not marked protected");

    assert.match(page, /<strong>good<\/strong><div class="dim">yours · finding<\/div>/);
    assert.match(page, /<strong>broken<\/strong>/);
    assert.match(page, /class="kb-bad">It needs a line &#39;Applies to: `pattern`&#39;\./, "what is wrong with a runbook is shown, and escaped");

    assert.match(page, /<strong>2026-11-26<\/strong> <a href="\/knowledge\/file\?kind=journal&amp;path=2026-11-26%2Fbrief\.md">all environments<\/a> · <a href="\/knowledge\/file\?kind=journal&amp;path=2026-11-26%2Fstg%2Fbrief\.md">stg<\/a>/);
    assert.ok(page.indexOf("2026-11-26<") < page.indexOf("2026-11-25<"), "newest day first");
    assert.match(page, /kind=briefs&amp;path=2026-11-26T09-49-16-123Z-state\.md">2026-11-26T09-49-16-123Z-state<\/a>/);
    assert.match(page, /<span class="dim">automatic briefings:<\/span> <a href="\/knowledge\/file\?kind=journal&amp;path=2026-11-26%2Fbriefs%2F2026-11-26T09-49-16-123Z-state\.md">10:49<\/a>/);
    const quietDay = page.slice(page.indexOf("<li><strong>2026-11-25</strong>"), page.indexOf("</li>", page.indexOf("<li><strong>2026-11-25</strong>")));
    assert.match(quietDay, /all environments/);
    assert.equal(quietDay.includes("automatic briefings"), false, "a day with none lists none");
  });
});

test("only a journal or briefing file can be shown, and nothing outside its folder", async () => {
  const { paths } = await setup();
  await fill(paths);
  await writeFile(path.join(paths.outboxPath, "secret.md"), "not for the page\n", "utf8");
  await withServer(paths, async ({ get }) => {
    const ok = await get("/knowledge/file?kind=journal&path=2026-11-26/brief.md");
    assert.equal(ok.status, 200);
    assert.match(ok.text, /<title>Journal 2026-11-26 · all environments<\/title>/);
    assert.match(ok.text, /A &lt;b&gt;day&lt;\/b&gt;\./, "shown as text");
    assert.match((await get("/knowledge/file?kind=journal&path=2026-11-26/stg/brief.md")).text, /<title>Journal 2026-11-26 · stg<\/title>/);
    assert.match((await get("/knowledge/file?kind=briefs&path=2026-11-26T09-49-16-123Z-state.md")).text, /stg needs a look\./);
    const auto = await get("/knowledge/file?kind=journal&path=2026-11-26/briefs/2026-11-26T09-49-16-123Z-state.md");
    assert.equal(auto.status, 200);
    assert.match(auto.text, /<title>Journal 2026-11-26 · briefing at 10:49<\/title>/);
    assert.match(auto.text, /An &lt;b&gt;automatic&lt;\/b&gt; one\./, "shown as text");

    for (const [route, status] of [
      ["/knowledge/file?kind=journal&path=../secret.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/../brief.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/..%2F..%2Fsecret.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/stg/brief.md.bak", 400],
      ["/knowledge/file?kind=journal&path=%2Fetc%2Fpasswd", 400],
      ["/knowledge/file?kind=briefs&path=../secret.md", 400],
      ["/knowledge/file?kind=briefs&path=..", 400],
      ["/knowledge/file?kind=reports&path=secret.md", 400],
      ["/knowledge/file?kind=journal", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/briefs/..%2Fbrief.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/briefs/notes.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/briefs/2026-11-26T09-49-16-123Z-env-stg.md", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/briefs/2026-11-26T09-49-16-123Z-state.md.bak", 400],
      ["/knowledge/file?kind=journal&path=2026-11-26/briefs/2026-11-26T11-00-00-000Z-state.md", 404],
      ["/knowledge/file?kind=journal&path=2026-11-24/brief.md", 404],
      ["/knowledge/file?kind=briefs&path=nope.md", 404],
    ]) assert.equal((await get(route)).status, status, route);
  });
  assert.rejects(() => readKnowledgeFile({ outboxPath: "", kind: "journal", rel: "2026-11-26/brief.md" }), /no outbox/);
  assert.rejects(() => readKnowledgeFile({ outboxPath: paths.outboxPath, kind: "journal", rel: "2026-11-26/../brief.md" }), /not a journal file/);
});

test("a note is archived, restored, extended and promoted from the page, by the same functions the command uses", async () => {
  const { paths } = await setup();
  await fill(paths);
  const find = async (text) => (await readNotes(paths.memoryPath, NOW)).find((note) => note.text === text);
  await withServer(paths, async ({ post, get }) => {
    const open = await find("Open note about stg.");
    const everyone = await find("An open note for everyone.");

    const archived = await post("/api/note-archive", { id: open.id, reason: "fixed upstream" });
    assert.equal(archived.status, 200, JSON.stringify(archived.body));
    assert.equal(archived.body.id, open.id);
    const after = await find("Open note about stg.");
    assert.deepEqual([after.state, after.reason], ["archived", "fixed upstream"]);
    assert.equal(typeof (await readJournal(memoryPaths(paths.memoryPath).notes)).at(-1).by, "string", "who did it is recorded");
    assert.equal((await get("/knowledge")).text.includes("Open note about stg"), false, "it is gone from the open list");

    const restored = await post("/api/note-restore", { id: open.id, until: "2026-12-10" });
    assert.equal(restored.status, 200, JSON.stringify(restored.body));
    assert.deepEqual([(await find("Open note about stg.")).state, (await find("Open note about stg.")).until], ["open", "2026-12-10"]);
    const extended = await post("/api/note-restore", { id: open.id, until: "2026-12-20" });
    assert.equal(extended.status, 200);
    assert.equal((await find("Open note about stg.")).until, "2026-12-20");

    // Promoting makes the decision, or the flag, and marks the note.
    const decision = await post("/api/note-promote", { id: everyone.id, to: "decision", topic: "infra", because: "Agreed with the owner." });
    assert.equal(decision.status, 200, JSON.stringify(decision.body));
    assert.deepEqual([(await find("An open note for everyone.")).state, (await find("An open note for everyone.")).to], ["promoted", "decision"]);
    assert.equal((await readJournal(memoryPaths(paths.memoryPath).decisions)).at(-1).because, "Agreed with the owner.");
    const skill = await post("/api/note-promote", { id: open.id, to: "skill", title: "stg-skill" });
    assert.equal(skill.status, 200, JSON.stringify(skill.body));
    assert.equal((await readJournal(memoryPaths(paths.memoryPath).flags)).at(-1).title, "stg-skill");

    // What does not make sense is refused, with the reason, and changes nothing.
    const before = (await readJournal(memoryPaths(paths.memoryPath).notes)).length;
    const bad = async (route, body, pattern) => { const r = await post(route, body); assert.equal(r.status, 400, route); assert.match(r.body.reason, pattern, route); };
    await bad("/api/note-archive", { id: "zzzz0000" }, /No note starts with/);
    await bad("/api/note-archive", { id: "abc" }, /first four characters or more/);
    await bad("/api/note-archive", { id: 5 }, /named by its id/);
    await bad("/api/note-archive", {}, /named by its id/);
    await bad("/api/note-restore", { id: everyone.id, until: "2020-01-01" }, /cannot be before today/);
    await bad("/api/note-restore", { id: (await find("Holds until yesterday.")).id, until: "someday" }, /is a day, YYYY-MM-DD/);
    await bad("/api/note-promote", { id: (await find("Holds until yesterday.")).id, to: "decision", topic: "infra" }, /needs --title, --decision, and --because/);
    await bad("/api/note-promote", { id: (await find("Holds until yesterday.")).id, to: "rulebook" }, /promoted to: decision, skill/);
    assert.equal((await readJournal(memoryPaths(paths.memoryPath).notes)).length, before, "nothing was written");
  });
});

test("the new routes answer only the page itself, and the page script parses", async () => {
  const { paths } = await setup();
  await fill(paths);
  await withServer(paths, async ({ post, get, port }) => {
    const id = (await readNotes(paths.memoryPath, NOW))[0].id;
    for (const route of ["/api/note-archive", "/api/note-restore", "/api/note-promote"]) {
      assert.equal((await post(route, { id }, { origin: "https://evil.example" })).status, 403, route);
    }
    assert.equal((await post("/api/note-archive", { id }, { origin: `http://127.0.0.1:${port}` })).status, 200);
    // fetch will not send another Host, so ask with a plain request: a page asked for under another name is refused too.
    const status = await new Promise((resolve, reject) => {
      const request = http.request({ host: "127.0.0.1", port, path: "/knowledge", headers: { host: "evil.example" } }, (response) => { response.resume(); resolve(response.statusCode); });
      request.on("error", reject);
      request.end();
    });
    assert.equal(status, 403);

    const page = (await get("/knowledge")).text;
    const script = [...page.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
    new Function(script);
    for (const needle of ['"/api/note-archive"', '"/api/note-restore"', '"/api/note-promote"', '"/api/dismiss"', '"/api/note"', "location.reload()", 'data-for=decision']) assert.equal(script.includes(needle), true, needle);
    assert.match(page, /<dialog id="kb-promote"/);
    assert.match(page, /<p id="kb-status" class="meta kb-status" role="status"><\/p>/, "the message spans the page, not one narrow column");
    assert.match(page, /<form id="kb-add"/);
  });
});

test("adding a note from the page takes an environment and a day it holds until", async () => {
  const { paths } = await setup();
  await withServer(paths, async ({ post, get }) => {
    const ok = await post("/api/note", { environment: "prod", text: "Prod is read-only this week.", until: "2026-12-02" });
    assert.equal(ok.status, 200, JSON.stringify(ok.body));
    const [note] = await readNotes(paths.memoryPath, NOW);
    assert.deepEqual([note.environment, note.until, note.text], ["prod", "2026-12-02", "Prod is read-only this week."]);
    assert.match((await get("/knowledge?environment=prod")).text, /holds until 2026-12-02/);
    assert.equal((await post("/api/note", { environment: "nowhere", text: "x" })).status, 400);
  });
  assert.ok(root);
});

// ---- the dream inbox, decisions, incident episodes and failure packets ----

// Built when the test runs, so no token shape is written in this file.
const GH_TOKEN = "ghp_" + "A1b2C3d4".repeat(4);
const AWS_KEY = "AKIA" + "ABCDEFGHIJ234567";
const API_KEY = "sk-" + "x1Y2z3".repeat(5);
const SECRETS = [GH_TOKEN, AWS_KEY, API_KEY];
const XSS = "<script>alert(1)</script>";
const XSS_ESCAPED = "&lt;script&gt;alert(1)&lt;/script&gt;";
const rowOf = (text, marker) => { const at = text.indexOf(marker); assert.notEqual(at, -1, `${marker} is on the page`); return text.slice(text.lastIndexOf("<tr", at), text.indexOf("</tr>", at)); };
const sectionOf = (text, title) => { const at = text.indexOf(`<h2>${title}</h2>`); assert.notEqual(at, -1, `${title} is on the page`); return text.slice(at, text.indexOf("</section>", at)); };

// The stores as they are on disk. What is hostile is written raw: the functions that write
// these stores scrub or refuse it, and the page must hold up without them.
async function fillStores({ dir, paths }) {
  const memory = paths.memoryPath;
  await writeFile(path.join(dir, "secret.md"), "not for the page\n", "utf8");

  const dream = (id, kind, status, environment, at, more = {}) => JSON.stringify({ id, at, environment, kind, status, summary: `${kind} for ${environment}`, citations: [], verifier: { checked: 0, verdict: "none", codes: [], rules: [] }, payload: {}, ...more });
  await writeFile(path.join(memory, "dream-inbox.jsonl"), [
    dream("drm_aaaaaaaaaaa1", "note-retire", "pending", "prod", "2026-11-25T23:45:00.000Z", { summary: `Retire the prod note ${XSS} ${GH_TOKEN}` }),
    dream("drm_bbbbbbbbbbb2", "skill-proposal", "quarantined", "stg", "2026-11-24T23:45:00.000Z", { summary: "A stg skill draft [withheld: not verified]", verifier: { checked: 1, verdict: "block", codes: ["ksre:violation-category/unsupported-claim"], rules: ["verifier:rule/<b>dream</b>-unverifiable-inline"], failureMode: "" } }),
    dream("drm_ccccccccccc3", "incident-episode", "pending", "stg", "2026-11-23T23:45:00.000Z", { summary: "An episode for the stg incident inc_stg-9", payload: { id: "inc_stg-9" } }),
    dream("drm_ddddddddddd4", "decision-supersede", "pending", "prod", "2026-11-22T23:45:00.000Z", { summary: "A temporary decision reached its revisit day" }),
    dream("drm_eeeeeeeeeee5", "note-merge", "applied", "prod", "2026-11-21T23:45:00.000Z"),
    dream("drm_fffffffffff6", "note-merge", "dismissed", "stg", "2026-11-20T23:45:00.000Z"),
    dream("drm_0000000000a7", "note-merge", "pending", "prod", "2026-11-19T23:45:00.000Z", { summary: 7, verifier: "odd", payload: null }),
    "{ not json",
    "",
  ].join("\n"), "utf8");
  for (const [quarter, files] of [["2026-Q3", ["notes.jsonl", "acks.jsonl"]], ["2026-Q2", ["flags.jsonl"]], ["junk", ["x.jsonl"]]]) {
    await mkdir(path.join(memory, "archive", quarter), { recursive: true });
    for (const name of files) await writeFile(path.join(memory, "archive", quarter, name), "{}\n", "utf8");
  }

  const decision = (id, day, environment, more = {}) => JSON.stringify({ id, at: `2026-11-${day}T09:00:00.000Z`, topic: "infra", title: `Title of ${id}`, decision: `Decision of ${id}`, because: `Reason of ${id}`, environment, ...more });
  await writeFile(path.join(memory, "decisions.jsonl"), `${[
    decision("DEC-2026-001", "01", "", { title: `A rule for all ${XSS}` }),
    decision("DEC-2026-002", "02", "prod", { status: "temporary", revisit_by: "2026-11-20", decision: `Keep the prod override ${AWS_KEY}` }),
    decision("DEC-2026-003", "03", "stg", { status: "temporary", revisit_by: "2026-12-30" }),
    decision("DEC-2026-004", "04", "stg"),
    decision("DEC-2026-005", "05", "stg", { supersedes: "DEC-2026-004" }),
  ].join("\n")}\n`, "utf8");

  await recordIncident(memory, { id: "inc_prod-001", environment: "prod", at: "2026-11-10T08:00:00.000Z", root_cause: "A full disk on broker 2 stopped the log cleaner.", resources: ["Kafka/prod-kafka"] }, { now: NOW });
  const episode = (id, at, more = {}) => JSON.stringify({ id, at, environment: "stg", cluster: "", started_at: "", resolved_at: "", finding_keys: [], resources: [], symptoms: [], root_cause: "A plain cause.", ruled_out: [], decision_ids: [], gitops_refs: [], verified_checks: [], correlation_ids: [], ...more });
  const month = path.join(memory, "incidents", "2026-11");
  await writeFile(path.join(month, "inc_stg-xss.json"), episode("inc_stg-xss", "2026-11-12T08:00:00.000Z", { root_cause: `A bad rollout ${XSS} ${API_KEY}`, finding_keys: [`Pod/x|Pod|${XSS}`] }), "utf8");
  await writeFile(path.join(month, "inc_stg-xss.md"), `# inc_stg-xss\n\n${XSS}\n\nIt printed ${API_KEY} once.\n`, "utf8");
  await mkdir(path.join(memory, "incidents", "2026-10"), { recursive: true });
  await writeFile(path.join(memory, "incidents", "2026-10", "inc_stg-bare.json"), episode("inc_stg-bare", "2026-10-05T08:00:00.000Z"), "utf8");
  await symlink(path.join(dir, "secret.md"), path.join(month, "inc_link.md"));
  await writeFile(path.join(month, "inc_big.md"), "y".repeat(270_000), "utf8");

  const failures = path.join(paths.outboxPath, "failures");
  const written = await writeFailurePacket({ collector: "registry", check: "subjects-shape", message: "The subjects list was an object.", hint: "Compare it with the registry fixture.", environment: "prod", status: 200 }, { outbox: paths.outboxPath, env: {} });
  await writeFile(path.join(failures, "stg-raw.json"), JSON.stringify({ collector: "connect", class: "CONTRACT_VIOLATION", check: "connectors-shape", hint: `Look at ${XSS}`, message: `The reply held ${GH_TOKEN}`, environment: "stg", status: 500, inputs: {} }), "utf8");
  await writeFile(path.join(failures, "stg-raw.md"), `# Failure packet\n\n${XSS}\n\nThe reply held ${GH_TOKEN}\n`, "utf8");
  await writeFile(path.join(failures, "global.json"), JSON.stringify({ collector: "k8s", class: "CONTRACT_VIOLATION", check: "pods-shape", hint: "A packet for no environment.", message: "", environment: "" }), "utf8");
  await writeFile(path.join(failures, "broken.json"), "{ nope", "utf8");
  await writeFile(path.join(failures, "list.json"), "[]", "utf8");
  await writeFile(path.join(failures, "big.json"), JSON.stringify({ check: "too-big-check", message: "y".repeat(270_000) }), "utf8");
  await writeFile(path.join(dir, "outside.json"), JSON.stringify({ check: "outside-check", environment: "" }), "utf8");
  await symlink(path.join(dir, "outside.json"), path.join(failures, "link.json"));
  await symlink(path.join(dir, "secret.md"), path.join(failures, "link.md"));
  await mkdir(path.join(failures, "folder.md"));
  await writeFile(path.join(failures, "big.md"), "y".repeat(270_000), "utf8");
  // A packet carries no time, so the page orders them by when the file was written.
  for (const [file, day] of [[written.jsonPath, 26], [path.join(failures, "stg-raw.json"), 25], [path.join(failures, "global.json"), 24]]) {
    await utimes(file, new Date(`2026-11-${day}T08:00:00.000Z`), new Date(`2026-11-${day}T08:00:00.000Z`));
  }
  return { packet: path.basename(written.jsonPath, ".json"), packetClass: written.packet.class };
}

test("the page shows the dream inbox with its counts and cold archive: a pending item with the command to apply it, a quarantined one without", async () => {
  const made = await setup();
  await fillStores(made);
  await withServer(made.paths, async ({ get }) => {
    const page = (await get("/knowledge")).text;
    const section = sectionOf(page, "Dream inbox");
    assert.match(section, /pending 4 · quarantined 1 · applied 1 · dismissed 1\. Cold archive: 2026-Q3 \(2 files\), 2026-Q2 \(1 file\)\. <code>node src\/cli\.mjs memory dream review<\/code>/);
    assert.equal(section.includes("junk"), false, "only a folder named as a quarter is counted");

    const pending = rowOf(section, "drm_aaaaaaaaaaa1");
    assert.match(pending, /<span class="badge badge-ok">pending<\/span>/);
    assert.match(pending, /<code>node src\/cli\.mjs memory dream apply drm_aaaaaaaaaaa1<\/code>\. The page never applies a dream candidate\./);
    assert.match(pending, /data-act="dream-dismiss" data-id="drm_aaaaaaaaaaa1"/);
    assert.match(pending, /<span class="badge badge-unknown">prod<\/span>/);

    // An episode needs a cause from a person, and a temporary decision may take a new one.
    assert.match(rowOf(section, "drm_ccccccccccc3"), /memory dream apply drm_ccccccccccc3 --root-cause &quot;\.\.\.&quot;<\/code>\. The page never applies a dream candidate\. It needs <code>--root-cause<\/code>/);
    assert.match(rowOf(section, "drm_ddddddddddd4"), /memory dream apply drm_ddddddddddd4<\/code>\.[^<]*Add <code>--decision &quot;\.\.\.&quot; --because &quot;\.\.\.&quot;<\/code>/);

    const quarantined = rowOf(section, "drm_bbbbbbbbbbb2");
    assert.match(quarantined, /<span class="badge badge-warn"[^>]*>quarantined<\/span>/);
    assert.match(quarantined, /<div class="kb-bad">verifier: block; codes ksre:violation-category\/unsupported-claim; rules verifier:rule\/&lt;b&gt;dream&lt;\/b&gt;-unverifiable-inline<\/div>/);
    assert.match(quarantined, /data-act="dream-dismiss" data-id="drm_bbbbbbbbbbb2"/);
    assert.equal(quarantined.includes("memory dream apply"), false, "a quarantined item gets no command to apply it");

    // What is applied or dismissed is counted, not listed. Newest first. A row with odd fields is still a row.
    assert.equal(page.includes("drm_eeeeeeeeeee5") || page.includes("drm_fffffffffff6"), false);
    assert.ok(section.indexOf("drm_aaaaaaaaaaa1") < section.indexOf("drm_bbbbbbbbbbb2") && section.indexOf("drm_bbbbbbbbbbb2") < section.indexOf("drm_ccccccccccc3"));
    assert.match(rowOf(section, "drm_0000000000a7"), /memory dream apply drm_0000000000a7<\/code>/);
    // Nothing on the page applies one.
    assert.equal(/dream-apply/.test(page), false);

    const prod = sectionOf((await get("/knowledge?environment=prod")).text, "Dream inbox");
    for (const id of ["drm_aaaaaaaaaaa1", "drm_ddddddddddd4"]) assert.equal(prod.includes(id), true, id);
    for (const id of ["drm_bbbbbbbbbbb2", "drm_ccccccccccc3"]) assert.equal(prod.includes(id), false, id);
    assert.match(prod, /pending 4 · quarantined 1 · applied 1 · dismissed 1\./, "the counts are of every environment, like the note counts");
    const stg = sectionOf((await get("/knowledge?environment=stg")).text, "Dream inbox");
    for (const id of ["drm_bbbbbbbbbbb2", "drm_ccccccccccc3"]) assert.equal(stg.includes(id), true, id);
    for (const id of ["drm_aaaaaaaaaaa1", "drm_ddddddddddd4", "drm_0000000000a7"]) assert.equal(stg.includes(id), false, id);
  });
});

test("the page shows decisions in force with the overdue ones marked, confirmed incidents and failure packets, each for the environment asked for", async () => {
  const made = await setup();
  const { packet, packetClass } = await fillStores(made);
  await withServer(made.paths, async ({ get }) => {
    const page = (await get("/knowledge")).text;

    const decisions = sectionOf(page, "Decisions");
    assert.match(rowOf(decisions, "DEC-2026-002"), /<span class="badge badge-warn"[^>]*>overdue<\/span><\/td>\s*<td>2026-11-20<\/td>/);
    assert.match(rowOf(decisions, "DEC-2026-003"), /<span class="badge badge-ok">temporary<\/span><\/td>\s*<td>2026-12-30<\/td>/);
    const everyone = rowOf(decisions, "DEC-2026-001");
    assert.match(everyone, /<td>infra<\/td>\s*<td><span class="dim">all<\/span><\/td>\s*<td><span class="badge badge-ok">active<\/span><\/td>\s*<td><span class="dim">none<\/span><\/td>/);
    assert.match(everyone, /<div>Decision of DEC-2026-001<\/div><div class="dim">because Reason of DEC-2026-001<\/div>/);
    assert.equal(decisions.includes("DEC-2026-004"), false, "a superseded decision is not in force");
    assert.match(decisions, /1 superseded or reverted not shown\./);
    assert.ok(decisions.indexOf("DEC-2026-005") < decisions.indexOf("DEC-2026-001"), "newest first");

    const incidents = sectionOf(page, "Confirmed incidents");
    const confirmed = rowOf(incidents, "inc_prod-001");
    assert.match(confirmed, /<a href="\/knowledge\/file\?kind=incidents&amp;path=inc_prod-001\.md">inc_prod-001<\/a><div class="dim">2026-11-10<\/div>/);
    assert.match(confirmed, /A full disk on broker 2 stopped the log cleaner\./);
    assert.match(confirmed, /<span class="dim">resources:<\/span> <code>Kafka\/prod-kafka<\/code>/);
    assert.match(rowOf(incidents, "inc_stg-bare"), /<code>inc_stg-bare<\/code>/, "an episode with no Markdown is named, not linked");
    assert.equal(rowOf(incidents, "inc_stg-bare").includes("<a "), false);
    assert.ok(incidents.indexOf("inc_stg-xss") < incidents.indexOf("inc_prod-001") && incidents.indexOf("inc_prod-001") < incidents.indexOf("inc_stg-bare"), "newest first");

    const packets = sectionOf(page, "Failure packets");
    const first = rowOf(packets, "subjects-shape");
    assert.equal(first.includes(`<a href="/knowledge/file?kind=failures&amp;path=${packet}.md">${packet}</a><div class="dim">2026-11-26 08:00</div>`), true);
    assert.equal(first.includes(`<span class="badge badge-warn">${packetClass}</span>`), true);
    assert.match(first, /subjects-shape<div class="dim">registry · HTTP 200<\/div>/);
    assert.match(first, /Compare it with the registry fixture\.<div class="dim">The subjects list was an object\.<\/div>/);
    assert.match(rowOf(packets, "connectors-shape"), /kind=failures&amp;path=stg-raw\.md">stg-raw<\/a>/);
    assert.match(rowOf(packets, "pods-shape"), /<code>global<\/code>/, "a packet with no Markdown is named, not linked");
    assert.ok(packets.indexOf("subjects-shape") < packets.indexOf("connectors-shape") && packets.indexOf("connectors-shape") < packets.indexOf("pods-shape"), "newest first");
    for (const absent of ["outside-check", "too-big-check", ">broken<", ">list<", ">link<", ">big<"]) assert.equal(packets.includes(absent), false, `${absent}: a link, a big file and what is not a packet are passed over`);

    const prod = (await get("/knowledge?environment=prod")).text;
    const stg = (await get("/knowledge?environment=stg")).text;
    const has = (text, title, present, absent) => {
      const section = sectionOf(text, title);
      for (const item of present) assert.equal(section.includes(item), true, `${title}: ${item} is shown`);
      for (const item of absent) assert.equal(section.includes(item), false, `${title}: ${item} is left out`);
    };
    has(prod, "Decisions", ["DEC-2026-001", "DEC-2026-002", "Decisions in force for prod"], ["DEC-2026-003", "DEC-2026-005"]);
    has(stg, "Decisions", ["DEC-2026-001", "DEC-2026-003", "DEC-2026-005"], ["DEC-2026-002"]);
    has(prod, "Confirmed incidents", ["inc_prod-001"], ["inc_stg-xss", "inc_stg-bare"]);
    has(stg, "Confirmed incidents", ["inc_stg-xss", "inc_stg-bare"], ["inc_prod-001"]);
    has(prod, "Failure packets", ["subjects-shape", "pods-shape"], ["connectors-shape"]);
    has(stg, "Failure packets", ["connectors-shape", "pods-shape"], ["subjects-shape"]);
  });
});

test("what a store holds cannot become markup, and a token in it is never shown", async () => {
  const made = await setup();
  await fillStores(made);
  await withServer(made.paths, async ({ get }) => {
    for (const route of ["/knowledge", "/knowledge?environment=prod", "/knowledge?environment=stg", "/knowledge?state=all"]) {
      const page = (await get(route)).text;
      assert.equal(page.includes(XSS), false, route);
      for (const secret of SECRETS) assert.equal(page.includes(secret), false, `${route}: no token`);
    }
    const page = (await get("/knowledge")).text;
    for (const title of ["Dream inbox", "Decisions", "Confirmed incidents", "Failure packets"]) {
      const section = sectionOf(page, title);
      assert.equal(section.includes(XSS_ESCAPED), true, `${title}: shown as text`);
      assert.equal(section.includes("[redacted]"), true, `${title}: the token is cut`);
    }
    assert.match(rowOf(page, "drm_aaaaaaaaaaa1"), /Retire the prod note &lt;script&gt;alert\(1\)&lt;\/script&gt; \[redacted\]/);
    assert.match(rowOf(page, "DEC-2026-002"), /Keep the prod override \[redacted\]/);
    assert.match(rowOf(page, "inc_stg-xss"), /A bad rollout &lt;script&gt;alert\(1\)&lt;\/script&gt; \[redacted\]/);
    assert.match(rowOf(page, "connectors-shape"), /Look at &lt;script&gt;alert\(1\)&lt;\/script&gt;<div class="dim">The reply held \[redacted\]<\/div>/);

    for (const route of ["/knowledge/file?kind=incidents&path=inc_stg-xss.md", "/knowledge/file?kind=failures&path=stg-raw.md"]) {
      const file = await get(route);
      assert.equal(file.status, 200, route);
      assert.equal(file.text.includes(XSS), false, route);
      assert.equal(file.text.includes(XSS_ESCAPED), true, route);
      for (const secret of SECRETS) assert.equal(file.text.includes(secret), false, `${route}: no token`);
      assert.match(file.text, /\[redacted\]/, route);
    }
  });
});

test("the page and the reader hold up with empty stores, with no outbox, and with what an older caller passes", async () => {
  const made = await setup();
  await withServer(made.paths, async ({ get }) => {
    const page = (await get("/knowledge")).text;
    assert.match(page, /pending 0 · quarantined 0 · applied 0 · dismissed 0\. Cold archive: nothing archived yet\./);
    assert.match(page, /Nothing waits for review\./);
    assert.match(page, /No decisions in force\./);
    assert.match(page, /No confirmed incidents\./);
    assert.match(page, /No failure packets\./);
    assert.match((await get("/knowledge?environment=stg")).text, /No failure packets for stg\./);
  });
  const data = await collectKnowledge({ memoryPath: path.join(made.dir, "no-such-memory"), outboxPath: "", environments: ["stg"], now: NOW });
  assert.deepEqual([data.dreamInbox, data.coldArchive, data.decisions, data.incidents, data.failurePackets], [[], [], [], [], []]);
  assert.deepEqual(data.dreamCounts, { pending: 0, quarantined: 0, applied: 0, dismissed: 0 });
  assert.deepEqual([data.dreamHidden, data.decisionsHidden, data.decisionsClosed, data.incidentsHidden, data.failuresHidden], [0, 0, 0, 0, 0]);
  for (const key of ["dreamCounts", "dreamInbox", "coldArchive", "decisions", "incidents", "failurePackets"]) delete data[key];
  assert.match(renderKnowledgePage(data, { style: "", now: NOW }), /<h2>Failure packets<\/h2>/);
});

test("an incident or failure packet file is shown only by its own name, as a regular file inside its folder", async () => {
  const made = await setup();
  const { packet } = await fillStores(made);
  const { paths } = made;
  await withServer(paths, async ({ get }) => {
    const incident = await get("/knowledge/file?kind=incidents&path=inc_prod-001.md");
    assert.equal(incident.status, 200);
    assert.match(incident.text, /<title>Incident inc_prod-001<\/title>/);
    assert.match(incident.text, /A full disk on broker 2 stopped the log cleaner\./);
    const failure = await get(`/knowledge/file?kind=failures&path=${packet}.md`);
    assert.equal(failure.status, 200);
    assert.equal(failure.text.includes(`<title>Failure packet ${packet}</title>`), true);
    assert.match(failure.text, /- Check: subjects-shape/);

    for (const [route, status] of [
      ["/knowledge/file?kind=incidents&path=../secret.md", 400],
      ["/knowledge/file?kind=incidents&path=inc_..%2F..%2Fsecret.md", 400],
      ["/knowledge/file?kind=incidents&path=inc_a..b.md", 400],
      ["/knowledge/file?kind=incidents&path=%2Fetc%2Fpasswd", 400],
      ["/knowledge/file?kind=incidents&path=2026-11/inc_prod-001.md", 400],
      ["/knowledge/file?kind=incidents&path=2026-11%2Finc_prod-001.md", 400],
      ["/knowledge/file?kind=incidents&path=inc_prod-001.json", 400],
      ["/knowledge/file?kind=incidents&path=inc_prod-001.md.bak", 400],
      ["/knowledge/file?kind=incidents&path=prod-001.md", 400],
      ["/knowledge/file?kind=incidents&path=stg-raw.md", 400],
      ["/knowledge/file?kind=incidents", 400],
      ["/knowledge/file?kind=incidents&path=inc_link.md", 400],
      ["/knowledge/file?kind=incidents&path=inc_big.md", 400],
      ["/knowledge/file?kind=incidents&path=inc_missing.md", 404],
      ["/knowledge/file?kind=failures&path=../secret.md", 400],
      ["/knowledge/file?kind=failures&path=..%2F..%2Fsecret.md", 400],
      ["/knowledge/file?kind=failures&path=%2Fetc%2Fpasswd", 400],
      ["/knowledge/file?kind=failures&path=sub/stg-raw.md", 400],
      ["/knowledge/file?kind=failures&path=stg-raw.json", 400],
      ["/knowledge/file?kind=failures&path=stg-raw.md.bak", 400],
      ["/knowledge/file?kind=failures&path=.hidden.md", 400],
      ["/knowledge/file?kind=failures&path=a..b.md", 400],
      ["/knowledge/file?kind=failures", 400],
      ["/knowledge/file?kind=failures&path=link.md", 400],
      ["/knowledge/file?kind=failures&path=folder.md", 400],
      ["/knowledge/file?kind=failures&path=big.md", 400],
      ["/knowledge/file?kind=failures&path=nope.md", 404],
      ["/knowledge/file?kind=memory&path=agent.md", 400],
      ["/knowledge/file?kind=archive&path=2026-Q3/notes.jsonl", 400],
    ]) {
      const response = await get(route);
      assert.equal(response.status, status, route);
      assert.equal(response.text.includes("not for the page"), false, route);
    }
  });
  await assert.rejects(() => readKnowledgeFile({ outboxPath: paths.outboxPath, memoryPath: "", kind: "incidents", rel: "inc_prod-001.md" }), /Memory is not configured/);
  await assert.rejects(() => readKnowledgeFile({ outboxPath: "", memoryPath: paths.memoryPath, kind: "failures", rel: "stg-raw.md" }), /no outbox/);
  await assert.rejects(() => readKnowledgeFile({ outboxPath: "", memoryPath: paths.memoryPath, kind: "journal", rel: "2026-11-26/brief.md" }), /no outbox/);
  await assert.rejects(() => readKnowledgeFile({ outboxPath: "", memoryPath: "", kind: "reports", rel: "x.md" }), (error) => error.status === 400);
  // An incident file is read with no outbox, and a failure packet with no memory.
  assert.match((await readKnowledgeFile({ outboxPath: "", memoryPath: paths.memoryPath, kind: "incidents", rel: "inc_prod-001.md" })).markdown, /# inc_prod-001/);
  assert.match((await readKnowledgeFile({ outboxPath: paths.outboxPath, memoryPath: "", kind: "failures", rel: "stg-raw.md" })).title, /^Failure packet stg-raw$/);
});

test("a dream candidate is dismissed from the page and never applied: off with Knowledge, only for the page itself, and only by a real id", async () => {
  const off = await setup({ knowledge: false });
  await fillStores(off);
  const inbox = (paths) => readFile(path.join(paths.memoryPath, "dream-inbox.jsonl"), "utf8");
  const untouched = await inbox(off.paths);
  await withServer(off.paths, async ({ post }) => {
    const response = await post("/api/dream-dismiss", { id: "drm_aaaaaaaaaaa1" });
    assert.equal(response.status, 404);
    assert.match(response.body.reason, /Knowledge is off/);
  });
  assert.equal(await inbox(off.paths), untouched);

  const made = await setup();
  await fillStores(made);
  const { paths } = made;
  await withServer(paths, async ({ post, get, port }) => {
    assert.equal((await post("/api/dream-dismiss", { id: "drm_aaaaaaaaaaa1" }, { origin: "https://evil.example" })).status, 403);
    const foreignHost = await new Promise((resolve, reject) => {
      const request = http.request({ host: "127.0.0.1", port, path: "/api/dream-dismiss", method: "POST", headers: { host: "evil.example", "content-type": "application/json" } }, (response) => { response.resume(); resolve(response.statusCode); });
      request.on("error", reject);
      request.end(JSON.stringify({ id: "drm_aaaaaaaaaaa1" }));
    });
    assert.equal(foreignHost, 403);

    const bad = async (body, pattern) => { const r = await post("/api/dream-dismiss", body); assert.equal(r.status, 400, JSON.stringify(body)); assert.equal(r.body.ok, false); assert.match(r.body.reason, pattern, JSON.stringify(body)); };
    await bad({}, /named by its id/);
    await bad({ id: 5 }, /named by its id/);
    await bad({ id: "" }, /named by its id/);
    await bad({ id: "d".repeat(65) }, /named by its id/);
    await bad({ id: "../dream-inbox" }, /./);
    await bad({ id: "drm_999999999999" }, /No dream item/);
    await bad({ id: "drm_eeeeeeeeeee5" }, /is applied/);
    assert.equal(await inbox(paths), untouched, "nothing was written by a refused request");

    // There is no route that applies one.
    const apply = await fetch(`http://127.0.0.1:${port}/api/dream-apply`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ id: "drm_aaaaaaaaaaa1" }) });
    assert.equal(apply.status, 404);
    assert.equal(await inbox(paths), untouched);

    const done = await post("/api/dream-dismiss", { id: "drm_aaaaaaaaaaa1", reason: `not needed ${GH_TOKEN}` }, { origin: `http://127.0.0.1:${port}` });
    assert.equal(done.status, 200, JSON.stringify(done.body));
    assert.deepEqual(done.body, { ok: true, id: "drm_aaaaaaaaaaa1", status: "dismissed" });
    const item = (await readDreamInbox(paths.memoryPath)).find((row) => row.id === "drm_aaaaaaaaaaa1");
    assert.deepEqual([item.status, item.dismissedAt, item.reason], ["dismissed", NOW.toISOString(), "not needed [redacted]"]);
    // A quarantined one is dismissed the same way, with no reason.
    assert.equal((await post("/api/dream-dismiss", { id: "drm_bbbbbbbbbbb2" })).status, 200);
    await bad({ id: "drm_aaaaaaaaaaa1" }, /is dismissed/);

    const page = (await get("/knowledge")).text;
    assert.match(page, /pending 3 · quarantined 0 · applied 1 · dismissed 3\./);
    assert.equal(page.includes("drm_aaaaaaaaaaa1") || page.includes("drm_bbbbbbbbbbb2"), false);
    assert.equal(page.includes("drm_ccccccccccc3"), true);

    const script = [...page.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).join("\n");
    new Function(script);
    for (const needle of ['act === "dream-dismiss"', '"/api/dream-dismiss"', "if (reason === null) return;"]) assert.equal(script.includes(needle), true, needle);
    assert.equal(script.includes("dream-apply"), false);
  });
});
