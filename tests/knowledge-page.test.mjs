import assert from "node:assert/strict";
import http from "node:http";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createDashboardServer } from "../src/dashboard.mjs";
import { readKnowledgeFile } from "../src/knowledge-page.mjs";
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
    assert.match(page, /main > \.kb-status \{ grid-column: 1 \/ -1;/);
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
