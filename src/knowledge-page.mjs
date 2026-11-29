import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { warsawClock } from "./time.mjs";
import { JOURNAL_BRIEF_NAME } from "./briefs.mjs";
import { loadRunbooks } from "./runbooks.mjs";
import { listOpenFlags, listPendingProposals, NOTE_STATES, PROTECTED_SKILLS, readNotes } from "./memory.mjs";

// The Knowledge page: where notes, flags, proposals, skills, runbooks, the journal and the
// briefs are looked after. The main dashboard says what is happening now; this is for reading,
// deciding and putting things away, which is slower work and wants room.
//
// It only shows what the harness already keeps, and every change it makes goes through the same
// functions as the command line (`memory notes ...`, `memory dismiss`). It never accepts a
// proposal: that writes a skill file, so it shows the command and leaves it to the CLI.

const escapeHtml = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);

const DAY = /^\d{4}-\d{2}-\d{2}$/;
const NOTES_SHOWN = 200;
const DAYS_SHOWN = 30;
const BRIEFS_SHOWN = 30;
const PROPOSAL_MAX = 20_000;

async function names(dir) {
  try {
    return await readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (error?.code === "ENOENT") return [];
    throw error;
  }
}

// The name and first line of description from a skill's front matter.
function frontMatter(text) {
  const block = /^---\n([\s\S]*?)\n---/.exec(text)?.[1] ?? "";
  return { name: /^name:\s*(.+)$/m.exec(block)?.[1]?.trim() ?? "", description: /^description:\s*(.+)$/m.exec(block)?.[1]?.trim() ?? "" };
}

async function skillsIn(dir) {
  const skills = [];
  for (const entry of await names(dir)) {
    if (!entry.isDirectory() && !entry.isSymbolicLink()) continue;
    try {
      const info = frontMatter(await readFile(path.join(dir, entry.name, "SKILL.md"), "utf8"));
      skills.push({ name: info.name || entry.name, description: info.description, protected: PROTECTED_SKILLS.has(info.name || entry.name) });
    } catch {
      // Not a skill folder.
    }
  }
  return skills.sort((left, right) => left.name.localeCompare(right.name));
}

// Everything the page shows. `query` is what the filter form sent: { state, environment }.
export async function collectKnowledge({ memoryPath, outboxPath, skillsDirs = [], runbookDirs = [], environments = [], query = {}, now = new Date() }) {
  const state = query.state === "all" || NOTE_STATES.includes(query.state) ? query.state : "open";
  const environment = environments.includes(query.environment) ? query.environment : "";
  const allNotes = await readNotes(memoryPath, now);
  const counts = Object.fromEntries(NOTE_STATES.map((name) => [name, allNotes.filter((note) => note.state === name).length]));
  const shown = allNotes
    .filter((note) => state === "all" || note.state === state)
    .filter((note) => !environment || !note.environment || note.environment === environment)
    .sort((left, right) => String(right.at).localeCompare(String(left.at)));

  const proposals = [];
  for (const item of await listPendingProposals(memoryPath)) {
    let text = "";
    try {
      text = (await readFile(path.join(memoryPath, "proposals", item.file), "utf8")).slice(0, PROPOSAL_MAX);
    } catch {
      // Gone since it was listed.
    }
    proposals.push({ ...item, text });
  }

  let skills = [];
  for (const dir of skillsDirs) {
    skills = await skillsIn(dir);
    if (skills.length) break;
  }
  const runbooks = await loadRunbooks(runbookDirs.map((entry) => ({ dir: entry.dir, source: entry.source })));

  const journal = [];
  if (outboxPath) {
    const root = path.join(outboxPath, "journal");
    const days = (await names(root)).filter((entry) => entry.isDirectory() && DAY.test(entry.name)).map((entry) => entry.name).sort().reverse().slice(0, DAYS_SHOWN);
    for (const day of days) {
      const inside = await names(path.join(root, day));
      const hasAll = inside.some((entry) => entry.isFile() && entry.name === "brief.md");
      const envs = [];
      for (const entry of inside.filter((item) => item.isDirectory()).sort((left, right) => left.name.localeCompare(right.name))) {
        if ((await names(path.join(root, day, entry.name))).some((file) => file.name === "brief.md")) envs.push(entry.name);
      }
      // The briefings the dashboard wrote by itself that day, oldest first.
      const briefs = (await names(path.join(root, day, "briefs"))).filter((entry) => entry.isFile() && JOURNAL_BRIEF_NAME.test(entry.name)).map((entry) => entry.name).sort();
      journal.push({ day, hasAll, environments: envs, briefs });
    }
  }
  const briefs = outboxPath
    ? (await names(path.join(outboxPath, "briefs"))).filter((entry) => entry.isFile() && entry.name.endsWith(".md")).map((entry) => entry.name).sort().reverse().slice(0, BRIEFS_SHOWN)
    : [];

  return {
    environments, query: { state, environment }, counts, notes: shown.slice(0, NOTES_SHOWN), notesHidden: Math.max(0, shown.length - NOTES_SHOWN),
    flags: (await listOpenFlags(memoryPath)).sort((left, right) => String(right.at).localeCompare(String(left.at))),
    proposals, skills, runbooks, journal, briefs,
  };
}

// A journal or brief file the page may show: a strict list of shapes, then a check that the
// resolved path is still inside the folder it belongs to.
const JOURNAL_FILE = /^(\d{4}-\d{2}-\d{2})(?:\/([A-Za-z0-9][A-Za-z0-9._-]*))?\/brief\.md$/;
const JOURNAL_BRIEFING = /^(\d{4}-\d{2}-\d{2})\/briefs\/([0-9T-]+Z-state\.md)$/;
const clockOfName = (name) => {
  const [, date, hh, mm, ss, ms] = JOURNAL_BRIEF_NAME.exec(name);
  return warsawClock(new Date(`${date}T${hh}:${mm}:${ss}.${ms}Z`));
};
const BRIEF_FILE = /^[A-Za-z0-9][A-Za-z0-9._-]*\.md$/;

export async function readKnowledgeFile({ outboxPath, kind, rel }) {
  const fail = (status, message) => Object.assign(new Error(message), { status });
  if (!outboxPath) throw fail(404, "There is no outbox.");
  const text = String(rel ?? "");
  let root;
  let title;
  if (kind === "journal") {
    const briefing = JOURNAL_BRIEFING.exec(text);
    const match = briefing ? null : JOURNAL_FILE.exec(text);
    if (briefing && !JOURNAL_BRIEF_NAME.test(briefing[2])) throw fail(400, "That is not a journal file.");
    if (!briefing && (!match || match[2] === "..")) throw fail(400, "That is not a journal file.");
    root = path.join(outboxPath, "journal");
    title = briefing ? `Journal ${briefing[1]} · briefing at ${clockOfName(briefing[2])}` : `Journal ${match[1]}${match[2] ? ` · ${match[2]}` : " · all environments"}`;
  } else if (kind === "briefs") {
    if (!BRIEF_FILE.test(text) || text.includes("..")) throw fail(400, "That is not a briefing file.");
    root = path.join(outboxPath, "briefs");
    title = `Briefing ${text.replace(/\.md$/, "")}`;
  } else {
    throw fail(400, "Only journal and briefing files can be shown.");
  }
  const file = path.resolve(root, text);
  if (!file.startsWith(`${path.resolve(root)}${path.sep}`)) throw fail(400, "That is not inside the folder it belongs to.");
  try {
    return { title, markdown: await readFile(file, "utf8") };
  } catch (error) {
    if (error?.code === "ENOENT") throw fail(404, "No such file.");
    throw error;
  }
}

const stateBadge = { open: "badge-ok", expired: "badge-warn", archived: "badge-unknown", promoted: "badge-ok" };

function noteLife(note) {
  if (note.state === "open") return note.until ? `holds until ${note.until}` : "no end date";
  if (note.state === "expired") return `expired after ${note.until}`;
  if (note.state === "archived") return `archived${note.reason ? `: ${note.reason}` : ""}`;
  return `promoted to ${note.to} (${note.ref})`;
}

function noteActions(note) {
  const button = (act, label, title) => `<button type="button" class="kb-btn" data-act="${act}" data-id="${escapeHtml(note.id)}" title="${escapeHtml(title)}">${label}</button>`;
  if (note.state === "open") {
    return [
      button("extend", "Extend", "Hold it until a later day"),
      button("promote", "Promote", "Turn it into a decision, or into a skill idea"),
      button("archive", "Archive", "Put it away: it stops going out, and stays on record"),
    ].join(" ");
  }
  if (note.state === "expired") return [button("restore", "Restore", "Open it again, with a new end date or none"), button("archive", "Archive", "Put it away for good")].join(" ");
  return button("restore", "Restore", "Open it again");
}

const KNOWLEDGE_SCRIPT = `
    const status = document.getElementById("kb-status");
    function say(text, bad) { status.textContent = text; status.className = "meta kb-status" + (bad ? " kb-bad" : ""); }
    async function send(route, body) {
      let response;
      try {
        response = await fetch(route, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      } catch (error) {
        say("Not sent: " + error.message, true);
        return false;
      }
      let result = {};
      try { result = await response.json(); } catch {}
      if (!response.ok || !result.ok) { say("Not done: " + (result.reason || "HTTP " + response.status), true); return false; }
      location.reload();
      return true;
    }
    const promote = document.getElementById("kb-promote");
    let promoting = "";
    document.addEventListener("click", async (event) => {
      const button = event.target.closest("button[data-act]");
      if (!button) return;
      const id = button.getAttribute("data-id");
      const act = button.getAttribute("data-act");
      if (act === "archive") {
        const reason = window.prompt("Why is it put away? You can leave this empty.");
        if (reason === null) return;
        await send("/api/note-archive", { id, reason });
      } else if (act === "restore") {
        const until = window.prompt("Hold it until which day? YYYY-MM-DD, or leave empty for no end date.");
        if (until === null) return;
        await send("/api/note-restore", { id, until: until.trim() });
      } else if (act === "extend") {
        const until = window.prompt("Hold it until which day? YYYY-MM-DD.");
        if (until === null || !until.trim()) return;
        await send("/api/note-restore", { id, until: until.trim() });
      } else if (act === "promote") {
        promoting = id;
        promote.querySelector("form").reset();
        syncTarget();
        promote.showModal();
      } else if (act === "dismiss") {
        if (!window.confirm("Dismiss this? It is closed without making a skill. A proposal is moved aside, not deleted.")) return;
        await send("/api/dismiss", { id });
      }
    });
    function syncTarget() {
      const form = promote.querySelector("form");
      const decision = form.elements.to.value === "decision";
      form.querySelectorAll("[data-for=decision]").forEach((item) => { item.hidden = !decision; });
    }
    promote.querySelector("form").elements.to.addEventListener("change", syncTarget);
    document.getElementById("kb-promote-cancel").addEventListener("click", () => promote.close());
    promote.querySelector("form").addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = event.target;
      const body = { id: promoting, to: form.elements.to.value, title: form.elements.title.value.trim() };
      if (body.to === "decision") { body.topic = form.elements.topic.value; body.because = form.elements.because.value.trim(); }
      if (await send("/api/note-promote", body)) promote.close();
    });
    document.getElementById("kb-add").addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = event.target;
      const text = form.elements.text.value.trim();
      if (!text) { say("Write something first.", true); return; }
      await send("/api/note", { environment: form.elements.environment.value, text, until: form.elements.until.value });
    });
`;

export function renderKnowledgePage(data, { style, now = new Date() }) {
  const envOptions = (selected, blank) => `<option value=""${selected === "" ? " selected" : ""}>${blank}</option>${data.environments.map((name) => `<option value="${escapeHtml(name)}"${selected === name ? " selected" : ""}>${escapeHtml(name)}</option>`).join("")}`;
  const today = now.toISOString().slice(0, 10);
  const noteRows = data.notes.length
    ? data.notes.map((note) => `<tr class="kb-note" data-state="${escapeHtml(note.state)}">
        <td><code>${escapeHtml(note.id)}</code><div class="dim">${escapeHtml(String(note.at).slice(0, 10))}</div></td>
        <td>${note.environment ? `<span class="badge badge-unknown">${escapeHtml(note.environment)}</span>` : '<span class="dim">all</span>'}</td>
        <td><span class="badge ${stateBadge[note.state]}">${escapeHtml(note.state)}</span><div class="dim">${escapeHtml(noteLife(note))}</div></td>
        <td class="kb-text">${escapeHtml(note.text)}</td>
        <td class="kb-actions">${noteActions(note)}</td>
      </tr>`).join("")
    : `<tr><td colspan="5" class="dim">No ${data.query.state === "all" ? "" : `${escapeHtml(data.query.state)} `}notes${data.query.environment ? ` for ${escapeHtml(data.query.environment)}` : ""}.</td></tr>`;

  const flagRows = data.flags.length
    ? data.flags.map((flag) => `<tr>
        <td><span class="badge badge-unknown">${escapeHtml(flag.kind)}</span></td>
        <td><strong>${escapeHtml(flag.title)}</strong>${flag.environment ? ` <span class="badge badge-unknown">${escapeHtml(flag.environment)}</span>` : ""}<div class="kb-text dim">${escapeHtml(flag.detail)}</div></td>
        <td><span class="dim">${escapeHtml(flag.status)}</span></td>
        <td><button type="button" class="kb-btn" data-act="dismiss" data-id="${escapeHtml(flag.id)}" title="Close it without making a skill">Dismiss</button></td>
      </tr>`).join("")
    : '<tr><td colspan="4" class="dim">No open flags. A flag is raised when the harness lacks a check or a procedure: <code>memory flag</code>.</td></tr>';

  const proposalBlocks = data.proposals.length
    ? data.proposals.map((proposal) => `<details class="kb-proposal">
        <summary><strong>${escapeHtml(proposal.title)}</strong> <span class="dim">${escapeHtml(proposal.target || "no target")}</span>${/^Status: DRAFT/m.test(proposal.text) ? ' <span class="badge badge-warn" title="Placeholder steps: it is refused until it has real ones.">draft</span>' : ""}</summary>
        <pre class="report">${escapeHtml(proposal.text)}</pre>
        <p>To accept it, once you have read it: <code>node src/cli.mjs memory accept ${escapeHtml(proposal.id)}</code>. The page never writes a skill.</p>
        <button type="button" class="kb-btn" data-act="dismiss" data-id="${escapeHtml(proposal.id)}">Dismiss</button>
      </details>`).join("")
    : '<p class="dim">No proposals waiting. <code>memory curate</code> turns open flags into proposals.</p>';

  const skillRows = data.skills.length
    ? data.skills.map((skill) => `<tr><td><strong>${escapeHtml(skill.name)}</strong>${skill.protected ? ' <span class="badge badge-ok" title="memory accept never overwrites it">protected</span>' : ""}</td><td class="kb-text dim">${escapeHtml(skill.description)}</td></tr>`).join("")
    : '<tr><td colspan="2" class="dim">No skills found.</td></tr>';

  const runbookRows = data.runbooks.length
    ? data.runbooks.map((runbook) => `<tr>
        <td><strong>${escapeHtml(runbook.name)}</strong><div class="dim">${escapeHtml(runbook.source === "own" ? "yours" : "example")} · ${escapeHtml(runbook.shownAs || "?")}</div></td>
        <td>${escapeHtml(runbook.title)}<div><code>${escapeHtml(runbook.appliesTo)}</code></div>${runbook.problems.map((problem) => `<div class="kb-bad">${escapeHtml(problem)}</div>`).join("")}</td>
      </tr>`).join("")
    : '<tr><td colspan="2" class="dim">No runbooks.</td></tr>';

  const link = (kind, rel, label) => `<a href="/knowledge/file?kind=${kind}&amp;path=${encodeURIComponent(rel)}">${escapeHtml(label)}</a>`;
  const journalRows = data.journal.length
    ? data.journal.map((day) => `<li><strong>${escapeHtml(day.day)}</strong> ${day.hasAll ? link("journal", `${day.day}/brief.md`, "all environments") : ""}${day.environments.map((name) => ` · ${link("journal", `${day.day}/${name}/brief.md`, name)}`).join("")}${day.briefs?.length ? ` · <span class="dim">automatic briefings:</span> ${day.briefs.map((name) => link("journal", `${day.day}/briefs/${name}`, clockOfName(name))).join(", ")}` : ""}</li>`).join("")
    : '<li class="dim">No journal yet. <code>node src/cli.mjs journal</code> writes today\'s.</li>';
  const briefRows = data.briefs.length
    ? data.briefs.map((name) => `<li>${link("briefs", name, name.replace(/\.md$/, ""))}</li>`).join("")
    : '<li class="dim">No briefings kept yet.</li>';

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>kafka-sre knowledge</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>${style}
    main > .kb-status { grid-column: 1 / -1; margin: 0; min-height: 1.2rem; }
    .kb-bad { color: var(--bad, #c0392b); font-size: .85rem; }
    .kb-text { white-space: pre-wrap; max-width: 60ch; }
    .kb-actions { white-space: nowrap; }
    .kb-btn { font-size: .75rem; padding: .15rem .6rem; border-radius: 7px; cursor: pointer; }
    .kb-form { display: flex; flex-wrap: wrap; gap: .5rem; align-items: flex-start; margin: .4rem 0 1rem; }
    .kb-form textarea { flex: 1 1 24rem; min-height: 3.2rem; font: inherit; }
    .kb-filter { display: flex; flex-wrap: wrap; gap: .5rem; align-items: center; margin: .4rem 0; }
    .kb-proposal { margin: .5rem 0; padding: .5rem .8rem; border: 1px solid var(--border); border-radius: 10px; }
    .kb-dialog { border: 1px solid var(--border); border-radius: 14px; padding: 1.1rem 1.25rem; width: min(520px, calc(100vw - 2rem)); background: var(--surface); color: var(--text); }
    .kb-dialog label { display: block; margin: .5rem 0 .15rem; font-size: .85rem; }
    .kb-dialog input, .kb-dialog select, .kb-dialog textarea { width: 100%; font: inherit; }
    ul.kb-list { padding-left: 1.1rem; }
  </style>
</head>
<body>
  <header class="top"><h1>Knowledge <span class="badge badge-unknown" title="Still being tried out. It is on because config/dashboard.json turns it on.">beta</span></h1><a class="meta" href="/">back to the dashboard</a><p class="disclaimer">Read every answer before you act on it.</p></header>
  <main>
  <p id="kb-status" class="meta kb-status" role="status"></p>

  <section class="wide">
    <h2>Notes</h2>
    <p class="meta">${NOTE_STATES.map((name) => `${escapeHtml(name)} ${data.counts[name]}`).join(" · ")}. Only open notes go out with a bundle or into a brief.</p>
    <form id="kb-add" class="kb-form">
      <select name="environment" aria-label="Environment">${envOptions("", "all environments")}</select>
      <textarea name="text" maxlength="2000" rows="2" aria-label="Note" placeholder="What should whoever picks this up know?"></textarea>
      <label>holds until <input type="date" name="until" min="${escapeHtml(today)}"></label>
      <button type="submit" class="primary">Add note</button>
    </form>
    <form method="get" action="/knowledge" class="kb-filter">
      <label>Show <select name="state" aria-label="State">${["open", ...NOTE_STATES.filter((name) => name !== "open"), "all"].map((name) => `<option value="${name}"${data.query.state === name ? " selected" : ""}>${name}</option>`).join("")}</select></label>
      <label>for <select name="environment" aria-label="Environment">${envOptions(data.query.environment, "all environments")}</select></label>
      <button type="submit">Show</button>
    </form>
    <table>
      <thead><tr><th>Id</th><th>For</th><th>State</th><th>Note</th><th></th></tr></thead>
      <tbody>${noteRows}</tbody>
    </table>
    ${data.notesHidden ? `<p class="meta">${data.notesHidden} more not shown. Narrow the filter, or use <code>node src/cli.mjs memory notes</code>.</p>` : ""}
  </section>

  <section class="wide">
    <h2>Flags and proposals</h2>
    <table><thead><tr><th>Kind</th><th>Flag</th><th>Status</th><th></th></tr></thead><tbody>${flagRows}</tbody></table>
    <h3>Proposals</h3>
    ${proposalBlocks}
  </section>

  <section class="wide">
    <h2>Skills</h2>
    <table><thead><tr><th>Skill</th><th>When to use it</th></tr></thead><tbody>${skillRows}</tbody></table>
  </section>

  <section class="wide">
    <h2>Runbooks</h2>
    <table><thead><tr><th>Runbook</th><th>For</th></tr></thead><tbody>${runbookRows}</tbody></table>
  </section>

  <section class="wide">
    <h2>Journal and briefings</h2>
    <h3>Journal, by day</h3>
    <ul class="kb-list">${journalRows}</ul>
    <h3>Briefings kept</h3>
    <ul class="kb-list">${briefRows}</ul>
  </section>
  </main>

  <dialog id="kb-promote" class="kb-dialog">
    <form method="dialog">
      <h3>Promote this note</h3>
      <label for="kb-to">Into</label>
      <select id="kb-to" name="to"><option value="decision">a decision</option><option value="skill">a skill idea (a flag, curated into a skill later)</option></select>
      <label for="kb-title">Title <span class="dim">(optional: its first sentence)</span></label>
      <input id="kb-title" name="title" maxlength="200">
      <label data-for="decision" for="kb-topic">Topic</label>
      <select data-for="decision" id="kb-topic" name="topic"><option value="infra">infra</option><option value="architecture">architecture</option></select>
      <label data-for="decision" for="kb-because">Because</label>
      <textarea data-for="decision" id="kb-because" name="because" rows="3" maxlength="2000" placeholder="Why this is a decision"></textarea>
      <p class="meta">The note is marked as promoted and stops going out; what it became carries it.</p>
      <div class="note-actions"><button type="button" id="kb-promote-cancel">Cancel</button> <button type="submit" class="primary">Promote</button></div>
    </form>
  </dialog>
  <script>${KNOWLEDGE_SCRIPT}</script>
</body>
</html>`;
}
