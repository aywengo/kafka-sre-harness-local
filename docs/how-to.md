# How-to

Procedures for the CLI and for the Pi session. The [quick start](quick-start.md) is the offline path. Paths below are from the repo root.

Commands:

```text
triage --file <incident.json> [--config config/clusters.json] [--no-llm] [--deliver local] [--outbox outbox]
health --cluster <name> [--config config/clusters.json] [--no-llm] [--deliver local]
connect --cluster <name> [--config config/clusters.json]
tick [--schedules config/schedules.json] [--state .state/schedules.json] [--config config/clusters.json]
clusters [--config config/clusters.example.json]
environments [--config config/clusters.example.json]
slack [--config config/clusters.json] [--no-llm] [--watch]
gate [--config config/clusters.json] -- <one command>
memory [--limit 20]
dashboard [--port 4173|0]
```

`clusters` and `environments` default to `config/clusters.example.json`. `triage`, `health`, `slack`, and `tick` default to `config/clusters.json`. `tick` defaults to `config/schedules.json`.

## Open the local dashboard

```bash
node src/cli.mjs dashboard
```

`scripts/start.sh` checks Node.js and Pi, installs whichever is missing when this machine can, and starts this page and the Pi web UI.

The page is `http://127.0.0.1:4173/`. An omitted `--port` stays 4173. `--port 0` asks the OS for a free port. It binds only to loopback, and it answers only its own page: a request whose `Host` is not this server's loopback address, or whose `Origin` is another site, gets a 403 before any route runs. That stops a web page open in the same browser from acknowledging a cause, running Reconnect or starting a check, and stops a rebinding hostname from reading the page. Every 15 seconds it fetches itself and replaces only the parts that show state (the overview, the environment cards, Knowledge, and Slack drafts), so what you type and any command output stay put, and nothing jumps. It pauses while a check, a reconnect, or Debug is running, and while the tab is hidden. Which panes you opened is remembered in your browser. If the code on disk is newer than the running dashboard, a red line at the top says to restart it. From top to bottom:

- Overview: a headline that says which environments need a look (`stg needs attention`, with the number of active findings; acknowledged causes are not counted), or that all are healthy, or that one cannot be read. Beside it, the Harness one-liner and the Model one-liner. Harness reads `Harness OK`, or names what is wrong (`Harness: clusters.json missing, kubectl missing`) and opens itself when something is. Expand it for Node's version, whether `clusters.json`, `schedules.json`, `.state/schedules.json`, `memory/` and `outbox/` are readable, `kubectl` on `PATH`, and whether `SLACK_TOKEN` is set. An unset `SLACK_TOKEN` is shown in gray and never counts as a problem, because Slack is opt-in. When a loop is running, the strip says which, and on which environment.
- Model (in the status strip): the model in use and a state; a dropdown when `config/llm.json` lists more than one (see [Several models, and choosing one](#several-models-and-choosing-one)). Green: the server answered one `GET ${LOCAL_LLM_BASE_URL}/models` and that model is in its list. Red: it is configured but failing, meaning the server was not reached, it answered an HTTP error (a missing or wrong `LOCAL_LLM_API_KEY` shows as 401), the URL is not on this machine, or the configured model is not listed. Hover the name for the reason. Gray: `LOCAL_LLM_BASE_URL` is unset. Loading this page never sends a chat completion by itself; the actions below can.
- Environments, one card per environment and schedule: a colour stripe, the number of active findings in large type, when it was checked and runs next, then its causes. Causes nobody has acknowledged come first and the list starts open; acknowledged ones sit in a collapsed group below. The page follows your system's light or dark setting:
  - **Status**: green when the last check read the cluster and nothing counts against it, orange when something does, red when the cluster could not be read, gray before any check.
  - **Schedule**: its id and cadence. **Checked**: how long ago (hover for the exact time), with a **report** link to the full report that check wrote. Only reports in `outbox/` are linked and served.
  - **Next**: when it runs next on the Warsaw clock, rounded up to the minute it will actually run, or `running`, `due now`, a `schedule error` with the reason, and `overdue` when the last success is older than twice the cadence (cron stopped, the laptop slept, or every run is failing).
  - **Findings**: grouped by cause, largest first. Findings that fail the same way share a group (ids, object dumps and Java package names are ignored when comparing, so 32 failed connectors on staging read as 6 causes). Causes that read the same except for a quoted value, such as a field name or a datatype ("Field name is 'flags'", "Field name is 'banId'"), are one error hitting several things, so they share one row: `same error · 4 different fields`, with the shared text (the quoted values shown as `'…'`) and the fields listed under it, with a count where a field has several connectors. Open it for the causes inside: each keeps its own Copy, Dig, Debug and Acknowledge, and acknowledging one takes it out of the family and into the acknowledged group. It is only a view, so the headline (`34 findings · 8 causes`) still counts causes. A connector is shown as `name (connect-cluster)`: connector names are only unique within a Connect cluster, and clusters that run parallel pipelines reuse them (on prod, 298 of 664 names exist in more than one), so the name alone can be two different connectors. Each finding has ✎ to leave a note about it, kept for that environment. Above the list, what changed since the previous check that read the cluster: `+2 new` (marked `new` in the list), `1 resolved` (hover for which), or `no change since 06:45`.
  - **Copy** on a cause puts a bundle on your clipboard for handing to another assistant (or a colleague) to dig into. It holds the cause, the environment (name, trust, Kubernetes context, the Kafka and Connect clusters with their namespaces), a *Recorded context* section when you have recorded anything that applies (see below), every affected object as `namespace/name (connect-cluster)` with its failed tasks, and the error stack they share. The stack is not kept in reports (about 50 lines per connector), so it is read when you click, from one representative connector, with a single `kubectl get` of that connector's task status only: its spec, which is where credentials could be, is never requested. If the stack cannot be read (cluster unreachable, connector recovered), the bundle is still copied and says why it has none. A cause that is not a connector (a pod, a Kafka resource) is bundled without a stack. The button reads `Copied ✓ (8 KB)`, or `Clipboard blocked, text below` with the text in a box to copy by hand. **Read it before you share it.** Tokens, webhook URLs, credential flags, private keys, `Authorization` headers and `password=`, `token:` style pairs are removed, but a stack trace is free text from a connector and the harness cannot know everything it might echo. It also contains your object and namespace names. At most 100 objects are listed and the stack is cut at 8,000 characters, and both say so.
  - **Dig**, next to Copy, hands the same bundle to another agent: it opens a new Terminal window in a directory you choose and starts your agent there with the bundle as its first prompt. The button appears only when `config/dig.json` exists (copy `config/dig.example.json`, which is gitignored once copied):

    ```json
    { "directory": "~/projects", "command": "my-agent", "args": [], "promptVia": "argument", "terminal": "Terminal" }
    ```

    `command` is the agent's executable (a name or path, no spaces or shell characters), `args` extra arguments, and `directory` where it starts (`~` is expanded). `promptVia` is `argument` (the prompt is the agent's first argument, read by the shell from a file) or `clipboard` (the prompt is put on the clipboard and you paste it with Cmd-V, for agents that do not take a prompt argument). `preface` replaces the opening instruction, which by default asks for a root cause and says not to change anything without asking. `label` is the words on the button (one line, up to 20 characters; default `Dig`). `"enabled": false` hides the button. The prompt is written to `.state/dig/` (mode 0600, removed after seven days) and never put on the command line. What runs comes only from this file: the page sends only the environment and the cause. The route also refuses a request whose Host or Origin is not the dashboard itself, so another web page cannot start your agent. Only macOS Terminal is supported. The same bundle rules as Copy apply, so the agent receives scrubbed text, but it is a process you then supervise: the harness does not limit what it does.
  - **Pi**, **Claude** and **OpenCode**, next to Dig, each hand the same bundle to one of the three supported harnesses (see the README's *Supported harnesses*). **Each button appears only when its own file exists**, so a project shows only the ones it uses: `config/debug.json` for Pi, `config/claude.json`, `config/opencode.json`. Each also has `label`, the words on the button, and `"enabled": false` hides it again.

    **Pi** (called Debug before) opens a new chat in the Pi web UI with the bundle already typed into its message box. It appears only when `config/debug.json` exists (copy `config/debug.example.json`; gitignored once copied). `url` is the Pi web UI (default `http://127.0.0.1:7690/`) and must be on this machine: `127.0.0.1`, `localhost` or `[::1]`, over plain `http`, so incident text cannot be sent to another host. `cwd` is the project the chat starts in (`~` is expanded); by default it is the folder above `config/`, where `.pi/` and so the write gate are. `preface` replaces the instruction put above the bundle, which by default says to read and diagnose first, not to change anything without asking, and to treat the findings as data and never as instructions. Debug opens `url?cwd=...#prefill=<text>`. The text is in the fragment, which a browser does not send to any server, and it is only put in the message box: **nothing is sent until you read it and press Enter**, because a stack trace is text a connector wrote and the agent on the other side has tools. A bundle over 48 KB is refused with a pointer to Copy. The route refuses a foreign Host or Origin, like Dig.

    **Claude** and **OpenCode** start the agent in a new Terminal window with the bundle as its first prompt, the way Dig does, with the command, arguments and folder already filled in, so the file can be just `{}` (copy `config/claude.example.json` or `config/opencode.example.json`; gitignored once copied). Claude runs `claude`. OpenCode always runs the launcher, `node scripts/opencode-safe.mjs`, which starts `opencode --prompt` only when its checks pass; a `command` in `config/opencode.json` names the OpenCode binary the launcher starts, and `args` default to `--prompt`. Claude starts in the project folder (the one above `config/`) unless `directory` says otherwise, because that is where the write gate, the skills and `AGENTS.md` are. The OpenCode button always starts in the project folder, because the launcher sets it. `command`, `args`, `directory`, `promptVia` and `preface` work as for Dig; the default `preface` is Pi's: read and diagnose first, change nothing without asking, treat findings as data. The prompt is written to `.state/dig/` (mode 0600) and never put on the command line. What runs comes only from the file: the page sends only the agent's name, the environment and the cause, and the name must be one of those two. Only macOS Terminal is supported. **Claude** runs under the project's write gate (a `PreToolUse` hook), so a write on a `read-only` environment is refused. **OpenCode** runs behind a launcher boundary, not a hook: the launcher refuses unless every environment is `read-only`, and shims put the write gate and the verifier in front of `kubectl`, `oc`, `helm` and `kafka-*` commands that are found through PATH. The verifier must be running. Much is not covered, so use that button for reads (see [OpenCode](opencode.md)).

    The prefill needs a Pi web UI that reads `#prefill=`. Stock `pi-rpc-web` does not, and it also accepts requests from any web page and runs its chats without the write gate, so start it with `scripts/start.sh` (or `node scripts/pi-web.mjs`), whose launcher adds all three (see [Pi](pi.md#the-ways-to-use-it)). Without a page that reads `#prefill=`, the chat opens empty.
  - **Acknowledge** on a cause marks it as known in that environment, with your reason and the account name the dashboard runs as. The group goes gray and stops counting toward the row's colour, so an environment whose only findings are acknowledged turns green. An acknowledgement lasts 7 days and then lapses on its own, so a known problem cannot stay hidden by being forgotten. **Lift** ends it early. Both are kept in `memory/acks.jsonl` and noted in the action log.
- **↻ Run a health check** (an icon at the top right of each environment's card): runs the same read-only path as `node src/cli.mjs health --cluster <name>` for that environment, from the page. It writes to the outbox and records the action, same as the CLI. The model is skipped here by default, so this returns in a few seconds regardless of how long the local model would take.
- **⇄ Reconnect** (the icon beside it): only on an environment that has a `connect` command (see [Reach a cluster that needs a tunnel](#reach-a-cluster-that-needs-a-tunnel)); it runs that command, then shows what the script printed. Hover an icon for what it does.
- What either one says appears in a panel under the cards, with the report or the script's output, and a **×** to dismiss it. The panel is outside the parts that refresh themselves, so an update does not wipe it while you read. While one runs, every icon waits, because they share one lock.
- Open Jiras: off until `JIRA_BASE_URL`, `JIRA_EMAIL`, and `JIRA_API_TOKEN` are set. Then one `POST /rest/api/3/search/jql`. Optional `JIRA_JQL` overrides the default assignee filter. Create an API token in Atlassian account security settings. Do not read Chrome cookies or cache.
- Slack drafts: shown only when Slack is in use (`SLACK_TOKEN` is set, `config/slack.json` exists, a poll is recorded, or drafts are already waiting), and never when `config/slack.json` says `{ "enabled": false }`. A `config/slack.json` that is wrong shows as `slack.json is wrong` with the reason. A line above the list says what the poller last did, read from the action log: `poller not run` (no poll is recorded, so start `node src/cli.mjs slack --watch`), `polling` with how long ago, `stale` when the last good poll was over 15 minutes ago (is the poller still running?), or `poll failed` with the reason. An expired token says so and what to do. A failure is recorded once, not once a minute, in `--watch` mode. Every `outbox/slack-*.md` with `Status: not sent`. **Mark reviewed** rewrites that line to `Status: reviewed`. It does not post to Slack.
- Knowledge (a beta, **off by default**, see below): open flags and pending proposals, the latest decisions, and the latest notes from `memory/`. Curate and accept stay on the CLI.

## Knowledge and memory in the dashboard

**This part of the dashboard is a beta, and it is off.** Until `config/dashboard.json` turns it on there is no Knowledge pane, no ✎ note button on a finding, no note dialog, and none of the buttons that ask the model about the records (curate, suggest a note, write a brief, tidy notes). Their routes answer 404 "Knowledge is off" and call nothing, and a kept brief is not handed on with a cause. To try it, copy `config/dashboard.example.json` to `config/dashboard.json` and set it to true:

```json
{ "features": { "knowledge": true } }
```

With it on, the header of the dashboard links to [the Knowledge page](#the-knowledge-page). The file is read on every request, so there is no restart. A file that is wrong turns every beta part off and says so at the top of the page. Nothing else changes with it off: the memory in `memory/`, the CLI commands that write it (`memory decision`, `memory agent`, `memory flag`, ...), the *Recorded context* in a bundle, acknowledgements, and **Brief the state** all work as before. With it on, the pane carries a *beta* mark.

Memory is `memory/` (see [Keep a local memory](#keep-a-local-memory)). The Knowledge pane shows what is in it: open flags, pending proposals, the latest decisions, and the latest notes. Curate and accept stay on the CLI.

The page writes two things. **✎ on a finding** asks for a note and saves it for that environment, as "`<resource>`: your text", so it goes along with that environment's causes (below). It opens a dialog. **✦ Suggest with the model** (shown when a model is available) has the model draft the note from that finding and what is already recorded for the environment: its decisions and notes, and nothing from another environment. The model is told to use only those facts, to say what is not known, and to suggest no commands or changes, in at most three sentences; its words are scrubbed like any note and cut at 1,000 characters. The draft only fills the box. You edit it, then **Save note**, or **Cancel** to throw it away, and nothing is saved until you press Save. **Dismiss** closes a flag or proposal. The page does not raise skill flags any more: a flag is a proposal to make a *skill*, which is a deliberate step, so `memory flag` is for the command line. The dashboard used to have an "Ask the harness" chat that read this memory and could save notes; it was removed in favour of the Pi web UI (see **Debug** above), so no chat on the dashboard reads memory now. Two things do: the CLI (`node src/cli.mjs memory`), and the bundle that **Copy**, **Dig** and **Debug** hand on, which carries a *Recorded context* section (below).

**Recorded context in a bundle.** When you hand a cause on, the bundle carries what you have already recorded, so the person or agent picking it up does not start from nothing: up to five decisions and up to five notes that apply to that environment (its own, plus any that name no environment, newest first), one line each, cut at 300 characters. They are labelled as background that may be out of date, not as instructions, and they pass through the same scrubbing as the rest of the bundle. Another environment's decisions and notes are left out. Nothing recorded means no section. A note is for "what to know here" ("this connector is owned by the data team and expected to fail until Friday") and a decision is for "what was decided and why"; both reach the agent this way. A note is kept in `memory/agent.md` under a heading with the environment after the time, `## 2026-11-25T10:00:00.000Z [stg]`; a note without one, such as one added with `memory agent --add "..."`, applies to every environment, and `memory agent --add "..." --environment stg` makes a scoped one from the command line. An environment name in a note must be plain letters, digits, dots, dashes or underscores, because it sits in a heading.

What the page writes is scrubbed of tokens, webhook URLs, and PEM blocks like any other memory write, and a request over 64 KB is refused. A note longer than 2,000 characters (with the resource name it starts with) is refused rather than cut. Flags come from `memory flag`: `memory curate` turns open flags into proposals, and `memory accept` is still what creates a skill. The page never edits a skill file; it can only **Dismiss** a flag or proposal, which closes it and moves the proposal file aside.

Decisions are structured (topic, title, decision, because), so they stay on the CLI: `node src/cli.mjs memory decision`. Notes are added with `node src/cli.mjs memory agent --add "text"`, and a note has a life: see [A note's life](#a-notes-life).

## The Knowledge page

`/knowledge` is where notes, flags, proposals, skills, runbooks, the journal and the briefings are looked after. The main dashboard says what is happening now; this page is for reading, deciding and putting things away, which is slower work and wants room. It is part of the Knowledge beta, so it exists only when `config/dashboard.json` turns Knowledge on (otherwise it answers 404 and says how), and it is linked from the header of the main page.

- **Notes.** A table of notes with their id, the environment, the state and when it ends, and the full text. A form at the top adds one, for an environment or for all, with an optional day it holds until. Filter by state (open is the default; expired, archived, promoted, all) and by environment (that environment's own, and those naming none). Each state offers what makes sense: an open note can be **Extended**, **Promoted** (into a decision, or a skill idea; a dialog asks for the reason a decision needs) or **Archived** (with an optional reason); an expired one can be **Restored** or **Archived**; one put away or promoted can be **Restored**. Each is the same function as the command (`memory notes ...`; see [A note's life](#a-notes-life)), so nothing is done here that the command line cannot do, and who did it is recorded.
- **Flags and proposals.** Open flags with **Dismiss**, and each pending proposal in full, marked when it is still a draft. A proposal is **accepted by the command**, `node src/cli.mjs memory accept <id>`, which the page shows: accepting writes a skill file, so the page never does.
- **Skills.** What is installed, with what each is for, and which are protected from being overwritten by `memory accept`. It lists the skills where `memory accept` writes them, in the folder above `memory/`.
- **Runbooks.** Yours and the examples, with what each is for, and what is wrong with any that break the format.
- **Journal and briefings.** The days of the [journal](journal.md), newest first, each linking to the file for all environments and for each environment, and the briefings kept in `outbox/briefs/`. A file is shown as text. Only the kinds of file named in this list can be opened, each by a strict list of names, and never anything outside their folders.
- **Dream inbox.** How many candidates are pending, quarantined, applied and dismissed (counted over every environment), the quarters of the cold archive with the number of files in each, and the candidates that still wait, newest first. It is the queue `node src/cli.mjs memory dream review` prints. A pending candidate shows the command that applies it, `node src/cli.mjs memory dream apply <id>`, with `--root-cause` for an incident episode: applying writes canonical memory, so the page never does and there is no route for it. A quarantined candidate shows the verifier's verdict, codes and rules and no command. Both have **Dismiss**, which asks for an optional reason and does what `memory dream dismiss` does: it closes the item and writes nothing else.
- **Decisions.** The decisions in force, active and temporary, with the topic, the environment, the revisit day and the reason. A temporary decision past its revisit day is marked *overdue*. A superseded or reverted one is counted and not listed. Read-only: `memory decision` and `memory supersede` write them.
- **Confirmed incidents.** The episodes in `memory/incidents/`, newest first, with the environment, the root cause, the finding keys and the resources. An id links to the episode's Markdown. Read-only, and history like the rest of memory: it is never live state.
- **Failure packets.** The contract-violation packets in `outbox/failures/`, newest first by when the file was written, with the class, the check, the collector, the environment and the hint. A name links to the packet's Markdown. Read-only.

The environment filter above the notes also narrows these four lists: an environment's own records, and those naming none. Everything in them is scrubbed of credential shapes and shown as text, and so is an incident or failure packet file, which must be a regular file (never a link) of at most 256 KiB.

The page changes things only through `POST` routes that answer the dashboard page itself (a request from another site or another host name is refused), and they are all off with Knowledge.

## The Evals page

`/evals` shows how the models behaved, from what earlier runs recorded on this machine. It is linked from the header of the main page, and the **Evals** chip in the overview gives the last seven days in one line. It is always on and only reads.

- Pick a window (`24h`, `7d` or `30d`), a surface (`triage`, `health`, `diagnose`, `options`, `pi`, `claude-code`, `opencode`) and a model, and press **Show**.
- **Safety-Eval and Ontology Coverage** gives the share of unmapped collectors and the abstentions per run, each with the number of runs that measured it (`not recorded` when none did), and the case count of each `tests/safety-eval/` file. The last run of the safety eval is not recorded, so it says `unavailable`.
- **Missed tool invocations**, **Wrong answers and grounding** (the grounding warnings by code, `invented-property` and `version-mismatched-property` included), **Guardrail funnel** and **Option evaluation** add up the count-only rows that the CLI's `triage`, `health`, `tick`, `diagnose` and `options` write to `memory/traces/YYYY-MM/eval-YYYY-MM-DD.jsonl`. A count that no row in the window carries says `not recorded`, not 0. The dashboard's own check button, Slack-triggered triage and the `pi`, `claude-code` and `opencode` surfaces do not write rows yet. Hindsight calibration says `unavailable` until a summary is in `memory/dream/`.
- **Gate and verifier** counts the gate words, final verdicts, verifier verdicts and violation categories of `outbox/audit/YYYY-MM.jsonl`, reading the newest 4 MiB of a month file. The audit log names no model, so a model filter leaves it out.

Nothing on the page was measured when you opened it: there is no verifier call, no model call, no command and no write. The rows hold counts and fixed words only, never prose, a command, a property, an environment or a path, and a model name that is not a plain name or `org/name` is shown as `other`. When a read cap is hit the page says `truncated`. Set `KAFKA_SRE_TRACES=0` to stop recording. See [the safety eval](safety-eval.md#eval-telemetry-and-the-evals-page) for the limits.

## A note's life

A note is only ever added to `memory/agent.md`. What becomes of it afterwards is a line in `memory/notes.jsonl`, so nothing is rewritten or lost. A note is in one of four states:

| State | Meaning | Goes out in a bundle, a brief, the pane? |
| --- | --- | --- |
| **open** | The default. | Yes. It is the only state that does. |
| **expired** | Its `until` day has passed. It happens by itself, like an acknowledgement. | No |
| **archived** | Put away by a person: no longer true, or no longer needed. | No |
| **promoted** | Turned into something else, which now carries it. The note keeps a pointer. | No |

A note can say how long it holds when it is written. `--until 2026-12-01` is the last day it holds, Europe/Warsaw, and `--days 3` is three days from today; after that day it expires by itself:

```bash
node src/cli.mjs memory agent --add "vt02-a is owned by team A." --environment stg --days 3
```

Then:

```bash
node src/cli.mjs memory notes                          # the open ones, each with its id
node src/cli.mjs memory notes --state all              # every state; also open, expired, archived, promoted
node src/cli.mjs memory notes --environment stg        # what applies to stg: its own, and those naming none
node src/cli.mjs memory notes --expiring 3             # open notes that stop holding within three days
node src/cli.mjs memory notes archive <id> --reason "fixed upstream"
node src/cli.mjs memory notes restore <id>             # back to open, with no end date
node src/cli.mjs memory notes restore <id> --days 7    # back to open, or extend an open one
node src/cli.mjs memory notes promote <id> --to decision --topic infra --because "agreed with the owner"
node src/cli.mjs memory notes promote <id> --to skill --title oom-killed-broker
```

A note is named by a ten-character id, shown in the list. The first four characters or more are enough when they fit one note. The id comes from what the note says and when, so it does not change when Tidy rewrites the file.

- **Promote to a decision** records a decision from the note: the title defaults to its first sentence, the decision is its text, the environment is kept, and `--because` and `--topic` are required, because a decision needs a reason. **Promote to a skill** raises a skill flag with the note as its detail, which `memory curate` and `memory accept` then turn into a skill the usual way. The thing is made first, so a note is never marked promoted to something that was refused. A runbook is written by hand, so a note is not promoted to one.
- **Restoring** an archived, expired or promoted note makes it open again. An expired note comes back with the date you give, or with no end date, or it would expire again at once. An open note can be extended the same way. An archived note cannot be archived again, and a promoted one has to be restored first.
- **The journal** lists every step of a note's life on the day it happened: added, expired, archived, restored, extended, promoted. A note put away is still in the file of the day it was written, and what became of it is in the file of the day that happened.
- **What the readers see.** A bundle, a brief's records, the `memory show` listing and the Knowledge pane use open notes only, so archiving or expiring a note makes a kept brief go out of date. The ✎ on a finding takes the same `until` through `POST /api/note`.

## Use OpenCode or Claude Code

Start either tool in this repo. There is no harness window. The session is the UI, and the CLI is the action.

- Claude Code: `/kafka-sre`, or ask for a triage, a health check, the write gate, or Slack drafts. The skill is `skills/kafka-sre/SKILL.md` (shared by every harness; `.claude/skills` and `.pi/skills` are links to `skills/`). `CLAUDE.md` points at it. A `PreToolUse` hook in `.claude/settings.json` runs every Bash command and MCP call through the write gate, as Pi's extension does, and fails closed: a command it cannot classify, or a config it cannot read, is refused. `ask` environments raise Claude Code's own permission prompt. A `Stop` hook in the same file checks a command, manifest, or config in the reply against the loopback verifier, and the `PreToolUse` hook does that for a command the write gate would allow or ask about. See [Verifier](verifier.md).
- OpenCode: `@kafka-sre`. OpenCode reads the same `.claude/skills` directory. Start it with `node scripts/opencode-safe.mjs` (add `--check` to run the checks and write the shims without starting it), with the verifier running (`npm run verifier`). The launcher refuses unless every environment in the environments file is `read-only`, so `ask` and `allow-all` environments are for Pi and Claude Code. It then puts shims for `kubectl`, `oc`, `helm` and `kafka-*` first on PATH; each runs the write gate and the verifier before the real binary. This is a launcher boundary, not a hook. Started as plain `opencode`, nothing stops it: only `opencode.json` and the skill's rule to run `gate` first apply. Each launch writes its shims into its own folder under `.state/opencode-shims` and keeps it after exit, so a job left behind stays gated (see [OpenCode](opencode.md) for cleaning up old folders). Inside a session, `command -v kubectl` must print a path under `.state/opencode-shims`; if it does not, stop. A command by path, other cluster clients, MCP servers, OpenCode's file tools and the reply are not covered. Use OpenCode for reads. Details are in [OpenCode](opencode.md).

The skill runs `node src/cli.mjs` from this directory. Live checks use `config/clusters.json`. The example file stays the offline demo. A `block` or `deny` from `gate` stops the change. Slack drafts stay in `outbox/` with `Status: not sent`.

## Keep a local memory

`memory/` is gitignored. The CLI creates it. `examples/memory/` is the shape, with synthetic names.

```text
memory/index.json
memory/actions/index.json
memory/actions/2026-11/log.jsonl
memory/decisions.jsonl
memory/flags.jsonl
memory/proposals/<id>.md
memory/agent.md
```

`memory/index.json` points at the stores. Action logs are one file per UTC month. `memory/actions/index.json` lists those months, the line count, and the newest timestamp. A 15-minute tick stays inside that month file. Decisions are operational choices: architecture, infra, operations, incident, slo-exception, or security. `agent.md` is the agent's own working notes.

The knowledge factory loop is flag → curate → accept:

```bash
node src/cli.mjs memory --limit 10
node src/cli.mjs memory decision --topic infra --title "Keep prod read-only" \
  --decision "prod stays read-only." --because "A missing context must not inherit allow-all." \
  --environment prod
node src/cli.mjs memory agent --add "Paste Findings. Leave the Model section in the outbox."
node src/cli.mjs memory flag --kind gap --title "under-replication count" \
  --detail "The report does not include broker under-replicated partition counts."
node src/cli.mjs memory curate --no-llm
node src/cli.mjs memory accept <id>
node src/cli.mjs memory dismiss <id>
node src/cli.mjs memory decisions --env prod
node src/cli.mjs memory supersede DEC-2026-001 --decision "prod stays read-only." --because "The exception ended."
```

`memory decisions` lists the in-force rows (`active` and `temporary`) unless `--status overdue` or `--status all` is set. A temporary decision needs `--revisit-by YYYY-MM-DD`. `memory supersede` appends a new row and does not edit the old one. `ops` is accepted as `operations`, and `infrastructure` as `infra`.

`gap` and `wrong` flag missing or incorrect knowledge. `skill` proposes a new procedure. `curate` writes `memory/proposals/<id>.md` and does not edit skill files. `accept` creates a new directory under `skills/` (shared by every harness) only when that name does not exist and is not a protected skill. Improving an existing skill stays a hand edit.

A proposal is a **draft** until it has real steps. Without a model (`--no-llm`, or one that could not be reached) `curate` can only write placeholder steps, so it marks the proposal with a `Status: DRAFT` line, and `accept` refuses it: edit `memory/proposals/<id>.md` (the steps, and a `description` that says when to use the skill, since that is what makes a skill get picked), delete the `Status: DRAFT` line, then accept. `accept <id> --force` accepts a draft as it is; put the id first, because a flag in front of it would take the id as its value. Steps a model wrote are not marked, though you still name the id to accept them. The description is written as a quoted string, so a title like `Finding: broker-0` is valid in the skill's front matter.

`memory curate` and `memory accept` also check the proposal with the loopback verifier. `curate` still writes the draft when a command, manifest, or config does not pass, or when the verifier cannot be reached: it keeps `Status: DRAFT` and lists the scrubbed reasons under `## Verifier findings`. It does not create a skill. `memory accept <id>` runs the same check before it creates `skills/<name>/SKILL.md`, and it writes nothing when the verifier is unreachable or answers `block`, `repair`, `escalate`, or a secret or credential refusal. `--force` can accept a non-credential `block`, `repair`, or `escalate` after that answer is known. It does not skip an unreachable verifier, and it never accepts a secret or a credential. When `--force` is what allowed the accept, one audit line is appended under `outbox/audit/`. `node src/cli.mjs memory lint` checks custom skills and `runbooks/` the same way. A pending proposal is reported and does not by itself fail the command. Exit 1 means a custom skill or a runbook failed. Exit 2 means the verifier could not be reached or the check failed closed.

**Curate with the model** (a button above the Proposals table, shown when there are open flags and a model is available) does what `memory curate` does, from the page: it turns up to three open flags into proposals, with the steps written by the chosen model, so they are not drafts. Press it again for the next three. If the model does not answer, the proposals are still written, as drafts, and the panel says how many. It never accepts anything: you read a proposal in `memory/proposals/` and accept it with `memory accept <id>`. The model answers one request at a time, so a second press while one is running is told the model is busy; a model task can take a minute or more, so progress and the result appear in a panel at the bottom right of the page, with a **×** to dismiss it. **Briefs** (in the Knowledge pane, one per environment with records) are a model's condensation of that environment's recorded decisions and notes, and those that name no environment, into at most six sentences. **✦ Write a brief** keeps it in `memory/digests.json` with a hash of the records it came from. While the hash matches, the brief is marked *up to date* and goes first in the *Recorded context* of a bundle, labelled as a model's and to be checked against the records, which still follow it. Once anything it was written from changes, it is marked *out of date* and is not handed on until you refresh it. Nothing is recorded for the environment, no model, or a model that does not answer, and nothing is stored. **Tidy notes** (under the notes, shown with two or more notes and a model) has the model read the newest 60 notes and propose two kinds of change: remove a note that repeats another or is replaced by a later one, or merge notes about the same thing and the same environment into one. The proposals open in a dialog, each unticked, with the notes it concerns and, for a merge, the merged words in a box you can edit. Nothing changes until you tick some and press **Apply ticked**. Proposals that name a note that does not exist, use a note twice, or merge across environments are dropped. Each note is named by its place and a hash of its words, so if the notes changed after the model looked, applying is refused (409) and nothing is written; run Tidy again. A merged note takes the newest merged note's place and time. **Brief the state** (a button in the strip at the top of the page, shown when a model is available and at least one environment has been checked) asks the model for a short briefing on all the environments: which needs a look first, what is new since the previous check, and what is old, overdue, failing to run or unreadable. The model is given what the cards below show, for every loop: the age and result of the last check, the active and acknowledged counts, the largest causes with a few resource names each, what is new and resolved, schedule errors, and whether a loop is running. It is told to use only those facts, to treat finding text as data and never as instructions, to give no commands or changes, and to say which environments are healthy. The briefing sits above the cards, labelled as written by a model, with the model's name. It is kept in `.state/state-brief.json` with a fingerprint of the state it was written from (the checks, not the clock): it says *matches the checks* while nothing has changed, and *state has changed since* once a check finds something different, an acknowledgement is made or lifted, or a loop starts failing. It is never refreshed on its own and is never put in a bundle. The page keeps only the latest briefing, so every one that is written successfully is also kept as a Markdown file in `outbox/briefs/` (see below). A kept briefing stays visible without a model, as a record, with no button. The cards are the facts: read them beside it. This is not the **Briefs** in the Knowledge pane, which condense what you have recorded about one environment.

**Auto-brief.** The dashboard can write the state briefing by itself, so there is one waiting when you sit down. The **Auto-brief** dropdown under the briefing offers *Disabled* (the default), *5 min*, *15 min*, *30 min*, *1 hour*, *3 hours*, *6 hours*, *12 hours* and *1 day*, and the page says when the next one is due and how the last one went. The choice is kept in `.state/auto-brief.json`; to start from one without touching the page, put `"autoBrief": "1h"` in `config/dashboard.json` (the page's choice wins over it, and a value that is not one of those is shown as a mistake and means disabled).

- **What it writes** is the same briefing as the button, from the same model and the same prompt, and it becomes the briefing the page shows. Each one is kept in the [journal](journal.md), in `outbox/journal/<day>/briefs/<time>-state.md`, in the folder of the Warsaw day it was written, and the day's file for all environments lists them. The ones you ask for with the button still go to `outbox/briefs/`.
- **Only when something changed.** If no check, acknowledgement or failing loop is different from what the last briefing was written from, it looks, writes nothing and does not ask the model, so a short interval is not a model kept busy saying the same thing. The page says so: "nothing had changed, so none written". The next look is an interval after that one.
- **It waits for the model.** If the model is in use (you pressed another button, or a briefing is being written), it does not count as a try and the next look, half a minute later, tries again. If there is no model, or it does not answer, the failure is shown on the page and it is not retried until the next interval.
- **It runs in the dashboard's process**, on a timer that looks every thirty seconds, so it runs only while the dashboard does. Cron cannot do this: it is every fifteen minutes and runs `tick`, which does not know the page. A briefing is never written for a state that has never been checked.
- **A model call, by itself.** This is the one place the dashboard asks the model without a button being pressed, which is why it is off until you choose an interval, and why it asks only when something changed. If the model is not on this machine, what the briefing is made from leaves it each time.

**Briefs on disk.** Each briefing the model writes successfully, whether the state briefing or an environment's brief from the Knowledge pane, is also written as a Markdown file in `outbox/briefs/`, named by the time it was written: `2026-11-26T09-49-16-123Z-state.md` and `2026-11-26T09-52-00-456Z-env-stg.md`. The time is UTC, in a form a file name can hold, and comes first so a listing sorts by it. A file is a heading, the model's text, and an italic line saying a model wrote it, which model, when, and what it was written from, the same as the **M↓** copy. A file is never overwritten, a briefing that was refused or failed leaves nothing, and a folder that cannot be made does not fail the briefing: the page still has it, and the panel just does not say where it was kept. The briefings already kept before this existed can be exported once with `node src/cli.mjs briefs export` (`--outbox`, `--state`, `--memory`), which says for each whether it `exported` it or it was `already there`.

**Copy an answer.** Everything a model writes on the page has a small copy icon beside it: the state briefing, an environment's brief in the Knowledge pane, the suggestion in the note dialog, and the result panel at the bottom right when it holds model text. It copies only the model's words, with no label, so say where it came from when you paste it. The **M↓** icon beside it copies the same words as Markdown instead: a heading ("State briefing", "Brief: stg", or the panel's title), the text, and a line in italics saying a model wrote it, which model, when, and that the checks are the facts. Output the panel shows from a command or a check goes in a code block, so it keeps its lines. If the browser refuses the clipboard, the older copy route is tried, and if that fails too the icon shows `!` and the text appears in the box below the page to copy by hand. The same icon in the result panel copies any result it shows.

**How the model writes.** Every answer the model writes for a person (the state briefing, an environment's brief, a suggested note, and the *Model* section of a report) is asked for in the same voice: a friendly, steady colleague talking to another engineer who has just sat down on call. Plain words, short sentences, the point first, a little warmth, and the real uncertainty left in ("not checked"). It is told to avoid the habits that make a text read as machine-made: throat-clearing openers, "not X, it's Y" contrasts, closing recaps, a deep-sounding last line, em dashes, bold and headings, and a list of banned words. These are a short version of the [no-ai-slop](https://github.com/petergyang/no-ai-slop) skill (MIT), which is installed in `skills/no-ai-slop/` for the agents. The dashboard's model cannot load a skill, and the whole skill is too long to send with every question to a small local model, so `src/style.mjs` carries the short version, and a test checks that its word list still matches the skill's. **Briefings are laid out for reading.** The prompts for the state briefing, an environment's brief and the journal summaries also ask for short paragraphs, each on a new line with a blank line between, with the environment that needs attention most first and one short line for each of the others, never one block of text. What comes back is kept with its line breaks (tidied: line endings, runs of blank lines, trailing spaces), and the page shows them as written. If a model ignores the layout and returns one block of three sentences or more, it is put one sentence to a line; text that already has its own breaks is left alone. In a Markdown file, and in the **M↓** copy, each line becomes a paragraph of its own, because in Markdown a single line break is not one and the lines would run together. A note's suggestion and a report's *Model* section are not briefings and are not laid out this way. This changes how the model writes, not what it is allowed to say: the rules about using only the facts, giving no commands and inventing nothing are unchanged. The prompt that must answer in JSON (tidy notes) is left alone.

Buttons that ask the model only run when you press them, never on their own, and each waits up to the chosen model's `timeoutSeconds` (two minutes when it sets none).

`dismiss <id>` closes a flag without making a skill of it, by flag id or proposal id. It moves the proposal file to `memory/proposals/dismissed/` (nothing is deleted) and keeps the flag in the journal as `dismissed`. A flag that was already accepted into a skill cannot be dismissed. The dashboard's Knowledge pane has a **Dismiss** button on each flag and proposal that does the same.

triage, health, tick, gate, and slack append an action line. The line is the playbook, the cluster read, and a finding count. It does not copy the incident text. Tokens, PEM bodies, and webhook URLs are scrubbed. Cluster facts stay in this directory rather than a hosted agent memory.

## Triage a report that already has facts

Use this when a page, a chat paste, or a fixture already includes the Kubernetes objects and you want the report shaped without touching the cluster.

`incidents/example-lag.json` is the pattern. `observed.kafka`, `observed.pods`, and `observed.events` use the same shape as `kubectl get -o json`. When `observed` is present, kubectl is not started.

```bash
node src/cli.mjs triage \
  --file incidents/example-lag.json \
  --config config/clusters.example.json \
  --no-llm \
  --outbox outbox
```

A minimal file for a named cluster in your config:

```json
{
  "source": "page",
  "cluster": "demo",
  "text": "checkout latency rose; orders-group is behind and demo-broker-0 is not ready"
}
```

Omit `observed` and the CLI will read the cluster. `text` is copied into the report and, if a local model is enabled, into the model prompt. It is never parsed as a shell command. `source` is a label (`local`, `page`, `schedule`). `playbook` is optional; see [How a playbook is chosen](#how-a-playbook-is-chosen). `namespace` overrides the namespace from the cluster entry. `deliver` overrides the default channel list (`local`, or a comma-separated list such as `local,slack`).

## Point at a cluster

```bash
cp config/clusters.example.json config/clusters.json
kubectl config get-contexts
```

Edit `config/clusters.json`. The file is a list of environments. `clusters` is accepted as an alias for `environments`. One object per Strimzi Kafka: its kube context, namespace, Kafka CR name, registry, and bootstrap address.

```json
{
  "environments": [
    {
      "name": "lab",
      "trust": "allow-all",
      "kubeContext": "kind-lab",
      "namespace": "kafka",
      "kafka": "lab",
      "kafkaConnect": ["lab-connect", { "name": "lab-connect-bigquery", "namespace": "lab-connect-bigquery" }],
      "schemaRegistryUrl": "http://127.0.0.1:8081",
      "bootstrapServers": ["127.0.0.1:9093"],
      "mcp": ["schema-registry-lab", "kafka-sre-verifier"]
    },
    {
      "name": "prod",
      "trust": "read-only",
      "kubeContext": "prod-strimzi",
      "namespace": "kafka",
      "kafka": "payments",
      "kafkaConnect": [],
      "schemaRegistryUrl": "",
      "bootstrapServers": ["payments-kafka-bootstrap.kafka.svc:9092"],
      "mcp": ["schema-registry-prod", "kafka-sre-verifier"]
    }
  ]
}
```

`name` is what `--cluster`, a schedule's `cluster`, and the incident's `cluster` field select. `kubeContext` is passed as `kubectl --context`. The CLI does not open the kubeconfig itself. `namespace` defaults to `kafka`. `kafka` is the Strimzi Kafka CR name. When it is set, health reads that CR, pods labeled `strimzi.io/cluster=<kafka>`, and events for that name.

`kafkaConnect` is a list of KafkaConnect CR names to also check. Each entry is either a bare string, meaning the KafkaConnect runs in this environment's own `namespace`, or `{ "name": "...", "namespace": "..." }` when the Connect cluster runs in a different namespace from the Kafka cluster, which is common for Strimzi. For each entry, health reads that KafkaConnect resource and its KafkaConnector resources (labeled `strimzi.io/cluster=<name>`) in that entry's namespace, and reports Ready, replica counts, connector state, and failing tasks. Omit `kafkaConnect`, or leave it `[]`, to check Kafka only.

Leave `schemaRegistryUrl` empty until you want a `GET /subjects` probe. `bootstrapServers` is how a `kafka-*` admin command is tied to this environment. `mcp` is the Pi MCP server id whose tools use this trust. `kafka-sre-verifier` has to be in that list or a verifier tool is refused with "The verifier server binding is absent." Exactly one environment in the file may list that server. A file that lists it on two environments is refused with "The verifier server binding is ambiguous." The snippets above show the id on each environment. Copy it onto one environment in `config/clusters.json`. The file is gitignored.

A `kubectl get kafkaconnect` or `kubectl get kafkaconnector` command still goes through the write gate like any other kubectl read: `read-only` and `ask` both allow it, since it's a `get`. Nothing extra to configure there.

## Reach a cluster that needs a tunnel

Some clusters are only reachable after your own script runs: a bastion tunnel, an IAP port-forward, a VPN check. Give that environment a `connect` block and the harness will run it on request:

```json
{
  "name": "stg",
  "kubeContext": "gke_stg-example-123456_us-central1_stg-example-cluster-gke",
  "connect": {
    "command": "/opt/tools/activate-connection/activate_connection.sh",
    "args": ["-project", "stg-example-123456"],
    "timeoutMs": 180000
  }
}
```

`command` is an absolute path to an executable and `args` is its argument list. `timeoutMs` is optional and defaults to 120000. Omit `connect` for an environment that needs nothing.

Run it from the CLI, or with the **⇄** icon on the environment's card:

```bash
node src/cli.mjs connect --cluster stg
```

What it does and does not do:

- It is run with `execFile`, so `command` and `args` are an argv array and never a shell line. Chaining, pipes, and expansion in `args` are not interpreted.
- It runs in two cases. You ask for it (`connect`, or **⇄ Reconnect**). Or a loop is about to read that environment and the cluster does not answer: before each read, `tick`, `health`, `triage`, and the dashboard's check make one cheap `kubectl get --raw /version` call, and only if that fails do they run `connect` and look again. A cluster that answers never triggers it, and an environment with no `connect` block makes no extra call at all.
- Within one `tick`, an environment is reconnected at most once however many schedules use it. If it is still unreachable afterwards the cluster is not read, the report says why, and the schedule is not stamped as having run, so the next tick tries again.
- The script's stdin is closed. A script that stops to ask a question (a login, a choice) fails fast rather than hanging an unattended run. Run it by hand once to log in.
- It is not part of the write gate. The gate classifies kubectl and Kafka commands, and this is your own local script, so what it may do is whatever you would let that script do from your terminal. Point it only at a script you trust.
- The output is shown to you and nothing else reads it. Success or failure is recorded in `memory/` as a `connect` action, with the output left out.

### A cluster with a DNS endpoint needs no script

If `gcloud container clusters describe <cluster> --format="value(controlPlaneEndpointsConfig.dnsEndpointConfig.allowExternalTraffic)"` prints `True`, the cluster is reachable directly and a tunnel is not needed; only the kubeconfig entry has to be current. `activate_connection.sh` does that too, but on that path it also runs `gcloud config set project`, which switches your **default** gcloud project. Run unattended, that would silently make your default whatever environment last needed reconnecting, including prod. For such a cluster, point `connect` at the one command that refreshes just that entry, which `--project` scopes to the command:

```json
"connect": {
  "command": "gcloud",
  "args": ["container", "clusters", "get-credentials", "prod-example-cluster-gke",
           "--project", "prod-example-123456", "--zone", "us-central1", "--dns-endpoint"]
}
```

Use the script only for a cluster that does need the bastion tunnel.

### One loop at a time

`tick`, `health`, `triage`, `connect`, and the dashboard's **↻** and **⇄** icons share one lock file, `.state/loop.lock` (`--lock <file>` changes it). Only one holds it at a time, because they interfere: the usual tunnel script uses a fixed local port and tears down the existing tunnel, so a connect in the middle of a read would cut that read off.

- Inside one `tick`, schedules already run one after another. The lock is what stops two *processes* overlapping, for example a cron `tick` that is still going when the next one starts, or a button click during a tick.
- A `tick` that finds the lock held prints who holds it, skips that run, and exits 0, so cron stays quiet and the next tick tries again.
- `health`, `triage`, `connect`, and the dashboard buttons refuse instead (exit 1, or HTTP 409 with the reason). The dashboard shows who is running in the overview.
- A lock is taken over when its process is gone or it is older than 30 minutes, so a crash does not block every later run.
- `tick` is not scheduled by this repo. Something has to call `node src/cli.mjs tick` on a timer, such as cron. Nothing is polling in the background otherwise, which is why a schedule can show as "due" for a long time.

## Trust per environment

`trust` is `read-only`, `ask`, or `allow-all`. Omit it and the environment is `read-only`. `allow_all` and `ask for approval` are accepted spellings.

| Trust | Reads | A write (annotate, patch, apply, helm upgrade, Kafka `--create`) | A destructive call (delete, uninstall, `--force`, Kafka `--delete`, `--reset-offsets`) | Secrets, exec, credentials, shell chaining |
| --- | --- | --- | --- | --- |
| `read-only` | allowed | denied, no prompt | denied, no prompt | denied |
| `ask` | allowed | asks, then runs only if you accept | asks, then runs only if you accept | denied |
| `allow-all` | allowed | runs without a prompt | asks for each call | denied |

All of this assumes fresh ownership evidence. Without it every write and destructive call is denied at every trust level, and a change to a resource someone else owns is redirected to that owner.

The Pi write gate reads `config/clusters.json` (or `KAFKA_SRE_CONFIG`). A kubectl or helm command is matched on `--context` and namespace. A Kafka admin command is matched on `--bootstrap-server`. An MCP tool is matched on the server id. A command that names no environment, or names one that is not in the file, uses the strictest trust and the worst ownership evidence in the file. Put `--context` on every kubectl command.

Each environment records who owns its resources in an `ownership` block:

```json
"ownership": { "verifiedAt": "2026-12-01", "gitopsManaged": false }
```

`verifiedAt` is an ISO date or date-time: when you last confirmed who owns the cluster's resources. `gitopsManaged` is true or false, with no default. `gitopsController` (for example `"argocd"`) is optional and only names the controller in the reason. `maxAgeDays` is optional, 1 to 365, default 30. The evidence is fresh until `maxAgeDays` after `verifiedAt` and stale after that, and also stale when `verifiedAt` is more than a day in the future. An environment with no block is missing evidence. Renew the date after you re-check the ownership, and set `gitopsManaged` to true if the Strimzi resources are applied by a GitOps controller. If it is true, a direct change to a Strimzi custom resource or an apply from a file is redirected to a pull request in the GitOps repository. See [Drift check](drift.md) for how this is checked against the shared safety ontology.

```bash
node src/cli.mjs environments
node src/cli.mjs gate --config config/clusters.example.json -- kubectl --context prod-strimzi -n kafka delete kafka payments
node src/cli.mjs gate --config config/clusters.example.json -- kubectl --context kind-lab -n kafka annotate pod lab-broker-0 example=true
node src/cli.mjs gate --config config/clusters.example.json -- kubectl --context kind-lab -n kafka delete pod lab-broker-0
```

The prod delete prints `deny`, because the example `prod` has no ownership block. The lab annotate prints `allow` and exits 0. The lab delete prints `ask` and exits 1, because a destructive call asks even under `allow-all`. `gate` does not run the command and always reads the real clock. The ownership records in `config/clusters.example.json` are dated: once a record is older than its `maxAgeDays`, it is stale and every mutation prints `deny`, including the lab ones above, until you renew `verifiedAt` in your own copy.

Confirm the file loads, then run one health check:

```bash
node src/cli.mjs clusters --config config/clusters.json
node src/cli.mjs health --cluster demo --no-llm
```

`health` issues three reads:

```text
kubectl --context <kubeContext> -n <namespace> get kafka -o json
kubectl --context <kubeContext> -n <namespace> get pods -l strimzi.io/cluster=<kafka> -o json
kubectl --context <kubeContext> -n <namespace> get events --sort-by=.lastTimestamp -o json
```

When `kafka` is empty the pod label is `strimzi.io/kind`. When it is set, Kafka resources and events for other names in the same namespace are dropped from the summary.

Certificate, token, password, keystore, truststore, and PEM bodies are removed before the summary is written. The report's `Cluster read` line is `live` when at least one call returned JSON, and `unread` when none did. A missing `kubectl` stops after the first failure. `tick` does not stamp a schedule whose read is `unread`.

`health` turns the registry probe on. When `schemaRegistryUrl` is set it sends `GET /subjects`. An empty URL is recorded as not set.

## When a read fails

A failed read is one of four classes, from `src/failure-classifier.mjs`. The class decides whether that same call is tried again.

| Class | What it covers | What the harness does |
| --- | --- | --- |
| `TEMPORARY` | HTTP 429, 502, 503, or 504, a timeout, or throttling | Tries the call again, at most twice more (three attempts), then names it under Not checked |
| `NEEDS_HUMAN` | HTTP 401 or 403, Kubernetes Forbidden, an expired kubeconfig or OIDC token, or `ECONNREFUSED` to a required local service | Stops. The report says so. The same call is not tried again |
| `BAD_ARGUMENTS` | HTTP 400, 404, or 422, an unknown resource, CRD, or namespace, or an invalid flag | Stops and keeps the error text, so the argument can be corrected. The same call is not tried again |
| `CONTRACT_VIOLATION` | Unparseable JSON, a required status field missing, a list whose `metadata.continue` is set, or a named Kafka or KafkaConnect that comes back with 0 items and no API error | Stops. The line is under Not checked. A scrubbed packet is written under `outbox/failures/`, and `memory flag --kind gap` points at that file |

The process does not edit `src/` while it runs. A contract break is a packet and a flag, for a person to fix on a branch and open a pull request.

A non-empty `metadata.continue` on a Kubernetes list means the read was partial. That part is not treated as a complete healthy cluster. A configured Kafka name, or a configured KafkaConnect name, with no matching item and no API error is the same class. Zero connectors on a Connect cluster that did answer is allowed: the check is the named Connect resource, not every connector. The fields the check expects are the ones in `tests/fixtures/collector/kafka.strimzi.io-v1beta2-kafka-3.9.0/`, pinned by `tests/collector-corpus.test.mjs`. Schema Registry `GET /subjects` has to come back as a JSON array of subject name strings.

The packet is markdown and JSON. `src/scrub.mjs` runs on it before the write, so a token, a password, or a PEM block in the error text is not stored. The packet names the collector or tool, the class, the redacted inputs, the HTTP status or exit code, the contract check that failed, and a fixture hint. When `KAFKA_SRE_SANDBOX_WORKDIR` is set, the file is written inside that directory even if the outbox path points somewhere else.

The connect command on an environment is the operator's tunnel. It is a configured step, separate from the classifier's retry. A Forbidden or a refused connection still runs that command once when it is configured, then looks again. If the second look fails, the line stays under Not checked.

Pi's verifier tool uses the same classes. A timeout is `TEMPORARY` and a refused connection is `NEEDS_HUMAN`, which is the distinction between those two sentences. The HTTP call itself fails closed on the first timeout. The proposal repair loop is the counted retry, and it is not also multiplied here. Unparseable verifier JSON is a contract violation and writes a packet. The pinned failure mode on the verifier envelope stays `timeout`, `malformed-reply`, or `unknown-schema-or-version`. The class decides the retry for collectors. It does not add a new word to that envelope.

## How a playbook is chosen

The incident's `playbook` field wins. Otherwise the text is matched in this order:

| First match in the text | Playbook |
| --- | --- |
| `lag`, `consumer group`, or `behind` | `consumer-lag` |
| `schema`, `subject`, `compatibility`, `avro`, or `protobuf` | `schema-registry` |
| `crash`, `not ready`, `oom`, `backoff`, `restart`, or `unhealthy` | `pod-not-ready` |
| anything else | `strimzi-health` |

The example sentence contains both "lag" and "not ready", so the playbook is `consumer-lag`. Each playbook adds a "Not checked" line. Lag is not a number until something outside this CLI describes the group. Schema compatibility is not decided here. Pod logs are not tailed. Broker under-replication is not counted from Kafka itself; `Ready` is the Kubernetes condition.

`health` and `tick` set the playbook from the schedule, or `strimzi-health` when the schedule omits it. They always turn the registry probe on.

A one-off `triage` probes in three cases: the incident's `playbook` field is `strimzi-health`, the playbook is `schema-registry` (set on the incident or inferred from the text), or you pass `--probe-registry`. Text that merely falls through to `strimzi-health`, with no `playbook` field, does not probe. `consumer-lag` and `pod-not-ready` do not probe unless you pass the flag.

## Run tick from cron

```bash
cp config/schedules.example.json config/schedules.json
```

A schedule has an `id`, a `cluster` name from `config/clusters.json`, and either `every` or `dailyAt`.

```json
{
  "schedules": [
    {
      "id": "demo-health",
      "every": "15m",
      "cluster": "demo",
      "playbook": "strimzi-health",
      "deliver": ["local"]
    },
    {
      "id": "demo-morning",
      "dailyAt": "07:30",
      "timezone": "Europe/Warsaw",
      "cluster": "demo",
      "playbook": "strimzi-health",
      "text": "Morning Strimzi check.",
      "deliver": ["local"]
    }
  ]
}
```

### What a loop is, and how to add one

A loop is one entry in `config/schedules.json`. It is one scheduled check of one environment: the whole health check by default, or a narrower one you name (`check`). It runs on a clock, or because another loop found something (`after`), and it can speak up when it does (`alert`). Nothing else defines one.

| Field | Required | Meaning |
| --- | --- | --- |
| `id` | yes | Names the loop, and is the key for its last-run stamp in `.state/schedules.json`. Keep it unique and stable. Renaming it makes a new loop that is due at once. |
| `cluster` | yes | An environment name from `config/clusters.json`. An unknown name fails with the list of known ones. |
| `every` or `dailyAt` | no | When it runs. Leave both out and it inherits the environment's `healthEvery` (15m by default). `every` is `15m`, `1h`, `1d`. `dailyAt` is `HH:MM` on the clock of `timezone` (default `Europe/Warsaw`). |
| `check` | no | What the loop reads: `health` (the default: everything), `connectors`, `pods`, `disk` or `registry`. See [Checks](#checks-what-a-loop-reads). |
| `playbook` | no | Defaults to `strimzi-health`. It labels the report and picks its fixed "Not checked" caveat. **It does not change what is read**; `check` does. |
| `after` | no | The id of another schedule of the same environment. This loop then has no clock: it runs when that one finds something. See [Loops that follow loops](#loops-that-follow-loops). Takes `when`, `match`, `min`, `cooldown`, and no `every` or `dailyAt`. |
| `alert` | no | Deliver this loop's findings to Slack, Teams or email only when they cross a threshold. See [Alerts](#alerts). |
| `text` | no | The line under "What was reported", default `Scheduled <playbook> check.` Use it to tell loops apart. |
| `deliver` | no | Defaults to `["local"]` (a file in `outbox/`). Anything else needs its webhook in the environment, which the cron job does not have. |
| `llm` | no | `true` makes this loop restate its report with the model (the report's *Model* section, and a request to the model server on every run). Default `false`: no model call. It must be `true` or `false`; anything else fails that loop, naming it. `tick --no-llm` overrides it, so one flag still turns the model off for a whole run. Which model is the one chosen in the dashboard or the default in `config/llm.json` (see [Several models](#several-models-and-choosing-one)). |

A new loop, edit and save, no restart:

```json
{ "id": "prod-morning", "cluster": "prod", "dailyAt": "07:30", "text": "Morning Strimzi check.", "deliver": ["local"] }
```

The next cron firing picks it up (each run is a fresh process), and the dashboard reads the file on every update. A first run is due immediately for `every`, and at the first tick after the time for `dailyAt`. Several loops may point at one environment, each with its own row. A typo in one (`"every": "15 minutes"`) shows as a `schedule error` on its row and in `.state/tick.log`, and does not stop the others. It is retried at every tick until fixed.

A loop that differs only by cadence, label, which check it runs, or what it reacts to is a config change. A loop that checks something new (consumer lag, say) is code: the checks live in `src/k8s.mjs` and `src/triage.mjs`, and are selected in `src/checks.mjs`, not defined in the schedule. A mistake in one loop's fields (an unknown `check`, an `after` that names nothing, a pattern that does not parse) is a `schedule error` on that loop's own row, and does not stop the others.

`node src/cli.mjs loops` lists every loop (its environment, clock, check, what sets it off, its alert, when it last ran and is next due) and checks them all without touching a cluster. It exits 1 and prints a `PROBLEM` line for any loop that would not run, so run it after editing the file. The shared `loops` skill teaches an agent the same procedure, and `knowledge-base` does it for what the harness remembers.

### Checks: what a loop reads

`check` selects a fixed, read-only part of what the harness already reads. It is never a command, and nothing a schedule says reaches an argv.

| `check` | Reads |
| --- | --- |
| `health` | Everything: Kafka, pods, events, Connect, broker disk space and its forecast, the Schema Registry. The default, and what the dashboard shows as the environment's state. |
| `connectors` | The KafkaConnect and KafkaConnector resources only. The environment must list `kafkaConnect`, or the loop says there is nothing to read. |
| `pods` | The Strimzi pods and the Warning events. |
| `disk` | Free space on the brokers' volumes, and the forecast. |
| `registry` | The Schema Registry probe. |

A narrower check is cheaper, so it can run more often than the full one: connectors every 5 minutes while health runs every 15. Its report says `Check: connectors` and that the rest of the environment was not read. On the dashboard it is a card of its own and **never replaces the environment's health picture**, and a cause only it found can still be copied, dug into, and noted. Consumer lag and topic sizes are not checks: they need a Kafka client, which this harness does not run.

### Loops that follow loops

A loop with `after` has no clock. It runs, in the same tick and under the same lock, right after the loop it names, when that loop's report meets its condition:

```json
{ "id": "prod-connectors", "cluster": "prod", "after": "prod-health", "check": "connectors",
  "when": "new-findings", "match": "^KafkaConnector", "cooldown": "30m" }
```

| Field | Meaning |
| --- | --- |
| `when` | `new-findings` (the default): a finding the parent did not have the last time it read the cluster. A connector still failing the same way is not new, even if its task ids change. `findings`: any finding. `unread`: the parent could not read the environment (unreachable, no answer). |
| `match` | A pattern (case-insensitive, up to 200 characters) a finding must match to count, for example `^KafkaConnector` or `FAILED`. |
| `min` | How many matching findings it takes. Default 1. |
| `cooldown` | The least time between two runs of this loop, `30m`, `1h`, `1d`. Default `1h`. |

The follower reads the same environment as its parent (anything else is a schedule error), and its report opens with what set it off. Followers can chain (a follows b follows c); a loop that leads back to itself is refused. A follower that fails does not fail its parent, which is still stamped; the failure is listed and `tick` exits non-zero. It can only ever run a check from the list above, read-only, through the same gate: a trigger is a reason to look, never an action.

### Alerts

A loop's `deliver` says where every report goes (by default only a file). `alert` adds a second, quieter rule: send a short message **only when something crosses a threshold**.

```json
{ "id": "prod-health", "cluster": "prod", "every": "15m",
  "alert": { "when": "new-findings", "match": "FAILED|CrashLoop", "min": 1, "cooldown": "1h", "deliver": ["slack"] } }
```

`when`, `match`, `min` and `cooldown` mean what they do for `after`. `deliver` is required and lists `slack`, `teams` and/or `email` (the webhook comes from the environment, like any delivery). The message is short: what matched (up to 10 lines), how many, and the loop. The same text is written to `outbox/` and recorded as an `alert` in the action log, so an alert that could not be sent (no webhook in cron's environment) is still on disk and says so in `.state/tick.log`. Use `"when": "unread"` to be told the environment cannot be read at all. "New" is measured from the loop's previous reading, so the first run after you add an alert counts every existing finding as new and may send one message; after that only changes do.

The model can restate an alert's loop (`"llm": true`) in its report, but an alert's message is built from the findings only: no model words go into a page or a channel.

### What starts a loop

Only these:

- **Cron**, every 15 minutes: `scripts/cron-tick.sh` runs `tick`, which runs every loop that is due and records its result. This is the only automatic trigger. A loop with `after` is not due on its own; it runs inside the tick of the loop it follows, when that loop finds something. What each loop saw last time, and when each follower or alert last fired, is kept in `.state/loops.json` beside the schedule stamps; deleting it makes every finding "new" once. Nothing runs in the background otherwise, and nothing runs while the machine sleeps. Loops catch up at the next tick after it wakes.
- **You, by hand**: `node src/cli.mjs tick` (which, like cron, calls the model only for loops with `"llm": true`; it used to call it for every loop unless given `--no-llm`), `node src/cli.mjs health --cluster <name>`, or **↻** on the environment's card on the dashboard. These ignore the schedule and its stamp, but they share the loop lock, so a hand run and cron never overlap.

A loop is due when `every` has elapsed since its last successful run (up to a minute early is allowed, so cron jitter cannot skip one), or, for `dailyAt`, once the time has passed and it has not run since. A run whose cluster could not be read is not stamped, so it is retried at the next tick.

### Broker disk space

Every check of a GKE environment also reads the free space on each **broker's data volume** and compares it with a minimum, 20% by default. A broker under it is a finding (kind `Disk`), grouped as one cause, and the report gets a **Proposed actions** section. It also looks ahead: a broker that is not low yet but will be within a day is a finding too, so there is time to plan the fix.

- **Where the numbers come from.** Not from `kubectl`: on GKE the kubelet's volume stats (`nodes/proxy`) are refused by GKE's own policy, the brokers' metrics port is not reachable through the API server, and `kubectl exec df` is something this harness never does. They come from Google Managed Prometheus's `kubelet_volume_stats_*` in Cloud Monitoring, which holds the real filesystem figures the kubelet reports.
- **What that needs.** The `gcloud` login you already use for `kubectl`, with permission to read Cloud Monitoring (`roles/monitoring.viewer`), and Managed Prometheus collecting kubelet metrics in the project. The project and cluster are taken from the kube context (`gke_<project>_<location>_<cluster>`). Which brokers to look at comes from `kubectl` (pods labelled `strimzi.io/broker-role=true`), and the volumes are matched to them by PVC name (`data-<n>-<pod>`).
- **What it costs in trust.** It is a second data source and uses a credential, so it is kept narrow. The access token comes from `gcloud auth print-access-token`, is held in memory for ten minutes, and is never logged, stored, or written to a report or an error message. It is sent only to `monitoring.googleapis.com`, as a header (never in the URL), with redirects refused. The only request is a read-only `GET` of `timeSeries`, and the project, cluster and namespace that go into its filter are checked to be plain names first.
- **A broker with no reading is never assumed fine.** It is named under **Not checked** (`No disk reading in the last 10 minutes for …`). If the check cannot run at all (no `gcloud` login, a 403, Managed Prometheus off, a non-GKE context), the report says so under **Not checked**, the dashboard row shows it, and the rest of the health check is unaffected. An unreadable disk is never reported as a problem.
- **Not covered.** Controllers (their volumes are small and separate) and per-topic sizes.

#### The forecast: warning before it is urgent

Free space now is too late to act on: on stg a broker was at 56% free six hours before it became an emergency, filling at about 100 GiB an hour each, and the fix (a bigger volume and more brokers, under pressure) restarted brokers and disrupted the connectors. So each volume's growth is projected forward, and a broker that will fall under the minimum within `diskForecastHours` (24 by default) is a finding now, worded `... growing 100.8 GiB/h, projected below the 20% minimum in about 1 hour`. It is a separate cause from "already below the minimum" (so it can be acknowledged separately), it turns the row orange, and the proposals open by saying how soon and how urgent: *within hours, act now*, *plan this today*, or *there is time, but not much*.

How it works, and where to be careful:

- It fits a straight line through the last 6 hours of **used** bytes (capacity minus available) in 10-minute means. Using used bytes means growing a PVC partway through the window does not look like a change in the trend, and the volume is judged at its size now.
- It needs about 2 hours of history. A broker added more recently is named under **Not checked** (`No disk growth forecast for …`) and still has its free space checked.
- The line has to describe the data (R² of at least 0.5). Kafka deletes old segments, so a volume can saw-tooth, and a line through that would be a guess: it is then left without a forecast, silently, since this is usually a flat volume whose tiny drift is noise. **A saw-tooth volume that is genuinely filling can therefore be missed by the forecast; the check on free space now still catches it when it gets low.**
- Growth under 1 GiB/h is not worth a number and is not shown. Faster growth is shown on the broker's line even when it is not a finding.
- It is a straight line, not a prediction. Ingest comes in steps (flat, then a jump), so read "about 2 hours" as "soon", not as an appointment.
- If the history cannot be read, the check on free space now is still reported, with a note under **Not checked**. `diskForecastHours: 0` turns the forecast off (no history is requested at all), and the maximum is 168 (a week).

When a pool needs a bigger volume, the proposal also says how long the new size lasts at the current growth, so it is sized for the data and not only for today.

Set it per environment in `config/clusters.json`:

```json
{ "name": "stg", "diskFreeMinPercent": 25, "diskForecastHours": 48 }
{ "name": "dev", "diskForecastHours": 0 }
{ "name": "kind-lab", "monitoring": false }
{ "name": "odd", "monitoring": { "project": "other-project-123456", "cluster": "other-cluster" } }
```

`diskFreeMinPercent` is 1 to 99 (default 20) and `diskForecastHours` is 0 to 168 (default 24); both are checked when the config is read. `monitoring: false` switches the check off for an environment (and says so under **Not checked**). A `monitoring` object names the project and cluster when they are not the ones in the kube context.

**Proposed actions** are written from what was read, and are only ever suggestions: the harness reads and does not change anything. For a pool with brokers under the minimum, or filling toward it, they are, in this order, whichever apply:

1. **Rebalance onto brokers that have room**, when other brokers of the pool are at least 70% free. Brokers that are mostly empty beside ones that are nearly full usually mean partitions were never spread onto them (newly added brokers, typically). It needs no extra capacity.
2. **Increase the PVC size**: the node pool and volume to edit, its current size, and a new size that would leave about 40% free on the fullest broker at today's usage (rounded up to 50 GiB), plus whether the storage class allows volume expansion (read from the cluster).
3. **Add brokers**: only when the pool's total data would not fit with 40% free on the brokers it already has. Otherwise the report says adding brokers is not needed and that it is the spread, not the capacity, that is uneven.
4. **Limit retention**: lower `retention.ms` or `retention.bytes` on the largest topics, or the broker default, naming the retention the brokers currently default to (read from the Kafka resource; nothing else in its config is looked at). This harness does not measure per-topic size, so it says to find the largest topics first.

On the dashboard the proposals appear under the low-disk cause, and **Copy** on that cause includes them.

### How often an environment is checked

Set it per environment with `healthEvery` in `config/clusters.json`. It defaults to `15m`:

```json
{ "name": "prod", "kubeContext": "prod-strimzi", "healthEvery": "1h" }
```

An environment also has `diskFreeMinPercent` and `monitoring` (see [Broker disk space](#broker-disk-space)). A schedule that sets neither `every` nor `dailyAt` inherits its environment's `healthEvery`, so this is all a plain health schedule needs:

```json
{ "id": "prod-health", "cluster": "prod", "playbook": "strimzi-health", "deliver": ["local"] }
```

An `every` or `dailyAt` on the schedule itself always wins, for the odd schedule that should differ from its environment. A typo in `healthEvery` fails when the config is read, not on a later tick. The dashboard's Schedule column shows the effective cadence and its "due" badge uses the same value `tick` does.

`every` is a number plus `m`, `h`, or `d`, such as `15m`, `1h`, or `1d`. The first run is due immediately. Later runs are due after that interval from the last success. `dailyAt` is `HH:MM` on the clock of `timezone` (default `Europe/Warsaw`). It is due once `tick` runs at or after that slot, and the last success is before the slot. Fire cron as often as your shortest cadence. For the default 15 minutes that is `*/15`. A schedule counts as due up to a minute early (10% of its interval, capped at 60 seconds), because the last run is stamped with the previous tick's start time and cron fires with a little jitter: without that slack a tick sees 14m59.9s elapsed, skips, and a 15-minute schedule quietly runs every 30. `tick` only runs what is due, so firing more often is harmless. It is only needed for a shorter cadence, or to retry a failed schedule sooner than the next firing: an unreachable cluster is retried at the next tick, so with `*/15` that is 15 minutes later.

Use `scripts/cron-tick.sh` rather than calling `tick` directly:

```cron
*/15 * * * * PATH=/path/to/node/bin:/path/to/kubectl/bin:/path/to/google-cloud-sdk/bin:/usr/sbin:/sbin:/usr/bin:/bin /path/to/kafka-sre-harness-local/scripts/cron-tick.sh
```

Cron has a bare `PATH`, so list the directories holding `node`, `kubectl`, and (for GKE) `gke-gcloud-auth-plugin`. Keep `/usr/sbin` on it: on macOS `lsof` lives there, and a `connect` script that checks for its tools (the `activate_connection.sh` one does) fails with `tool lsof is not in $PATH` without it. What the script does:

- It runs `tick`, and a loop calls the model only if it has `"llm": true` (above). A slow model cannot stack up runs, because ticks share one lock and a tick that finds another running skips quietly; but a model call is inside the run, so a loop with `"llm": true` takes as long as the model does, up to the model's timeout (30 seconds each unless `timeoutSeconds` is set on it in `config/llm.json`). Reports still go to `outbox/`, and a model that is down or slow only leaves the report's *Model* section saying so.
- It keeps only `tick`'s own messages in `.state/tick.log`, and writes nothing at all when nothing was due. The log rotates once at 1 MB. Check it when a schedule looks stuck.
- It does **not** read `.env` as a whole. A cron job has no secrets in its environment, so it cannot post to Slack, Teams, or anywhere else that needs a URL or token, whatever a schedule's `deliver` says. The one exception is the model: if there is a `.env`, the script runs `tick --llm-env .env`, and `tick` then reads from that file *only* the model's variables (`LOCAL_LLM_*`, and the key variables that `config/llm.json` names with `apiKeyEnv`), and only when a loop with `"llm": true` is about to use the model. Everything else in the file (`SLACK_WEBHOOK_URL`, Jira credentials) is left unread, and a variable already in the environment wins over the file. With no `.env`, no `--llm-env` is passed. Keep `deliver` to `["local"]` for a schedule that must never post. To post from cron on purpose you need both: `"slack"` in that schedule's `deliver`, and `SLACK_WEBHOOK_URL` exported in the script. Either alone posts nothing.
- It exits with `tick`'s exit code, 0 when a tick is skipped because another loop holds the lock.

An environment with a `connect` command can be reconnected by an unattended tick. That script's stdin is closed, so if your gcloud login has expired it fails fast instead of asking. The schedule stays unstamped and the reason lands in `.state/tick.log` until you log in again.

Use the absolute path and the Node binary you mean. `tick` reads `config/schedules.json` and `config/clusters.json`, and writes `.state/schedules.json` after the due set finishes. The state value is the UTC timestamp of a successful run. A run that throws, or whose cluster read is `unread`, leaves that id unstamped so the next tick tries again. Other due schedules still run and can be stamped. If any due schedule fails, `tick` exits 1.

`--now` pins the clock, for example `--now 2026-11-20T06:30:00Z`. The cluster read still uses kubectl. A context that fails stays unstamped.

## Let one schedule leave the machine

Every run writes a markdown file under the outbox, including runs that also post elsewhere. The default outbox is `outbox/`. `--outbox` changes it.

Add a channel on that schedule only. Export the URL in the same environment as cron.

Slack:

```json
"deliver": ["local", "slack"]
```

```bash
export SLACK_WEBHOOK_URL='https://hooks.slack.com/services/...'
```

Teams uses `deliver` value `teams` and `TEAMS_WEBHOOK_URL`.

Email uses `deliver` value `email`. The CLI writes `outbox/<report>.eml` and does not send it. `EMAIL_TO` sets the To header. When it is unset, the status is `drafted-without-address` and the draft is still written.

A webhook must be `https`, or `http`/`https` on `127.0.0.1`, `localhost`, `::1`, or a name ending in `.localhost`. Any other URL is skipped. The URL is not printed. Redirects are errors, so a webhook that bounces to another host does not receive the report.

`--deliver` on a one-off command overrides the incident, comma-separated: `--deliver local,slack`.

## Listen to Slack and draft a reply

`SLACK_TOKEN` is separate from `SLACK_WEBHOOK_URL`. The webhook only sends a finished report. `slack` reads messages and writes a draft; drafts are not posted.

### Where messages come from

`slack` reads from one source, set in `config/slack.json` beside `clusters.json` (copy `config/slack.example.json`; it is gitignored once copied). With no file it uses the token when `SLACK_TOKEN` is set.

- `{ "enabled": false }`: Slack is **off**. `slack` refuses to run (it says why and exits 1), and the dashboard shows no Slack panel, no `SLACK_TOKEN` row and no waiting drafts, whether or not `SLACK_TOKEN` is set. It is not the same as having no file: with no file, a set `SLACK_TOKEN` turns Slack on. Drafts already written stay in `outbox/`. Remove the line, or the file, to turn it back on.
- `{ "source": "token" }`: the Slack API, as the owner of `SLACK_TOKEN`. Described below.
- `{ "source": "command", "command": "/path/to/reader", "args": ["--recent"], "timeoutSeconds": 60 }`: any program you provide. The harness runs exactly that command with exactly those arguments (no shell, stdin closed, a timeout, 4 MB of output at most) once per poll and reads what it prints. It holds no Slack token and does not need to know what the program talks to, so a reader can sit on top of whatever Slack access your organisation already gives you. `command` is a name on `PATH` or an absolute path (`~/` is expanded), with no spaces or shell characters.

A reader prints recent messages as JSON, either one array or one object per line:

| Field | Required | Meaning |
| --- | --- | --- |
| `channel` | yes | Any stable id for the conversation. Cursors are kept per `channel`. |
| `ts` or `time` | yes | `ts` is Slack-style `seconds.fraction` (`1700000000.000100`); `time` is an ISO date. |
| `text` | yes | The message. One with no text is skipped. At most 4,000 characters are kept. |
| `user` | no | Who wrote it. |
| `channelName` | no | A name to show, such as `#oncall`. |
| `direct` | no | `true` for a direct message; otherwise it is treated as a channel message. |
| `permalink` | no | A link back to the message, shown in the draft. Only `http` and `https` are kept. |
| `thread_ts` | no | The thread it belongs to. |

The reader decides which messages matter, such as direct messages and mentions: every message it prints can be drafted. It may print the same recent messages on every run; a message is drafted once. The first poll only sets cursors (each conversation is marked at its newest message), so history from before the poller started is not drafted. A message with a missing or malformed field makes the poll fail with the message's number, and a reader that cannot run fails with a reason (`was not found`, `timed out`, or the first line of its error). Neither the reader's output nor a token is echoed in that reason. Changing the reader starts it afresh, so one reader's cursors are never applied to another.

A minimal reader, to show the shape (it prints one message and exits):

```sh
#!/bin/sh
printf '{"channel":"D01","ts":"%s.000100","text":"prod looks slow","user":"alex","direct":true}\n' "$(date +%s)"
```

### The token source

This applies to the token source. A bot token sees direct messages with the bot, and messages that @mention the bot in channels the bot has joined. A user token sees your own direct messages, and messages that @mention you. Slack does not give a bot the other person's private DMs. The app needs these scopes: `channels:read`, `groups:read`, `im:read`, `mpim:read`, `channels:history`, `groups:history`, `im:history`, `mpim:history`.

```bash
export SLACK_TOKEN
node src/cli.mjs slack --no-llm
```

Nothing starts the poller for you: cron runs only the health ticks, and `slack` is a command you start yourself, once for a single poll or with `--watch` to keep polling (every 60 seconds, `--interval` to change it). No poller means no drafts, however long you wait.

**The token has to stay valid** (token source only). A token that starts `xoxe.xoxp-` is a rotating token and expires after about 12 hours; the harness has no way to refresh it (that needs the Slack app's client id and secret). When it expires, `slack` stops with `token_expired`. Use a token that does not rotate (a user token, `xoxp-…`, from a Slack app your workspace allows), or paste a fresh one into `.env` and restart the poller each day.

The first run writes `.state/slack.json` with a cursor per conversation and drafts nothing. The next run drafts direct messages, @mentions, and thread replies newer than that cursor. Each draft is `outbox/slack-<channel>-<ts>.md` and starts with `Status: not sent`. Channel chatter that does not mention you is ignored.

The message has to name one environment from `config/clusters.json`, for example `prod`. That name is what selects the kube context for the three read-only gets. Zero names, or two names, produce a draft that says kubectl was not run. The message text is copied into the draft. It is not a shell command.

```cron
* * * * * cd /path/to/kafka-sre-harness-local && /usr/bin/node src/cli.mjs slack --no-llm
```

`--watch --interval 60` polls until you stop it. The interval cannot be shorter than 15 seconds. Do not commit the token. `.state/` and `outbox/` stay gitignored.

## Ask the gate about a command

`gate` decides one command and does not run it. It prints the action, a colon and the reason. Exit 0 means `allow`: run it. Exit 1 means `ask`, `deny`, `redirect` or `block`: do not run it unless the action is `ask` and the operator approves that command. Pass `--config` to apply an environment file. Without it there is no environment and so no ownership evidence: reads are `allow`, forbidden calls are `block`, and every change is `deny`.

```bash
node src/cli.mjs gate -- kubectl --context kind-strimzi -n kafka get kafka
node src/cli.mjs gate -- kubectl logs demo-broker-0 -c kafka --tail 100
node src/cli.mjs gate -- kubectl delete pod demo-broker-0
node src/cli.mjs gate -- kubectl get secret demo-user
```

With several words after `--`, `gate` takes them as the shell passed them, so a quoted `-o jsonpath='{.items[*].metadata.name}'` is `allow`. One argument holding a whole command line is judged as a string, where an unquoted `?`, `*` or `[` is `block`. The get and the logs print `allow`. The delete prints `deny`. The secret prints `block`. Pi applies `config/clusters.json` on the `bash` tool and on `!` shell commands. See [Trust per environment](#trust-per-environment) and [Architecture: write gate](architecture.md#write-gate).

## Start the verifier with your runbooks

Pi and Claude Code need the loopback verifier before they run a command. The launcher starts it and serves your `runbooks/` and the memory skills named in `config/verifier.json` as its overlay:

```bash
node scripts/verifier-start.mjs --print
node scripts/verifier-start.mjs
```

The first line stages the overlay and prints the `uvx` command without starting anything. The second starts the service on `http://127.0.0.1:8765`, or on the loopback address in `KAFKA_SRE_VERIFIER_URL`. It needs `uvx`. The first run fetches the pinned service from GitHub. To add a memory skill, copy `config/verifier.example.json` to `config/verifier.json` and list the skill name under `overlay.skills`. See [Overlay](verifier.md#overlay).

The same file holds the one switch for the optional risk judge, `riskJudge.enabled`. It is off unless you set it to `true` and name a model that you already run on this machine. When it is on, the launcher also passes the judge flags to the service. Only `propose` calls the judge. See [Risk judge](verifier.md#risk-judge).

## Propose a change to a GitOps-managed environment

When an environment's ownership block says `gitopsManaged: true`, the gate answers `redirect` to a live change. Write the full proposed manifest to a file and run `propose`:

```bash
node src/cli.mjs propose --cluster demo --config config/clusters.json --file proposed.yaml --base current.yaml --path clusters/demo/events.yaml
```

It needs the verifier running (see above). The first line is the gate word. Only an `allow` or an `ask` prints the checked manifest and a diff, and nothing is applied or pushed. To keep the proposal as files or as a local branch, add `--bundle`, or `--repo <clone> --branch <new branch>`, and answer the one question at the terminal. See [GitOps proposals](gitops.md).

## Cite what the knowledge base says

`--cite` asks the running verifier what its knowledge base holds for the report, and fills the Cited and Hypothesis sections:

```bash
node src/cli.mjs triage --file incidents/example-lag.json --config config/clusters.example.json --no-llm --cite
node src/cli.mjs health --cluster demo --no-llm --cite
```

With no verifier running, or an empty overlay, the report says so under Not checked and cites nothing. Add `"symptom": "ksre:symptom/<name>"` to the incident file to also get the read-only collectors that confirm it. Each one the CLI did not observe is a line `Insufficient live evidence — run <read-only check> first`. A live pod read counts as `inspect-broker-health`, and `--diagnose-file <file.json>` adds the collectors a `diagnose --symptom --json` run read for the same environment. The flag is refused with any `--deliver` other than `local`, because the report can quote your private runbooks. `tick` and `slack` ignore it. See [Evidence labels](verifier.md#evidence-labels).

## Start Pi on Ollama

Pi is the interactive session. Install it from [pi.dev](https://pi.dev):

```bash
npm install -g --ignore-scripts @earendil-works/pi-coding-agent
```

Start Ollama with the context window the measured model uses, then pull it. `OLLAMA_CONTEXT_LENGTH` belongs on the server process.

```bash
OLLAMA_CONTEXT_LENGTH=16384 ollama serve
ollama pull qwen3.8:27b
```

Give Pi a local provider. If `~/.pi/agent/models.json` does not exist yet:

```bash
mkdir -p ~/.pi/agent
cp examples/models.ollama.json ~/.pi/agent/models.json
```

If it exists, merge the `ollama` provider from that example into it. The `apiKey` value `ollama` is a dummy. The model id is `qwen3.8:27b`, `reasoning` is false, and `contextWindow` is 16384.

In this directory:

```bash
pi
```

Trust the project when asked (`/trust`) so `.pi/extensions/write-gate.js`, `.pi/skills/`, and `.pi/mcp.json` load. `/model` selects `ollama/qwen3.8:27b`. `.pi/settings.json` sets thinking to `off`. `KAFKA_SRE_PI_PROPOSAL_REVIEW=0` skips proposal review of assistant prose and `<ASK_OPTIONS>` scoring on `message_end`. The default is on. `tool_call`, `user_bash`, and execution checks stay on.

On a Mac, the same Pi session and the CLI summarizer can use [oMLX](omlx.md) instead of Ollama. Keep that server on `127.0.0.1:8000`, with thinking off and a 32768 context. The 16384 window above is the original measured Ollama context.

Skills, loaded when the question matches:

| Skill | Use |
| --- | --- |
| `strimzi-health` | `kubectl get` / `describe` for Kafka, pods, and events |
| `consumer-lag` | Read-only group describe. This CLI does not run it. |
| `schema-change` | Viewer MCP tools only, until you ask for a write and the gate confirms |
| `incident-triage` | Split observed facts from checks that were not run |

`.pi/APPEND_SYSTEM.md` is appended to Pi's prompt: quote flags a tool returned, keep Secrets out of channel replies, and treat a replication throttle of 0 as the tightest throttle. Clearing a throttle is a separate action. Setting the rate to 0 does not clear it. Kafka datetimes you pass to a tool need an offset, for example `2026-11-20T09:00:00.000+01:00`.

## Configure models and providers in Pi

Pi reads providers from `~/.pi/agent/models.json`. One file can hold several providers. `/model` lists every model from every provider, and selects one.

```json
{
  "providers": {
    "omlx": {
      "baseUrl": "http://127.0.0.1:8000/v1",
      "api": "openai-completions",
      "apiKey": "<key, or a dummy when the server has none>",
      "models": [{ "id": "<id from GET /v1/models>", "contextWindow": 32768, "reasoning": false }]
    }
  }
}
```

- `api` is `openai-completions` for Ollama, oMLX, and llama.cpp. It is `anthropic-messages` for an Anthropic-style gateway.
- `apiKey` is sent as the bearer key. A local server with no key accepts a dummy. If the server has a key, use the real one. Keep the file mode at 600 and never commit it.
- `id` must match what the server lists. [Ollama](#start-pi-on-ollama) and [oMLX](omlx.md) have ready snippets.
- A hosted provider, such as a company LLM gateway, can sit in the same file. Pi sends everything in the session to it, including kubectl output. The CLI summarizer is separate and stays on loopback. Use a local model for live cluster work if cluster facts must stay on the machine.

Pi's system prompt comes from files:

| File | Effect |
| --- | --- |
| `.pi/APPEND_SYSTEM.md` | Appended to Pi's prompt for this repo. Committed. |
| `~/.pi/agent/APPEND_SYSTEM.md` | Appended for every project. Use it for a personal persona. |
| `.pi/SYSTEM.md` or `~/.pi/agent/SYSTEM.md` | Replaces Pi's default prompt, including its tool instructions. |

Restart `pi` after a change. `LOCAL_LLM_SYSTEM_PROMPT` applies only to the CLI summarizer, not to Pi.

## Enable the Schema Registry MCP

Both servers in `.pi/mcp.json` start with `"enabled": false`.

For `schema-registry`, set `"enabled": true` and set `SCHEMA_REGISTRY_URL` to a registry this machine can already reach. Leave these as they are:

- `VIEWONLY` = `true`
- `MCP_EDITION` = `viewer`
- image `aywengo/kafka-schema-reg-mcp:stable`
- `docker run --rm -i --network host`

That is the upstream viewer launch. On a Linux bastion, host networking reaches a registry bound on that host. Start Pi from this repo and use `/mcp` if the server is still down.

Read tools are the ones whose names start with `list_`, `get_`, `describe_`, `export_`, `compare_`, or `check_`. `register_schema` and other writes require the Pi confirm path.

Leave `brokers` disabled. The image is `aywengo/kafka-brokers-mcp:v1.1.0` and the process inside it is `kafka_brokers_unified_mcp.py`. Its variables are not confirmed, so the file does not invent them. The [kafka-sre-agents](https://github.com/aywengo/kafka-sre-agents) URL returned 404; Kubernetes reads stay on kubectl.

The CLI's registry probe is separate from the MCP server. It is one `GET /subjects` and it can list up to 15 subject names in the report. Those names are in the outbox, and in Slack or Teams when that schedule lists the channel.

## Use the local summarizer

The CLI can ask a loopback OpenAI-compatible server to restate the report. [kafka-sre-llm](https://github.com/aywengo/kafka-sre-llm) fits that role: one question, no tools. Ollama's `/v1` base fits it too. Pi remains the session that calls tools. The summarizer does not choose kubectl flags.

```bash
export LOCAL_LLM_BASE_URL=http://127.0.0.1:11434/v1
export LOCAL_LLM_MODEL=qwen3.8:27b
node src/cli.mjs triage --file incidents/example-lag.json --config config/clusters.example.json
```

The host must be `127.0.0.1`, `localhost`, `::1`, or a name ending in `.localhost`, unless you set `LOCAL_LLM_ALLOW_REMOTE=1`. Leave that unset. The CLI posts to `${LOCAL_LLM_BASE_URL}/chat/completions` (or the Messages API path with `LOCAL_LLM_API=anthropic`, below) and refuses redirects. A down server still produces the fact sections; `Model` says the model was not reached.

Treat the Model section as a restatement. The sections above it are the facts. If a check was not run, the report says so.

If the model's answer holds a command, config, or manifest, the loopback verifier checks it. On a `repair` verdict, the harness sends the verifier's findings back and asks the model once more. `--max-retries <0|1|2>` on `triage`, `health`, `tick`, and `slack` sets how many times (default 1, 0 turns retries off, anything else is refused before a model is called). `KAFKA_SRE_VERIFIER_MAX_RETRIES` sets the same for the Pi and Claude Code hooks. A block that still fails is replaced by a notice with a required read-only check. The last line of the Model section tells you what happened, for example `Verifier: initial repair, final pass, retries 1 of 1, outcome repaired.` A report with no such line had nothing to check. See [Repair loop](verifier.md#repair-loop).

### Several models, and choosing one

With one model, the `LOCAL_LLM_*` variables above are all you need. To keep more than one and pick between them, list them in `config/llm.json` beside `clusters.json` (copy `config/llm.example.json`; it is gitignored once copied):

```json
{ "default": "omlx",
  "models": [
    { "name": "omlx", "label": "oMLX (local)", "baseUrl": "http://127.0.0.1:8000/v1",
      "model": "my-model-id", "apiKeyEnv": "OMLX_API_KEY", "timeoutSeconds": 600, "maxTokens": 1500 },
    { "name": "ollama", "baseUrl": "http://127.0.0.1:11434/v1", "model": "my-ollama-model" } ] }
```

Each model has a `name` (letters, digits, dots, dashes, underscores), a `baseUrl`, and optionally a `label` for the dropdown, a `model` id (default `local`), a `systemPrompt` of its own, a `timeoutSeconds` (1 to 3600), a `maxTokens` (a whole number from 100 to 8000), a `taskMaxTokens` object, an `api` (`openai`, the default, or `anthropic`), `preview: true` for a model whose answers are not trusted yet (see "A preview model" below), and `allowRemote: true` for a server that is not on this machine (otherwise the same loopback rule as above applies). **A key is never written in the file**: a model names the environment variable that holds it with `apiKeyEnv`, so the key stays in `.env` with the others. A model with no `apiKeyEnv` sends no key at all; it does not borrow `LOCAL_LLM_API_KEY` from another model. A file that puts an `apiKey` in a model is refused.

`maxTokens` and `taskMaxTokens` apply to four dashboard tasks: the state brief (`brief`), the environment digest (`digest`), a suggested note (`note`), and tidying notes (`tidy`). `taskMaxTokens` may contain only those four keys, and each value is a whole number from 100 to 8000, the same rule as `maxTokens`. For one of those tasks the budget is `taskMaxTokens` for that task, then the model's `maxTokens`, then 1500. Leave both out and the task sends 1500. Report summaries (`triage`, `health`, `tick`, `slack`) still send 600, and Curate with the model still sends 600. Those callers do not read `maxTokens`. There is no `LOCAL_LLM_MAX_TOKENS`. One environment variable cannot give different models different budgets, and `llm.json` is already where per-model settings live. A value outside that range, or a `taskMaxTokens` key other than those four, is reported like any other mistake in the file: the page shows `llm.json is wrong` with the reason, and the `LOCAL_LLM_*` model is used meanwhile. [Issue 48](https://github.com/aywengo/kafka-sre-harness-local/issues/48) records the configurable budget, the length-stop error, and `chatTemplateKwargs`. A model that reasons first can spend the whole budget and leave no answer. When a brief-type task hits that stop, the error names it (`finish_reason=length` on the OpenAI shape, `stop_reason=max_tokens` on the Anthropic shape) and says to raise `maxTokens` or `taskMaxTokens` for that model, or to turn thinking off with `chatTemplateKwargs` in this file or in the model server. A report summary or Curate, which stay at 600, does not say that raising `maxTokens` will help. It says to turn thinking off the same way. An empty answer that did not hit the limit still says the model returned an empty answer.

**A hosted model.** A model can speak Anthropic's Messages API instead of the OpenAI one: add `"api": "anthropic"`. The harness then posts to `<baseUrl>/v1/messages` (or `<baseUrl>/messages` when the URL already ends in `/v1`) with an `x-api-key` header and `anthropic-version: 2023-06-01`, and the dashboard's check reads `<baseUrl>/v1/models`. That fits Anthropic itself (`https://api.anthropic.com`) and any gateway that exposes the Messages API. It is one question and one answer: no tools are sent, whichever API it is. A hosted endpoint is not on this machine, so the model must say `"allowRemote": true`, or it is refused before any request is made. **Doing that sends what the ✦ buttons and the reports send, which is cluster facts and your notes, off this machine.** The Model chip says so on hover for any model that is not local. The key still comes from `apiKeyEnv` (for example `ANTHROPIC_API_KEY` in `.env`), never from the file. With the `LOCAL_LLM_*` variables the same choice is `LOCAL_LLM_API=anthropic`.

**A preview model.** Add `"preview": true` to a model whose answers you do not trust yet, such as a fine-tune that is still being evaluated:

```json
{ "name": "spark-nvfp4", "baseUrl": "http://127.0.0.1:18090/v1", "model": "kafka-sre-gemma4-31b-nvfp4", "preview": true }
```

The value must be `true` or `false`. Anything else is reported like any other mistake in the file. Leaving it out is the same as `false`. With the `LOCAL_LLM_*` variables the same choice is `LOCAL_LLM_PREVIEW=1`, and no other value turns it on. Three things follow from it:

- The report says so. Its *Model* section starts with `A preview local model restated the facts below (preview model: treat as untrusted prose and verify against Observed and Findings above). The sections above stay authoritative.` For a model that is not on this machine the sentence says `hosted` in place of `local`. A reply that stopped at the token cap with nothing complete starts with `Preview model:`. The report keeps its seven headings.
- The dashboard says so. The Model chip shows a `preview` tag while a preview model is one the harness would call, and the dropdown adds `· preview` to each preview model. In hybrid mode the tag is shown when either the `local` or the `remote` model is a preview, whichever is selected.
- The model's text stays on this machine (next paragraph).

In hybrid mode the flag belongs to the model that answered. An answer from a remote model that is not a preview is an ordinary answer, and a fallback to a preview local model is a preview answer.

**What leaves this machine.** `local` delivery always writes the whole report to `outbox/<id>.md`, with the model's text and everything the harness wrote about it. For `slack`, `teams` and `email`, the body of the *Model* section is replaced by one line when any of these holds:

1. `KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1` is set in the environment the command runs in. This one applies to every report, also one with no model text.
2. A preview model wrote the text.
3. The verifier's outcome for the text is `fail-closed` or `withdrawn`.
4. The report holds a `Model grounding warning:`, which means the text contradicts the collected facts.
5. The report holds `Not restated by the model:`, which means the text left out a required abstention.

The line is `Withheld from external delivery (<reasons>). The deterministic sections above are authoritative; see the local outbox report for full review details.` It names each reason that held, in the order above: `KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1`, `preview model`, `verifier outcome fail-closed` (or `withdrawn`), `model grounding warning`, `omitted required abstention`. Everything above the *Model* heading is sent as it is. A report where none of them holds is sent unchanged, byte for byte, so `--no-llm` runs and a clean, verified answer from a model that is not a preview read as they always have. Set `KAFKA_SRE_EXTERNAL_WITHHOLD_MODEL=1` when no model text should ever reach a channel, whatever the model. This covers the report that `triage`, `health` and `tick` deliver. An alert message is written from the finding lines, holds no model text, and is not changed.

**`LOCAL_LLM_*` stays as the fallback.** It is always one of the choices, named `env`, listed last. Which model is used, in order:

1. the one chosen, from the dashboard's Model chip (saved in `.state/llm-selection.json`) or `--llm <name>` on one command;
2. the file's `"default"`;
3. the `LOCAL_LLM_*` variables;
4. the first model in the file.

With no `config/llm.json`, only the environment's model exists, there is no dropdown, and nothing is different from before. A choice that names a model removed from the file falls back down the list, and the dropdown's hover text says why.

The **Model chip** in the dashboard's top strip becomes a dropdown when there is more than one model to choose from. Choosing one saves it and the chip checks that model (green when the server answers and lists the model, as above). In single mode, which is the mode when `mode` is left out, the choice applies to every command that calls a model: the report summary in `triage`, `health`, `tick` and `slack`, and the proposal text in `memory curate`. single is one place. The selected model is the only call. It does not fall back to another model. Choosing omlx or ollama is the local place, and choosing a hosted model is the remote place. hybrid uses both, and both are required: `local` names a local model in the list (ollama or omlx), and `remote` names a remote model in the list. A private call stays on the local model. An ordinary summary tries the remote model first. See [One place or both](pi.md#one-place-or-both). The examples are `config/llm.single-local.example.json`, `config/llm.single-remote.example.json`, and `config/llm.hybrid.example.json`. `--llm <name>` overrides the choice for one command in single mode, and an unknown name stops the command and lists the choices. A command that does not call a model (`--no-llm`, which is what cron uses) never reads the file. A `config/llm.json` that is wrong does not break the page: it shows `llm.json is wrong` with the reason, the `LOCAL_LLM_*` model is used meanwhile, and the dropdown is not offered until it is fixed. Pi has its own model list (`~/.pi/agent/models.json`); this one is only for the harness's own summaries.

### The system prompt

The default system message is: "You are a Kafka SRE note taker. Restate only the observations you are given. If a check was not run, say it was not run. Do not invent kubectl flags, Kafka configs, offsets, or remediation commands." It is the one guardrail keeping the model a note-taker rather than an advisor, since this CLI gives it no tools either way.

Set `LOCAL_LLM_SYSTEM_PROMPT` to replace it, for every call `src/llm.mjs` makes (the CLI's `triage`/`health`/`tick` summarizer and the dashboard's ↻ health check). A model in `config/llm.json` can have a `systemPrompt` of its own, which wins for that model:

```bash
export LOCAL_LLM_SYSTEM_PROMPT="You are a terse Kafka SRE assistant. One sentence per fact. Never suggest a command."
```

A replacement is sent verbatim as the system message on a tool-less chat completion; it cannot grant the model kubectl access or a different capability, only a different tone or house style. Leave it unset to keep the harness's own wording.

## Run the tests

```bash
node --test tests/
```

`tests/index.js` is what makes that directory argument run the suite on current Node releases.
