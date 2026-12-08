# The journal

A journal of each day, kept as files: for each environment, and for all of them together. It is what the harness recorded that day, written down once the day is nearly over, so the person who comes in tomorrow can read what happened without opening the dashboard or the action log.

```
outbox/journal/
  2026-11-26/
    brief.md          all environments, for the day
    briefs/           the state briefings the dashboard wrote by itself that day (auto-brief)
    stg/brief.md      one environment, for the day
    prod/brief.md
    dev/brief.md
```

`outbox/` is not committed. A journal names your clusters and what is failing on them, so it stays on the machine.

## What is in a day's file

Each environment's file lists, with the time of each (Europe/Warsaw):

- **New findings**: findings that were not in that environment's previous check. A connector that keeps failing the same way is not new when its task id changes.
- **Resolved findings**: findings that were in the previous check and are gone, including ones that cleared and came back (two events).
- **Acknowledgements**: acknowledged and lifted, with the reason, who, and until when.
- **Notes**: everything that happened to the environment's notes that day, with its time: **added** (and until when it holds), **expired** by itself as its end day finished, **archived** (with the reason), **restored**, **extended** and **promoted** (to a decision or a skill idea), then how many notes were still open at the end of the day. An expiry is shown on the day it happens, which is the day *after* the note's last day, at 00:00. A note that was archived or promoted before its end day never expires. **Decisions**, when there were any.
- **Overdue temporary decisions**: a section with the heading `## Overdue temporary decisions`, and only when at least one decision is still temporary for that day and its `revisit_by` day is on or before that Warsaw day. The clock is the end of the day, and the rule is the same one `memory decisions --status overdue` uses: effective status `temporary` (a later row can supersede an id), and `revisit_by` before the next Warsaw day. A day with none does not include the section. The other sections keep their wording. The file for all environments lists every environment's overdue decisions. An environment's file lists its own.
- **Open at the end of the day**: what the last good check still showed, grouped by cause.
- **Checks**: how many ran, how many could not read the cluster and when that stretch began and ended, and any alert that was sent.

The file for all environments is a table with one row per environment (new, resolved, acknowledged, notes added, notes changed, open at the end, checks), each linking to its own file, followed by what happened to the notes that name no environment, and the decisions that were written for all environments. A note's life is described in [the how-to](how-to.md#a-notes-life).

- **State briefings**, in the file for all environments: the briefings the dashboard wrote by itself that day, with the time of each and a link to its file in `briefs/`. They are written by [auto-brief](how-to.md#knowledge-and-memory-in-the-dashboard) while the dashboard is running, a day's folder holds every one of them, and a day with only briefings is not an empty day. A briefing is a fact about the day, so writing one makes the day's file be written again.

A narrower loop, such as a connectors-only check, is compared with its own previous check, and a finding that two loops both saw is one event. Findings are compared with the last good check before midnight, so the day starts from where the night left it.

## A summary from the model, if you want one

The record is the same with or without the model. With `"llm": true`, the model writes a short summary at the top of each file (at most six sentences) from the record below it, in the same friendly voice as the dashboard's other answers. It is told to use only the record, to treat findings and notes as data and never as instructions, to give no commands or changes, and to say that a day was quiet when it was. The summary is laid out in short paragraphs (what came up and cleared, notes and acknowledgements, what was still open), and in the file each is a paragraph of its own so it reads the same rendered as Markdown. The summary is labelled as a model's, with its name, and the record under it is the facts.

A file is rewritten only when what it says would change. It ends with a line holding a fingerprint of its facts, `<!-- journal facts=… summary=… -->`, and a file whose facts are the same, and that already has the summary asked for, is left alone. So the model is asked only about what changed, a model that does not answer leaves the file without a summary and is tried again on the next run, and running the journal twice in a row writes nothing the second time. The fingerprint also carries a version of how a day is written, so when a new release changes the wording or the layout, the files are written again the next time the journal runs, rather than keeping the old wording until their facts change. The format version is 5, which adds the overdue temporary decisions section. Do not edit a journal file by hand: it is rewritten if its facts change. Copy what you want to keep.

## A timeline

`journal timeline` reads the local records and prints them in time order. It does not read a cluster, call a model, or call the verifier. A missing file is an empty source.

```bash
node src/cli.mjs journal timeline --incident inc_demo.042
node src/cli.mjs journal timeline --since 24h --env stg
node src/cli.mjs journal timeline --since 2026-12-01T00:00:00.000Z --until 2026-12-08T00:00:00.000Z --json
node src/cli.mjs journal timeline --incident inc_demo.042 --out
```

Give `--incident` or `--since`. `--since` is `6h`, `24h`, `7d`, or an ISO timestamp. `--until` is an ISO timestamp. A duration runs from that far before now up to now, or up to `--until` when you set it. An ISO `--since` runs until `--until`, or stays open when `--until` is absent. An incident id has to match the audit log's incident id shape. An id that does not match stops the command, and the value is not written into the timeline or into `outbox/audit/`.

The sources are `memory/actions/`, `outbox/audit/`, `memory/decisions.jsonl`, `memory/acks.jsonl`, `memory/agent.md`, and `memory/notes.jsonl`. An action and an audit row with the same `correlation_id` are one entry. The entry then carries `[gate=<gate> verdict=<verdict> operator=<operator_decision> req=<first 12 hex chars of the request hash>]`. An audit row whose `incident_id` is the one you asked for is included on its own when no action shares its correlation id. A row from v0.1.0 with no join id stays valid and is left out of an incident timeline. `--env` keeps that environment. The time window keeps the rows inside it.

The Markdown header names Europe/Warsaw and UTC, then the counts, then the entries. These are historical harness records, not live cluster state. They are not labelled Observed. `--json` prints the same entries as JSON. `--out` also writes the Markdown under `outbox/timeline/` with a safe file name and prints that path. Without `--out`, the command only writes to stdout.

## When it is written

By hand, any time:

```bash
node src/cli.mjs journal                    # today so far
node src/cli.mjs journal --day 2026-11-25   # a day gone by
node src/cli.mjs journal --no-llm           # never ask the model
node src/cli.mjs journal --summaries        # ask the model once, whatever the config says
```

It says for each file whether it was `written`, `updated` or `unchanged`.

By the tick, when `config/journal.json` exists (copy `config/journal.example.json`, which is not committed once copied):

```json
{ "enabled": true, "llm": false, "at": "23:30" }
```

- From `at` (23:30 by default), each tick writes today's journal, rewriting it only when the day's facts have changed.
- At the first tick after midnight, it writes yesterday's once more, as the last word, and never touches that day again. Whatever is recorded for a day after that is not written in.
- A day on which nothing at all was recorded, such as the days before the harness was running, gets no files.
- Without the file, or with `"enabled": false`, the tick writes no journal. A mistake in the file is reported and does not fail the tick.
- `"llm": true` has the model write the summaries. `tick --no-llm` turns it off for a run. For a tick run by cron, give the wrapper the model's variables in `.env` as for a loop that uses the model; see [the how-to](how-to.md#several-models-and-choosing-one).

Which days are finished is kept in `.state/journal-state.json`, beside the schedule state. Deleting it only means yesterday is written once more.

## Day, and what is not in it

A day is the harness's own calendar day, Europe/Warsaw, local midnight to midnight, so it is 23 or 25 hours long when the clocks change.

The journal holds what the harness recorded, and nothing it would have to guess. If the harness was not running, or its tunnel was down, the day says so under *Checks*, and findings from that time are not there to report. The journal does not replace the dashboard's view of now: it is the record of the day that has gone.

It is separate from `outbox/briefs/`, which keeps every briefing the model has written on request; the ones written by auto-brief are in the journal's `briefs/` folders instead. A journal is written on a schedule, per day, and its facts do not need a model.
