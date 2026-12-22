# Triage and incidents

How the harness helps from the first warning to the lesson afterwards, what it deliberately leaves to you, and what it does not do yet. It reads and reports. It never changes a cluster.

## At a glance

| Stage | What helps | Where |
| --- | --- | --- |
| Detect | Loops run read-only checks on a clock, and alert when that loop's rule matches | [Loops](how-to.md#what-a-loop-is-and-how-to-add-one), [Alerts](how-to.md#alerts) |
| Triage | Findings grouped by cause, what is new, acknowledgements, the age of the last check | [Dashboard](how-to.md#open-the-local-dashboard) |
| Diagnose | A bundle for one cause, an agent in a terminal or a chat, a runbook with read-only checks | [Runbooks](runbooks.md), [Pi](pi.md) |
| Decide and act | The operator, through the write gate. The harness proposes and never acts. | [Write gate](../README.md#write-gate) |
| Communicate | Local drafts of replies from live facts, a short alert message | [Slack drafts](how-to.md#listen-to-slack-and-draft-a-reply) |
| Learn | Decisions, notes, flags and acknowledgements kept with the environment | [Knowledge](how-to.md#knowledge-and-memory-in-the-dashboard) |

## The flow

Green is built and in the repository. Amber with a dashed edge is proposed and not built. Blue is a person's judgement or action. The harness never takes a step in the blue boxes for you.

```mermaid
flowchart TD
    subgraph DETECT["1 · Detect"]
        cron["cron runs tick<br/>a loop is due on its own clock"]
        loops["a due loop reads one environment<br/>health, connectors, pods, disk, registry<br/>a disk forecast is a finding of health and disk"]
        follow["a follow-up of the same environment<br/>runs in this tick when the parent's rule matches"]
        lag["consumer lag, DLQ growth, partition health<br/>from a read-only Kafka client"]
        cron --> loops
        loops -->|rule matches| follow
        lag -.-> loops
    end

    report["a user report or a page<br/>you open the dashboard"]
    slackmsg["a Slack DM or @mention"]
    alert["alert: one short message to Slack, Teams or email<br/>when that loop's rule matches, new findings by default"]
    loops -->|rule matches| alert
    follow -->|rule matches| alert

    subgraph TRIAGE["2 · Triage"]
        card["dashboard card per loop<br/>causes grouped, new against old"]
        known{"what do you do<br/>with this cause?"}
        ack["acknowledge it, with a reason<br/>it still shows, and stops counting for 7 days, or 1 to 30"]
        open["open an incident<br/>owner, start time, timeline"]
        card --> known
        known -->|acknowledge| ack
        known -->|track it later| open
        ack -->|until it expires| card
    end
    alert --> card
    report --> card

    subgraph DIAGNOSE["3 · Diagnose, read only"]
        rb["runbooks --match finding<br/>Check steps, each through the write gate"]
        agent["hand one cause to an agent<br/>Copy, Dig, Pi, Claude, OpenCode"]
        found{"cause found?"}
        rb --> agent
        agent --> found
        found -->|"not yet, widen the check"| rb
    end
    known -->|investigate| rb

    subgraph ACT["4 · Decide and act, the operator only"]
        decide["decide from the runbook's Decide table"]
        change["make the change<br/>the gate holds it on ask, refuses it on read-only"]
        verify["the next check shows it resolved"]
        decide --> change
        change --> verify
    end
    found -->|yes| decide
    found -->|stuck| escalate["escalate to the owner of the system"]
    escalate --> decide
    verify -->|"still failing"| rb

    subgraph COMMS["5 · Communicate"]
        draft["Slack draft from live facts<br/>left for a person to send"]
        status["status update drawn from the timeline"]
    end
    slackmsg --> draft
    open -.-> status

    subgraph LEARN["6 · Learn"]
        record["record a note, a decision or a flag<br/>scoped to the environment"]
        skill["a flag becomes a skill<br/>memory accept"]
        writerb["you write the runbook<br/>in runbooks/"]
        summary["post-incident summary<br/>drafted from the timeline, edited by a person"]
        record --> skill
        record --> writerb
        record -.-> summary
    end
    verify -->|resolved| record
    rb -->|no runbook matches| record
    skill --> rb
    writerb --> rb

    classDef built fill:#e0f5ec,stroke:#0e9f6e,color:#0b3d2e
    classDef proposed fill:#fff4d6,stroke:#d9a400,stroke-dasharray:5 3,color:#4a3800
    classDef person fill:#eef1ff,stroke:#3d5afe,color:#1a2370
    class cron,loops,follow,alert,card,ack,rb,agent,verify,draft,record,skill built
    class lag,open,status,summary proposed
    class report,slackmsg,known,found,decide,change,escalate,writerb person
```

How to read it:

- **Detect to triage.** A due loop reads one environment. When its rule matches, it sends the alert and the card shows the cause. A disk forecast is a finding of the health or disk check, so it is paged only when that loop's alert matches the line. A user report is you opening that card. A Slack DM or @mention becomes a draft beside the card, not a card of its own.
- **The choice on a cause.** Acknowledge it, and that cause stops counting toward the card's colour until the acknowledgement expires. Or investigate it: the runbook and the agent start from the card. Opening an incident, with an owner and a timeline, is proposed, and neither of those waits on it.
- **The loop inside diagnose.** A cause that is not found, or a fix that does not hold, goes back to the runbook's Check with a wider look, not forward to a guess. A stuck diagnosis is handed to the owner of the system, who then decides. A finding with no runbook is a flag, recorded while you are still diagnosing.
- **Only a person crosses into act.** The harness proposes and reads. The change, and the decision to make it, are the operator's, through the write gate.
- **What is learned.** A note, a decision, or a flag can be written during the incident, and again after the next check shows the cause resolved. `memory accept` turns a flag into a skill. You write a runbook yourself, in `runbooks/`.
- **What is proposed.** Reading consumer lag and partition health through a read-only Kafka client, an incident that ties the pieces into one timeline, and the status update and post-incident summary drawn from that timeline. Everything in green exists today.

## 1. Detect, before anyone is paged

Cron runs `tick` often enough for the shortest loop, and `tick` runs the loops that are due. A loop with no `every` or `dailyAt` of its own uses its environment's `healthEvery`, 15 minutes unless that environment says otherwise. A loop reads one environment: the whole health check by default, or a narrower `check` (`connectors`, `pods`, `disk`, `registry`) that can run more often.

- **Disk is the early warning.** A broker volume "projected below the 20% minimum in 3 h" is a finding while there is still time to plan a resize or a rebalance. It is a straight-line forecast from the last few hours, and says nothing when the data does not fit a line. It belongs to the `health` and `disk` checks, not to a loop of its own, so it is paged only when that loop's alert matches the line.
- **A deeper look when something breaks.** A loop with `after` runs right after another loop of the same environment, in the same tick, when the parent's rule matches. The default is something new (`new-findings`). It takes the same `when`, `match`, `min`, and `cooldown` as an alert. For example, a connectors check follows the health check when a connector starts failing.
- **Be told, without watching.** `alert` sends a short message to Slack, Teams or email when the loop's rule matches. `when` is `new-findings` by default, `findings` for every current match, or `unread` when the environment cannot be read. A pattern and a minimum count narrow it, and a cooldown (an hour unless you set one) stops a repeat.
- **A briefing waiting for you.** Turn on auto-brief on the dashboard (every 5 minutes to once a day) and the state briefing is written by itself whenever something has changed, and kept in the journal for the day. It runs while the dashboard does.
- **An alert is built from findings only.** No model words go into a page or a channel.

## 2. Triage: what is wrong, how big, is it new

Open the dashboard. Each loop is a card, named for its environment, with the colour and the number that matter first.

- **Causes, not lines.** Thirty-four failing connectors are usually a few causes. Findings that fail the same way share a group, and causes that differ only in a quoted field name share a row: "same error, 4 different fields".
- **New against old.** Each check is compared with the previous one that read the cluster. `+2 new`, `1 resolved`, or `no change since 06:45`. A connector that keeps failing the same way is not new when its task id changes.
- **Known things stay quiet.** **Acknowledge** a cause with a reason and an owner. The cause still shows, and it stops counting toward the card's colour, so a known problem cannot hide a new one. Seven days is the default. You can set 1 to 30. When it expires, that cause counts again.
- **A briefing, on request.** **Brief the state** at the top of the page has the model write a few sentences on all the environments from what the cards show: which needs a look first, what is new, what is old or unreadable. It is labelled as a model's, and marked *state has changed since* once the checks move on. The cards stay the facts.
- **How old is the picture.** The last check's time is on the card, and a loop that has not run in twice its interval is marked overdue. An environment that cannot be read is shown as an incident, not as healthy.
- **Narrower loops do not replace the picture.** A connectors-only check is a card of its own and never stands for the environment, and is not counted twice in the headline.

If you use the Slack source, a DM or an @mention is answered with a local draft. When the message names exactly one environment, the draft is built from a live read of that environment. A message that names none, or more than one, is still drafted, with the reason and no cluster read. Nothing is sent: a draft stays in `outbox/` until you review it. The draft does not become a card. The card stays the last health or tick run.

## 3. Diagnose

- **One cause, handed on.** **Copy** puts a bundle on the clipboard. **Dig**, **Pi**, **Claude** and **OpenCode** start an agent with it as the first prompt. The bundle holds the cause, the environment and its trust, the affected objects with namespaces, the error stack, and what you have already recorded for that environment: decisions, notes, and a model-written brief while it still matches the records. The agent starts with what you knew, not from nothing.
- **A procedure for the finding.** `node src/cli.mjs runbooks --match "<finding line>"` finds the runbook and prints its read-only checks. Each runbook says how to confirm the finding, how to read the result, what the operator would change, and what to record. If none applies, the answer is to say so and flag the gap.
- **The first reads, in one call.** `node src/cli.mjs diagnose --cluster <env> --finding "<finding line>"` runs the Check commands of that runbook that need nothing filled in, one after another, and prints every receipt under Observed and every step it left out under Not checked. `--symptom <ksre:symptom/...>` runs the reads the verifier names for a symptom, and `--runbook <name>` and `--plan <file.json>` choose the plan directly. Each step passes the write gate and the verifier first, no model is asked, and `--dry-run` shows the plan without running it. See [The diagnose command](pi.md#the-diagnose-command).
- **What a report counts as observed.** With `--cite`, a report lists each required collector that was not read as `Insufficient live evidence — run <read-only check> first`. A live pod read that answered counts as `ksre:collector/inspect-broker-health`. To count the reads of a `diagnose --symptom` run as well, keep its `--json` output in a file and pass `--diagnose-file <file.json>` to `triage --cite` or `health --cite` for the same environment. Only a step that exited 0 counts, and a collector nothing read stays on its abstention line. See [Evidence labels](verifier.md#evidence-labels).
- **Reads only.** Pi and Claude Code run every command through the write gate before it executes. A secret, a shell chain, `exec` and a write are refused or held according to the environment's trust. OpenCode starts through a launcher that refuses unless every environment is read-only, and shims put the gate in front of `kubectl`, `helm` and the Kafka tools. That is a boundary, not a hook, and it leaves gaps (a command by path, MCP servers, the reply), so keep OpenCode to reads. Started without the launcher, nothing stops it. See [OpenCode](opencode.md).
- **The model helps with words, not facts.** It can restate a report and brief the state of the environments. With the Knowledge beta turned on in `config/dashboard.json`, it can also draft a note about a finding and write a brief of what is recorded. Each is a draft you accept, and each is labelled as written by a model.

## 4. Decide and act

The harness does not act on a cluster, and no trigger or alert can make it. A runbook puts every change under *Change (operator only)*. On an `ask` environment the gate holds it for your confirmation, and on a `read-only` one it refuses it. If an agent proposes a change, it is yours to decide.

## 5. Communicate

- An alert is one short message: what matched, how many, which loop. It already went out in Detect, when that loop's rule matched. It is not a step you take after triage.
- A Slack draft is the reply to a DM or an @mention. When the message names one environment it is built from a live read, and it is left for you to send. It is not produced by opening an incident.
- A bundle is scrubbed of tokens and webhook URLs before it leaves the harness, but read it before you share it.

## 6. Learn

During and after, record what you learned, so the next incident starts further along:

- Notes, flags, proposals, skills and runbooks are looked after on the Knowledge page (a beta; see [the how-to](how-to.md#the-knowledge-page)): put a note away when it stops being true, or promote it to a decision or a skill idea.
- Each day's record is written for you: the [journal](journal.md) in `outbox/journal/<day>/` lists, per environment and for all of them, what came up, what cleared, what was acknowledged and noted, and what was still open when the day ended.
- A **decision** for a choice about architecture or infrastructure, with the reason.
- A **note** for an environment or a finding, scoped to that environment so it travels with that environment's causes.
- A **flag** when the harness lacks a check or reports one wrongly. `memory accept` turns that flag into a skill. A missing procedure is yours to write as a runbook in `runbooks/`. A flag does not write one.
- With the Knowledge beta on (`config/dashboard.json`, off by default), **Tidy notes** and **Write a brief** keep the record usable as it grows. The records themselves are written from the CLI either way.

## What it does not do yet

| Gap | Today |
| --- | --- |
| **No incident object.** Findings, notes, reports and agent sessions are not tied into one timeline with a start, an owner and an end. | The action log, the reports in `outbox/` and your notes hold the pieces. Reconstruct from them. |
| **No consumer lag, DLQ growth or partition health.** These are often the first symptoms users report. They need a Kafka client, which the harness does not run. | Read them from a trusted Kafka client outside the harness. Runbooks say so under *Not checked*. |
| **No handover or post-incident summary.** | The daily [journal](journal.md) is the record of each day, with an optional model summary. Nothing drafts a text for one incident across days. |
| **15-minute granularity.** Cron is the heartbeat. | A fast-moving problem can run ahead of it. Run `health --cluster <name>` or press ↻ for a read now. |
| **Alerts leave the machine only if the webhook is there.** Cron does not load `.env`. | Without the webhook the alert is still written to `outbox/`, and the log says the send was skipped. |

## Getting it working

1. Update the checkout that cron runs to the current `main`. A loop's `check`, `after` and `alert`, and a model on a tick, need the new code.
2. Copy `config/schedules.example.json` to `config/schedules.json` and edit it. `node src/cli.mjs loops` lists the loops and checks them without touching a cluster.
3. Give cron's environment the webhook for any channel an alert names.
4. Copy the runbooks you want from `examples/runbooks/` into `runbooks/` and put your own names and owners in. `node src/cli.mjs runbooks` checks them.
5. Set up the agents you use (`config/debug.json` for Pi, `config/claude.json`, `config/opencode.json`), and pick a model on the dashboard if you want the model's help.

## Webhook intake

The receiver is off unless you configure it. A signed Grafana or PagerDuty delivery, or an Alertmanager delivery over HTTPS, can start one local read-only triage without an incident file. What the alert says is the claim. What the harness read is Observed. Provider status is not a verified recovery. Consumer lag stays unverified when offsets were not read, including when every pod is healthy. The receiver does not remediate, run a runbook, or change the provider. See [Webhooks](webhooks.md).
