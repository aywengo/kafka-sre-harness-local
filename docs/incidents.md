# Triage and incidents

How the harness helps from the first warning to the lesson afterwards, what it deliberately leaves to you, and what it does not do yet. It reads and reports. It never changes a cluster.

## At a glance

| Stage | What helps | Where |
| --- | --- | --- |
| Detect | Loops run read-only checks on a clock, and alert when something new appears | [Loops](how-to.md#what-a-loop-is-and-how-to-add-one), [Alerts](how-to.md#alerts) |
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
        cron["cron tick, every 15 min"]
        loops["loops read one environment each<br/>health, connectors, pods, disk, registry"]
        forecast["disk forecast<br/>projected below the minimum in N hours"]
        follow["follow-up loop runs after its parent<br/>finds something new"]
        lag["consumer lag, DLQ growth, partition health<br/>from a read-only Kafka client"]
        cron --> loops
        loops --> forecast
        loops --> follow
        lag -.-> loops
    end

    report["a user report, a page,<br/>or a Slack message"]
    alert["alert: one short message to Slack, Teams or email<br/>only for new findings, or an unreadable environment"]
    loops --> alert
    forecast --> alert
    follow --> alert

    subgraph TRIAGE["2 · Triage"]
        card["dashboard card per loop<br/>causes grouped, new against old"]
        known{"known and<br/>acknowledged?"}
        ack["acknowledge with a reason and an owner<br/>quiet for 7 days"]
        open["open an incident<br/>owner, start time, timeline"]
        card --> known
        known -->|yes| ack
        known -->|no| open
    end
    alert --> card
    report --> card

    subgraph DIAGNOSE["3 · Diagnose, read only"]
        rb["runbooks --match finding<br/>Check steps, each through the write gate"]
        agent["hand one cause to an agent<br/>Copy, Dig, Pi, Claude, OpenCode"]
        found{"cause found?"}
        rb --> agent
        agent --> found
        found -->|"no, widen the check"| rb
    end
    open --> rb

    subgraph ACT["4 · Decide and act, the operator only"]
        decide["decide from the runbook's Decide table"]
        change["make the change<br/>the gate holds it on ask, refuses it on read-only"]
        verify["the next check shows it resolved"]
        decide --> change
        change --> verify
    end
    found -->|yes| decide
    found -->|"stuck"| escalate["escalate to the owner of the system"]
    escalate --> decide
    verify -->|"still failing"| rb

    subgraph COMMS["5 · Communicate"]
        draft["Slack draft reply from live facts<br/>left for a person to send"]
        status["status update drawn from the timeline"]
    end
    open --> draft
    open -.-> status

    subgraph LEARN["6 · Learn"]
        record["record a note, a decision or a flag<br/>scoped to the environment"]
        newrb["a flag becomes a runbook or a skill"]
        summary["post-incident summary<br/>drafted from the timeline, edited by a person"]
        record --> newrb
        record -.-> summary
    end
    verify -->|resolved| record
    newrb --> rb

    classDef built fill:#e0f5ec,stroke:#0e9f6e,color:#0b3d2e
    classDef proposed fill:#fff4d6,stroke:#d9a400,stroke-dasharray:5 3,color:#4a3800
    classDef person fill:#eef1ff,stroke:#3d5afe,color:#1a2370
    class cron,loops,forecast,follow,alert,card,ack,rb,agent,verify,draft,record,newrb built
    class lag,open,status,summary proposed
    class report,known,found,decide,change,escalate person
```

How to read it:

- **Detect to triage.** Loops feed alerts and the dashboard. A person's report enters at triage too, because a symptom a user sees is as good a start as a finding.
- **The loop inside diagnose.** A cause that is not found, or a fix that does not hold, goes back to the runbook's Check with a wider look, not forward to a guess. A stuck diagnosis is handed to the owner of the system, who then decides.
- **Only a person crosses into act.** The harness proposes and reads. The change, and the decision to make it, are the operator's, through the write gate.
- **What is proposed.** Reading consumer lag and partition health through a read-only Kafka client, an incident that ties the pieces into one timeline, and the status update and post-incident summary drawn from that timeline. Everything else in green exists today.

## 1. Detect, before anyone is paged

Cron runs `tick` every 15 minutes, and `tick` runs the loops that are due. A loop reads one environment: the whole health check by default, or a narrower `check` (`connectors`, `pods`, `disk`, `registry`) that can run more often.

- **Disk is the early warning.** A broker volume "projected below the 20% minimum in 3 h" is a finding while there is still time to plan a resize or a rebalance. It is a straight-line forecast from the last few hours, and says nothing when the data does not fit a line.
- **A deeper look when something breaks.** A loop with `after` runs right after another one, in the same tick, when that one finds something new. For example, a connectors check follows the health check when a connector starts failing.
- **Be told, without watching.** `alert` sends a short message to Slack, Teams or email only when findings cross a threshold: `new-findings` by default, narrowed by a pattern, with a cooldown. `when: "unread"` tells you the environment cannot be read at all.
- **An alert is built from findings only.** No model words go into a page or a channel.

## 2. Triage: what is wrong, how big, is it new

Open the dashboard. Each environment is a card with the colour and the number that matter first.

- **Causes, not lines.** Thirty-four failing connectors are usually a few causes. Findings that fail the same way share a group, and causes that differ only in a quoted field name share a row: "same error, 4 different fields".
- **New against old.** Each check is compared with the previous one that read the cluster. `+2 new`, `1 resolved`, or `no change since 06:45`. A connector that keeps failing the same way is not new when its task id changes.
- **Known things stay quiet.** **Acknowledge** a cause with a reason and an owner, and it stops colouring the environment for seven days, so a known problem cannot hide a new one.
- **How old is the picture.** The last check's time is on the card, and a loop that has not run in twice its interval is marked overdue. An environment that cannot be read is shown as an incident, not as healthy.
- **Narrower loops do not replace the picture.** A connectors-only check is a card of its own and never stands for the environment, and is not counted twice in the headline.

If you use the Slack source, a message that names exactly one environment is answered with a local draft built from a live read. Nothing is sent: a draft stays in `outbox/` until you review it.

## 3. Diagnose

- **One cause, handed on.** **Copy** puts a bundle on the clipboard. **Dig**, **Pi**, **Claude** and **OpenCode** start an agent with it as the first prompt. The bundle holds the cause, the environment and its trust, the affected objects with namespaces, the error stack, and what you have already recorded for that environment: decisions, notes, and a model-written brief while it still matches the records. The agent starts with what you knew, not from nothing.
- **A procedure for the finding.** `node src/cli.mjs runbooks --match "<finding line>"` finds the runbook and prints its read-only checks. Each runbook says how to confirm the finding, how to read the result, what the operator would change, and what to record. If none applies, the answer is to say so and flag the gap.
- **Reads only.** Pi and Claude Code run every command through the write gate before it executes. A secret, a shell chain, `exec` and a write are refused or held according to the environment's trust. OpenCode is advisory only, so keep it to reads.
- **The model helps with words, not facts.** It can restate a report, draft a note about a finding, and write a brief. Each is a draft you accept, and each is labelled as written by a model.

## 4. Decide and act

The harness does not act on a cluster, and no trigger or alert can make it. A runbook puts every change under *Change (operator only)*. On an `ask` environment the gate holds it for your confirmation, and on a `read-only` one it refuses it. If an agent proposes a change, it is yours to decide.

## 5. Communicate

- An alert is one short message: what matched, how many, which loop.
- A Slack draft is built from live facts and left for you to send.
- A bundle is scrubbed of tokens and webhook URLs before it leaves the harness, but read it before you share it.

## 6. Learn

During and after, record what you learned, so the next incident starts further along:

- A **decision** for a choice about architecture or infrastructure, with the reason.
- A **note** for an environment or a finding, scoped to that environment so it travels with that environment's causes.
- A **flag** when the harness lacks a check or reports one wrongly, which can become a skill. A missing procedure is a flag for a runbook.
- **Tidy notes** and **Write a brief** keep the record usable as it grows.

## What it does not do yet

| Gap | Today |
| --- | --- |
| **No incident object.** Findings, notes, reports and agent sessions are not tied into one timeline with a start, an owner and an end. | The action log, the reports in `outbox/` and your notes hold the pieces. Reconstruct from them. |
| **No consumer lag, DLQ growth or partition health.** These are often the first symptoms users report. They need a Kafka client, which the harness does not run. | Read them from a trusted Kafka client outside the harness. Runbooks say so under *Not checked*. |
| **No handover or post-incident summary.** | Everything needed is recorded, but nothing drafts the "what happened, what we did, what we learned" text. |
| **15-minute granularity.** Cron is the heartbeat. | A fast-moving problem can run ahead of it. Run `health --cluster <name>` or press ↻ for a read now. |
| **Alerts leave the machine only if the webhook is there.** Cron does not load `.env`. | Without the webhook the alert is still written to `outbox/`, and the log says the send was skipped. |

## Getting it working

1. Update the checkout that cron runs to the current `main`. A loop's `check`, `after` and `alert`, and a model on a tick, need the new code.
2. Copy `config/schedules.example.json` to `config/schedules.json` and edit it. `node src/cli.mjs loops` lists the loops and checks them without touching a cluster.
3. Give cron's environment the webhook for any channel an alert names.
4. Copy the runbooks you want from `examples/runbooks/` into `runbooks/` and put your own names and owners in. `node src/cli.mjs runbooks` checks them.
5. Set up the agents you use (`config/debug.json` for Pi, `config/claude.json`, `config/opencode.json`), and pick a model on the dashboard if you want the model's help.
