# Chat intake

An on-call engineer can opt in to one dedicated Slack alert channel from a laptop. `chat-intake listen` opens outbound connections only: no port, no tunnel, no public address. When Grafana, PagerDuty or Alertmanager posts there, the harness asks that provider's own API about the alert. A firing alert the API confirms, and that a local rule maps to one cluster and one namespace, starts the same read-only triage as a [webhook](webhooks.md). Anything else is listed as unverified for a person to look at, and no cluster is read.

What has been checked on a real Slack workspace, and what has not, is under [What is verified](#what-is-verified). Intake through a real Grafana or a real PagerDuty has not been verified.

It is off unless `config/chat-intake.json` sets `enabled` to true. A missing file, or `enabled` false, prints that intake is off and exits 0 without a connection or a DNS lookup. It never posts, edits or deletes a message, it does not call a model, and it does not run a runbook.

## Set it up

### 1. The Slack app

Create an app for this one purpose in your own workspace, as an internal app. The app that posts the alerts has to be a different app from the one that reads them. Do not reuse the app behind `SLACK_TOKEN` or the outbound webhook. Turning on Incoming Webhooks adds the `incoming-webhook` scope to that app. Intake then refuses to start, because the bot token has a scope other than the one history scope. This manifest has everything it needs for a public channel:

```yaml
display_information:
  name: kafka-sre-intake
features:
  bot_user:
    display_name: kafka-sre-intake
    always_online: false
oauth_config:
  scopes:
    bot:
      - channels:history
settings:
  event_subscriptions:
    bot_events:
      - message.channels
  socket_mode_enabled: true
  token_rotation_enabled: false
```

For a private channel, use `groups:history` and `message.groups` instead.

| Token | Scope | Used for |
| --- | --- | --- |
| App-level token (`xapp-`), from Basic Information | `connections:write` | Opening the Socket Mode connection |
| Bot token (`xoxb-`), from OAuth & Permissions | `channels:history` for a public channel, `groups:history` for a private one | Checking the workspace and reading the channel |

Slack names the scopes of a token in the `x-oauth-scopes` header. When that header is there, intake refuses to start with any other scope, so a token that can post is refused. When Slack leaves it out, intake prints that the scopes were not checked and goes on. Then only your app settings keep the token from posting. Leave token rotation off: intake does not refresh a token.

Invite the app to the alert channel. Use a channel that only alert integrations post to, because every other message there becomes a line to review.

### 2. The alert message

The harness needs to know which alert a message is about. PagerDuty messages carry an incident link, and that is enough. The default Alertmanager and Grafana messages name no exact alert, so add one line for each alert to the message template. The line is the same for both products:

```text
{{ range .Alerts }}kafka-sre-alert {{ .Status }} {{ .Fingerprint }} {{ .StartsAt.Format "2006-01-02T15:04:05.999999999Z07:00" }}
{{ end }}
```

In Alertmanager:

```yaml
receivers:
  - name: slack-alerts
    slack_configs:
      - channel: "#kafka-alerts"
        text: |-
          {{ range .Alerts }}kafka-sre-alert {{ .Status }} {{ .Fingerprint }} {{ .StartsAt.Format "2006-01-02T15:04:05.999999999Z07:00" }}
          {{ end }}
```

In Grafana, put the same text in the Slack contact point under Optional Slack settings, Text Body, with your own text above it if you want. The full start time matters: it is how a Slack message and a webhook for one alert become one occurrence.

A line has to match exactly, with nothing before or after it. A line that does not, or two lines that give one fingerprint different values, makes that alert unverified. The status word is a hint only. The provider API decides.

### 3. The config

Intake reads three config files, and all three have to be there before the first start. Copy the examples. Leave out the copy of a file that you have already, because `cp` replaces it:

```bash
cp config/chat-intake.example.json config/chat-intake.json
cp config/webhooks.example.json config/webhooks.json
cp config/clusters.example.json config/clusters.json
```

The examples hold invented names. Put your own integrations and rules into `config/webhooks.json`, as described under [Webhooks](webhooks.md#turn-it-on), and your own clusters into `config/clusters.json`, as described under [Point at a cluster](how-to.md#point-at-a-cluster). The `cluster` of a rule is the `name` of an environment in `config/clusters.json`. Its `namespace` is the namespace of that environment, or of one of its Kafka Connect clusters. A rule with another cluster or namespace does not stop the start, but its alerts are unverified.

The integrations and the rules that map an alert to a cluster come from `config/webhooks.json`, so one alert is one occurrence whichever way it arrives. The receiver does not have to run, and its `enabled` can stay false. If you use an integration for chat only, give it `"webhook": false`. It then needs no `secretEnv`, and the receiver has no route for it:

```json
{
  "integrations": [
    {
      "id": "alertmanager-orders",
      "provider": "alertmanager",
      "webhook": false,
      "rules": [{ "labels": { "service": "orders" }, "cluster": "demo", "namespace": "kafka" }]
    }
  ]
}
```

In `config/chat-intake.json`, put in your own values, take out every source and publisher whose integration is not in `config/webhooks.json`, and set `enabled` to true:

| Key | What it is |
| --- | --- |
| `enabled` | `true` turns intake on. The example has `false` |
| `sources[].integration` | An integration id from `config/webhooks.json` |
| `sources[].baseUrl` | Where that provider's API is. `https`, or `http` on this machine |
| `sources[].tokenEnv` | The variable that holds a read-only credential. Optional for Alertmanager |
| `slack.workspaceId` | The workspace (`T…`). The bot token must belong to it. Every workspace ID that Slack puts in a message or an event has to be this one |
| `slack.appTokenEnv`, `slack.botTokenEnv` | The two variable names. They must differ |
| `slack.channels[].id`, `type` | The channel ID (`C…` or `G…`), and `public` or `private` |
| `slack.channels[].publishers[]` | The integration, and the bot ID (`B…`), app ID (`A…`) or both that post for it |
| `catchUp` | `maxPages` (10 pages of 200), `maxAgeHours` (72), `everyMinutes` (5) |

The file holds variable names and never a value. `SLACK_TOKEN`, `SLACK_REFRESH_TOKEN`, `SLACK_WEBHOOK_URL`, `TEAMS_WEBHOOK_URL`, `EMAIL_TO`, and any webhook signing secret are refused as names. So is one name for Slack and a source, or for two providers. Before the first request, the values are compared as well: intake refuses to start when two of its own variables hold one value, when one holds the value of a variable listed here, or when a source variable holds a Slack token. It names the variables and never prints a value. To find a publisher's IDs, open its app details in Slack for the app ID. A bot ID is in the message JSON of the integration's own posts.

Give each source the least it needs:

- Alertmanager: whatever your proxy asks for, sent as a bearer token.
- Grafana: a service account with the Viewer role. On open source Grafana 11.5.2 an administrator can assign Viewer, Editor, or Admin. A Viewer service account can read alert instances: `GET /api/alertmanager/grafana/api/v2/alerts` returned 200 and an empty list. Open source Grafana has no access-control role list (`GET /api/access-control/roles` returned 404), so `alert.instances:read` is not a role an administrator can pick.
- PagerDuty: a read-only REST API key.

### 4. Run it

It needs a Node with a built-in WebSocket, which Node 22 and later have by default. Without one it says so and connects to nothing. The three files of step 3 have to be there.

```bash
export SLACK_INTAKE_APP_TOKEN='replace-me'
export SLACK_INTAKE_BOT_TOKEN='replace-me'
export GRAFANA_READ_TOKEN='replace-me'
export PAGERDUTY_READ_KEY='replace-me'
node src/cli.mjs chat-intake listen
```

Ctrl-C stops it. A listener owns its cursor file and its review file until it stops. A second one that names either file, also through a symbolic link or as its other file, is refused at start with a message that names the file. To run two listeners, give each its own `--cursors` and `--review`. They can share `--state`. A listener that finds another owner in one of its lock files stops with an error and writes nothing more to the two files.

## What it prints

| Word | Meaning |
| --- | --- |
| `investigated` | Confirmed and firing. One triage ran, and the report is in `outbox/webhooks/` |
| `duplicate` | This occurrence is already stored, and nothing was read again |
| `recorded` | The provider's status was saved. No cluster was read |
| `late` | The occurrence was already resolved and was not reopened |
| `unverified` | Not confirmed. The reason follows, and a person has to look |
| `gap` | A stretch of the channel that was not read. Check it by hand |

`node src/cli.mjs chat-intake review` prints the unverified notifications and the gaps again. It reads the two files one after the other, so with a running listener they can be a moment apart. An unverified notification is not an incident: it is never written to `.state/webhooks.json`, and `runbooks preview`, `replay` and `execute` do not accept it.

## What is confirmed, and how

| Provider | Request | It counts when |
| --- | --- | --- |
| Alertmanager | `GET <baseUrl>/api/v2/alerts` | One alert has that fingerprint and start, and its state is `active` |
| Grafana | `GET <baseUrl>/api/alertmanager/grafana/api/v2/alerts` | The same |
| PagerDuty | `GET <baseUrl>/incidents/<id>` | The answer is that incident. Its status and times are used |

Labels, service, status and the claim in the report come from that answer, never from the message. A redirect is not followed. A silenced alert, an alert the API does not list, and an API that is not configured or does not answer all stay unverified. An API that refuses the credential (401 or 403), or has no alert list at `baseUrl` (404), leaves the alert unverified at once, and it is not asked again.

If the API is down, rate limited or gives an answer that cannot be read, the alert is shown as unverified at once and asked about again for an hour. Each alert has its own deadline, on disk. It is kept through a restart, it does not need the message to be there still, and it does not hold up later messages. After the deadline there is one last try, unless the source still asks to be left alone, and the alert is settled. An alert whose message got older than `maxAgeHours` meanwhile, for example because the listener was off, is settled as unverified without another try. When a source fails, all alerts for it wait at least a minute, or as long as `Retry-After` says.

A waiting alert belongs to the publisher and the provider that were checked when its message arrived. If the config pins another bot, app or provider at the next start, the alert is settled as unverified (`publisher-changed`), and neither the provider nor a cluster is asked. At most 5,000 alerts of one channel wait at a time. One more is listed as unverified (`too-many-waiting`) and is not tried again.

A PagerDuty incident that someone acknowledged before the harness read the message is recorded and not triaged, as with the webhook.

**A resolution in Slack is confirmed for PagerDuty only.** Alertmanager and Grafana drop a resolved alert from their API, and an absent alert may as well have been lost in a restart. So their resolved message is shown as unverified and the stored occurrence keeps its last status. Only the webhook records that resolution, and only when webhook intake is enabled. A PagerDuty resolution is the provider's word and is stored with verified recovery no.

It is recorded from Slack only when PagerDuty posts it as a new top-level message. PagerDuty may instead edit its first message or reply in the thread when someone acknowledges or resolves the incident. Intake ignores both, so the stored status then stays as it was until a webhook or a later top-level message.

## What is not an alert

These read no cluster and ask no provider: a post by a person, whatever name it uses; a post by a bot or app that is not pinned; a message with a workspace ID, bot ID or app ID that contradicts another one or the pinned one; a thread reply; an edited message; a shared or forwarded message; quoted text, also as plain `>` lines; a link preview; a format it does not know. Text in a message cannot choose a cluster, a command, a URL or a runbook. The harness's own posts, joins and topic changes are ignored without a line to review. A message of a pinned publisher with a text from a harness report in it, such as a line that starts with `# Triage `, is not read as an alert and is listed (`own-report`).

The preview of an unverified message has no invisible or control characters. Links, email addresses and mentions are removed, and the rest is cut to 240 characters. The text of a post that is not from a pinned publisher is not stored at all.

## What is withheld

Text from Slack and from a provider can hold a credential. Intake checks each field by itself, as it came, before it is joined to another one, cut, cleaned of links, printed or written. The fields that are shown are the preview of an unverified message, the summary, the description and the alert name of an alert, and the title of a PagerDuty incident. One that may hold a credential is replaced as a whole with this sentence:

```text
Text withheld because it may contain a credential. Check the original alert at its source.
```

No link from the message is added to it. The other fields, the status, the times and everything that was read from the cluster stay. A description without a credential stays, without its links and up to 240 characters together with the summary. The sentence does not count against that. The other labels are compared with the rules in the config and go nowhere else.

There is one more check at the way out. Every line that intake prints, every report and failure packet and every error it ends with is checked string by string, whatever field a string came from. When only the part after the first colon of a line is unsafe, the part before it stays.

The workspace, channel and message IDs, the integration IDs and the keys made of them are no text. The words in them mean nothing, so a workspace ID that ends in `TOKEN` is an ordinary one. They are compared only with the values of the credentials that this machine is configured with, each one alone and the whole key as it is written. They are needed again later, so nothing is ever put in their place. What has a credential in it is refused:

- A message with one in its bot ID or app ID is listed as unverified (`sensitive-origin`), and one with an unsafe alert ID or start too (`sensitive-id`). It does not wait, and the provider is not asked. Who posted a message is compared with the config first.
- A provider answer with an unsafe ID or time is listed as unverified (`sensitive-answer`). Nothing is stored and no cluster is read.
- A new message whose Slack ID has the value of a configured credential in it is refused. A warning says so, without the ID. The ID is written nowhere, no provider is asked and no cluster is read. It is not listed for review, so check the channel by hand. The cursor stays where it is until a later message moves it on.
- The listener does not start when the path of `--state`, `--cursors`, `--review` or `--outbox`, or an ID, a cluster or a namespace of the config, or a key or a fixed text that intake writes into its files, such as a field name, a reason or the sentence above, contains one. The message names the option and the variable. A placeholder such as `LOCAL_LLM_API_KEY=local` counts as a credential here too, so unset it or choose a longer one.

The cursor file and the review file can be older than a credential. At each start, before the first request and before it writes one of its files, the listener checks everything in both of them with the credentials that are configured now. When the value of one stands in an ID, a key, a time or a text there, the listener does not start:

```text
Chat intake did not start. The cursor file contains the value of GRAFANA_READ_TOKEN. Nothing was changed. Give GRAFANA_READ_TOKEN another value and start again.
```

Both files stay as they are, byte for byte, and the message shows neither the value nor the ID. A real token does not stand in an ID, so look for a placeholder or a very short value in that variable first. Correct it and start again: the listener goes on from the same place, with the alerts that waited and the messages that came in the meantime. When the value has to stay, move both files away. The listener then starts from now, so check the channel by hand for what came since the last start.

A credential can also stand in the present time, or in an ID that intake makes from the time, such as the first cursor of a channel or the end of a gap. Then the listener does not start, or stops with such a message before it writes that ID. The files are as they were last written.

A preview and the alert ID of a review row are text. When one of them looks like a credential and is not a configured one, it is withheld at the next write. Copies of the files that you made, and rows that are already in the occurrence store, are not checked.

The report of a webhook stays as it is. When chat intake finds one in a folder whose path is unsafe, it does not print the path.

These are found, each one alone in a field, as plain text and inside JSON strings:

- A name such as `password`, `token`, `api_key`, `secretKey`, `KAFKA_PASSWORD`, `authorization` or `ssl.keystore.password` with `=` or `:` and anything after it, with or without quotes, also in a connection string or the query of a URL, and also when the name stands in Markdown, brackets or a tag, as in `*Password*: X` or `user[password]=X`.
- A flag such as `--token`, `--password`, `--client-key` or `--kubeconfig`, with one or two dashes and a name of any length, and anything after `=`, a space, a tab or a line break.
- A `Bearer` value of any length. What follows `Bearer` is taken for one, whatever signs it has, unless it is a word of this list in small letters: `a`, `after`, `again`, `also`, `an`, `and`, `are`, `as`, `at`, `auth`, `been`, `before`, `but`, `by`, `can`, `did`, `does`, `error`, `expired`, `failed`, `failure`, `for`, `from`, `had`, `has`, `header`, `if`, `in`, `invalid`, `is`, `it`, `key`, `may`, `missing`, `must`, `needs`, `next`, `no`, `nor`, `not`, `now`, `of`, `on`, `only`, `or`, `realm`, `scheme`, `should`, `so`, `still`, `that`, `the`, `then`, `this`, `to`, `token`, `tokens`, `until`, `user`, `value`, `was`, `were`, `when`, `which`, `will`, `with`. The word can have a sign such as a comma or a bracket behind it, or a period when another sentence follows. A word that has eight characters together with its period is withheld in any case. So `Bearer token expired` stays, and `bearer channel`, `Bearer Token expired`, `Bearer token.` at the end of a text and `Bearer token` as the whole text are withheld. What a server asks with stays after `Bearer` and `Basic`: `realm`, `scope` or `error` with an equals sign and a value in double quotes, as in `Bearer realm="kafka"`. Without the quotes it is withheld, as in `Bearer error=invalid_token`, which the scrubber hides too. `OAUTHBEARER` is a mechanism of Kafka, so ordinary words can follow it. A value behind it is found when it stands in quotes, has a digit in it, ends in an equals sign or is a run of two or more signs with one of `+`, `/`, `~` and `_` among them, such as `+/+/`, and not when it has letters and signs but no digit, or when a sign or another word stands alone before it.
- A `Basic` value of any length: Base64 for a text with a colon, in UTF-8 or Latin-1, also when it was cut. A pair that is not encoded, as in `Basic name:password`, and a word with `=` behind it are found as well. So `Basic authentication failed`, `Basic PodMonitor` and `a basic 5-minute check` stay. A few ordinary words decode to such a text and are withheld after `Basic`, such as `oil` and `Interzone`.
- A second value glued on with a comma and no space, as in `password=a,b`. A comma with a space after it does not do this. `pwd=`, `password1=`, `password=[redacted],X`, a sentence `the password is X` when the next word is not only small letters, a name and a value in typographic quotes, a flag and its value as two items of a list (`["--password", "X"]`), and a query `?sig=` whose value has eight or more characters. A JSON string that holds a line break and then closes. `authorization` at the start of a text, when the next word is not only small letters and no `=` or `:` follows. A Redis address with an empty user whose password has a comma and a slash, as in `redis://:9092,M/x@db`. A JSON object whose name is a credential, such as `KAFKA_PASSWORD`, and whose value is the secret. A field of a webhook report that may hold a credential is withheld as a whole, before it is joined or cut, and a clean field beside it stays. A configured signing secret that is whole only once the claim sits beside the provider sentence is replaced in that sentence, and the words around it stay, because it was not inside one field. Chat intake still withholds that whole field.
- A name, a token or a password of any length before the `@` of a URL, a name and a password also without a scheme, as in `//name:password@host`, and webhook links of Slack and Microsoft, also without `https://`.
- JSON Web Tokens: Base64 for a JSON object, a dot, claims of any length, another dot, and a signature of any length or none.
- Tokens of Slack, Grafana (`glsa_`, `glc_`), GitHub and AWS, `sk-` keys, `ws://` and `wss://` addresses, and PEM blocks, also with only one of their two lines. A token is found inside a longer word too, except that no letter can stand before `sk-`, `xapp-`, `xwfp-` and the start of a JSON Web Token.
- The value of every variable that the chat config names, of every webhook signing secret, of every variable that `config/llm.json` names, and of `SLACK_TOKEN`, `SLACK_REFRESH_TOKEN`, `SLACK_WEBHOOK_URL`, `TEAMS_WEBHOOK_URL`, `JIRA_API_TOKEN` and `LOCAL_LLM_API_KEY`, whatever it looks like and however short it is. With a credential of two or three characters, many ordinary texts are withheld. When a credential has a colon and a space in it, a printed or reported line with a withheld text also loses what stands before its first colon.

Everything that a triage from chat reads from the cluster is checked in the same way, such as the message of an event, the trace of a connector task and a version. A text that may hold a credential becomes `Text withheld because it may contain a credential. Read it in the cluster.` The names of pods, containers, connectors and the objects of events are checked too, after they were used to find the resources of the alert, and an unsafe one becomes `(name withheld)`. The status and the reason beside it stay, so the finding stays. When `kubectl` itself fails with such a text, the report says `Check the local kubectl error` and which kind of failure it was.

For a preview, one word that names a credential or a file that holds one is enough, such as `password`, `token`, `kubeconfig` or `client-key`, even when the rest is harmless. In the fields of a confirmed alert such a word alone changes nothing, and neither does an ordinary link or a mention.

Limits:

- A name and its value in two different fields are found when the fields are shown side by side. Then both are withheld.
- Not found: `password => "X"`, a user name in a URL with a slash in it, a password in a URL that starts with a number and a slash, because that reads as a port, as in `redis://:123/SECRET@db`, text that is encoded in another way than JSON, and names that the scrubber leaves alone on purpose: `tokens`, `token-expiry`, `secretName`, `--max-tokens`, `--tokens`, and `--access-key X` with a space. `the password is set` stays, because the next word is only small letters. In the preview and in the fields of an alert, an `http` or `https` link is removed in any case. In a cluster message it stays.
- Also not found: a user name or a token alone before an `@` without a scheme, as in `//X@host`, a user name with a space in it before the `@` of a URL, a password there that begins with a space or with a number and a space, also with a sign such as `!` or `.` between them, a name with more behind the word, as in `KAFKA_PASSWORD_OLD=X` or `secret_id=X`, other names such as `passcode` and `AccountKey`, a tag such as `<password>X</password>`, a flag whose two dashes became one long dash, and `pass=`. A link with an invisible character inside `https://` is not removed from a description.
- An ordinary text can look like one of the forms. `Topic reset-password: lag 500`, `failed to fetch token: not found`, `Invalid credentials: SASL login failed`, `flag --token has been deprecated` and `{secret="demo"}` are withheld, because the scrubber hides what follows such a name. So is a link that an `@` follows without a space or a slash between them, as in `https://grafana.example.com,owner=team@example.com`, and a name that has `sk-` and later a digit in it, as in `demo-sk-orders-consumer-7d9f8b6c5-abcde`. `Bearer authentication failed` is withheld as well: the scrubber takes every word of eight characters there for a value.
- Some tokens have a least length, because their first letters also stand in ordinary words. The scrubber has the same ones: 20 characters after `ghp_` and the other GitHub prefixes and after `sk-`, 16 after `glsa_` and `glc_`, and exactly 16 after `AKIA` and `ASIA`. An `sk-` key has a digit or a capital in it. A shorter one is not found.
- A field over 200,000 characters is withheld without being read. So is one with JSON inside JSON more than eight times, and one with more than 32 starts of a JSON Web Token that cannot be read.
- A report that a webhook alone started withholds each field that may hold a credential, in the same way, and a clean field beside it stays. The alert stays at the provider. When chat intake finds that report, it does not write it again and does not copy its text.

## Sleep, restarts and limits

The channel history decides what was handled. A live event only says there is something to read. Each channel has one cursor: how far its history was read. It moves over a message in the same write that records which alerts of it still wait for a source. A process that dies reads the message again, and an alert the store already has from that message is not checked or triaged again. An event is acknowledged once the ID of its message is on disk as announced.

History is read at start, after each reconnect, when the machine wakes, and every `everyMinutes`. If one page fails, nothing from that read is handled and the cursor stays. The first start begins at that moment and does not replay older messages.

When Slack answers with a rate limit, its deadline for that method is written to disk. No request for the method goes out before it, for any channel, after a wake, after a failed try or after a restart.

A gap is printed and stored when a stretch of history was not read:

- It is older than `maxAgeHours`, and the channel was not read to its end since then. A message that Slack announced and that got older than that before it was read is such a gap as well.
- It is longer than `maxPages`.
- Slack says the workspace has limited history (`is_limited`). Slack does not say which messages it left out, so the stretch is from the cursor to the oldest message it showed.
- Slack announced a message, and it is still not in the history a minute later, or only the mark of a deleted message is there.

## Files

| File | What it holds |
| --- | --- |
| `.state/webhooks.json` | Confirmed occurrences, shared with `webhooks serve` |
| `.state/chat-intake.json` | For each channel the cursor, the gaps, the alerts that wait for a source and the announced messages. Also the times before which Slack and the sources are not asked |
| `.state/chat-review.json` | The last 500 unverified notifications |

Every file that chat intake writes, and what keeps two processes apart:

| File | Lock | Two processes with the same file |
| --- | --- | --- |
| Cursor file and review file | `<file>.listener.lock`, until the listener stops | The second listener is refused. While the first one starts or stops, the second waits for up to 12 seconds |
| Occurrence store | `<store>.lock`, for a read, a merge and a rename. `runbooks execute` takes the same one for its last check | They take turns |
| A cursor or review file that another process uses as its store | `<file>.lock`, while the listener first reads it, checks it and creates a missing one | One of the two stops. When another live process keeps that lock, the listener waits for about 20 seconds, also after Ctrl-C |
| Report in `outbox/webhooks/` | `<store>.<20 hex characters>.lock`, during the triage. The name of the lock comes from the alert, and the name of the report from its occurrence, so the two can differ | With one store, a finished report is used again. Webhook-only processes with different `--outbox` folders can triage one alert twice, as in 0.4.0. Processes with different stores do not see each other's rows or locks, so give them different `--outbox` folders as well: in one folder they can take over or replace each other's reports |
| Failure packets in `outbox/failures/` | None, as in 0.4.0 | The last one stays. Two environments can have the same name there, and then the JSON and the Markdown file can come from different ones |
| Temporary files (`.tmp`), lock files and `.lock.takeover-` files beside these | A new name each time, or a file that only one process can create | A holder touches its lock every second. A temporary file that a dead process left is not removed |

A report stays when its alert turned out to belong to no occurrence, and then no row names it.

Any of the three files can be a symbolic link, also one whose target or folder does not exist yet. Links are followed first, and the file behind them is read, locked and written. The link stays. Links that lead in a circle, and any other error on the way, stop the command with a message. A file in the middle of a path is an error too, as in `file.json/../x.json`. Two hard links to one file are not recognized as one file, and a link must not be pointed elsewhere while a process runs.

The cursor file and the review file cannot have a name that the harness gives to its own files: one that ends in `.lock`, `.tmp` or `.claim`, holds `.lock.takeover-`, or is a report's 20 hex characters and `.md`. A listener refuses it at start, also behind a link. The store may have any name, as in 0.4.0.

`webhooks serve` and `chat-intake listen` can run at the same time, also with different `--outbox` folders. A short file lock guards the shared store, and a second lock for each alert, beside the store, keeps two processes from triaging one occurrence twice. Once chat intake has handled an occurrence, its recorded report counts wherever it was written.

A lock that belongs to a live process on this machine is never taken over, however long that process is silent. A second process waits for a limited time and then gives up without writing: the receiver answers 500, so the provider sends the alert again, and the listener tries the alert again a minute later. There is one exception, for webhooks only: when the state folder cannot be written, the receiver still triages and writes its report, and takes its lock beside the report instead. Receivers with different `--outbox` folders do not keep each other from a second triage then, and neither do a receiver that can write the state folder and one that cannot. No row is stored. The lock of a dead process is replaced at once, and an empty or cut-off lock file after ten quiet seconds. A file that has the name of one of these locks and holds anything else is never removed. A listener that is starting stops with that message. One that is running prints it and tries the alert again a minute later, `runbooks execute` stops with that message, and the receiver answers 500. A lock file that cannot be read is not removed either. `.state/loop.lock` is not covered: the scheduled loops replace whatever they find under that name, so give no state file that name. Keep the state files on a local disk that supports hard links, because one machine cannot tell whether a process on another one is alive.

Containers that share the state folder but not their process ids are not protected. One of them sees the process of the other as dead and takes its lock. Run `webhooks serve` and `chat-intake listen` in one process id namespace. On Windows the start time of a process is not known, so a lock left by a dead process stays when its process id is in use again.

A process that needs more than one lock takes them in this order:

1. The listener locks, `.state/chat-intake.json.listener.lock` and `.state/chat-review.json.listener.lock`, in the sorted order of the files behind any links. So two listeners with swapped files do not wait for each other. A listener keeps both until it stops. One that cannot get the second gives up the first.
2. The lock for one alert, `.state/webhooks.json.<20 hex characters>.lock`. The receiver and the listener keep it during a triage.
3. The state lock of `runbooks execute`, `.state/runbook-executor.json.lock`.
4. The loop lock, `.state/loop.lock`. The receiver and the listener never take 3 or 4, and `runbooks execute` never takes 1 or 2. After the command, `execute` takes 3 once more to save the result, while it still has 4. That cannot deadlock, because nobody waits for the loop lock: when it is taken, the run stops.
5. The store lock, `.state/webhooks.json.lock`. It always comes last. Whoever holds it takes no other lock, reads no cluster and sends no request. There is one exception. A listener takes `.state/chat-intake.json.lock` and, while it has that one, `.state/chat-review.json.lock`, for the moment it first reads both files, checks them and creates a missing one. No other process waits for one of the two while it has the other. A process that was told to use one of them as its store has then written it, and the listener stops, or it finds the file of the listener and does not write.

If a lock never goes away, remove it by hand:

1. Stop `webhooks serve`, `chat-intake listen` and any other process that uses these state files, also in containers.
2. Look at the `pid` and `host` in the lock file and check that this process is gone, or is a program that has nothing to do with the harness. If you cannot tell, leave the file.
3. Delete only the files that end in `.lock` or have `.lock.takeover-` in their name, next to the state files: `.state/webhooks.json.lock`, `.state/webhooks.json.<20 hex characters>.lock`, `.state/chat-intake.json.lock`, `.state/chat-review.json.lock`, `.state/chat-intake.json.listener.lock` and `.state/chat-review.json.listener.lock`. Never delete the `.json` files or `.state/loop.lock`, which belongs to the scheduled loops.
4. Start the processes again.

## Revoke access

1. Stop the listener and set `enabled` to false.
2. In the Slack app settings, under Basic Information, revoke the app-level token.
3. Under OAuth & Permissions, revoke the tokens, or uninstall the app from the workspace. Either one ends the bot token.
4. Delete the Grafana service account token and the PagerDuty API key.
5. Unset the variables.

A running listener stops with an error when Slack refuses its token.

## Rehearse it

This runs the real command against a local Slack and local provider APIs, with a stub `kubectl`. It needs a built-in WebSocket as well, which Node 22 and later have by default, and none of the config files:

```bash
node tests/fake-chat.mjs
```

It posts nine [fixtures](../fixtures/chat) and ends with `exit 0, 3 reports, 9 kubectl reads, secrets in output or state: no`. To point a listener of your own at a stand-in, set `slack.loopbackApiUrl`. It takes only `http` on `127.0.0.1` or `[::1]`.

## Live smoke check

Do this once with your own workspace before you rely on it. Use a non-production channel and an environment whose trust is `read-only`.

1. Start the listener. Expect `first start` and `Connected to Slack.`
2. Post a new message by hand in the channel, not in a thread. Expect `unverified`, not from the pinned publisher.
3. Fire a test alert that maps to the test environment, and check that it arrives as a new top-level post. Expect `investigated` and one report.
4. Let it repeat. Expect `duplicate`.
5. Put the laptop to sleep, fire a different alert, and wake it. Expect that alert to be handled once.
6. Resolve a PagerDuty incident and look at how it shows up in Slack. If PagerDuty makes a new top-level post, expect `recorded`, provider status resolved. If it edits its first post or replies in the thread, expect no `recorded` line and the old status.
7. Run `chat-intake review` and look for gaps.

## What is verified

Tested with fixtures, on loopback: the parsing, the pinning, the confirmation rules, deduplication with the webhook (also as two real processes), catch-up, rate limits, reconnects, and a process killed between the acknowledgement and the triage.

Tested on `79a6a06`. CI passed with no skips: [2384 of 2384](https://github.com/aywengo/kafka-sre-harness-local/actions/runs/51582113637). A Kind cluster with Strimzi, a real Alertmanager and a stand-in for Slack produced one report that named the pod and the cause. The same alert through Slack and the webhook was triaged once. Every cluster call was a read.

After the release, on a real Slack workspace and a real Alertmanager: the listener connected with `channels:history` as its only bot scope. A message without an alert line was left for manual review. An alert that Alertmanager confirmed was triaged once, and its repeat was a duplicate. That run's cluster had no Kafka, so it did not test a diagnosis.

Not tested live:

- A Slack message from someone other than the configured publisher. Only the fixtures cover it.
- Alertmanager posting to Slack by itself. The checked run posted the test messages through a Slack webhook.
- Catch-up after a laptop sleeps. The tests move the clock.
- Intake through a real Grafana or a real PagerDuty.
- Whether PagerDuty posts an acknowledgement or a resolution as a new message, an edit or a thread reply in your workspace.
- The layout of a real PagerDuty Slack message. Intake expects a link of the form `https://<subdomain>.pagerduty.com/incidents/<ID>`.
- Real Grafana and PagerDuty API answers. The fixtures follow their published formats and source code.

## Decisions

1. **WebSocket.** Intake uses the WebSocket built into Node and adds no dependency. Without one it refuses before it connects.
2. **Credentials.** An app-level token and a bot token with one history scope, each in its own variable, apart from `SLACK_TOKEN` and outbound delivery. Provider credentials are separate again.
3. **One occurrence store.** `.state/webhooks.json` holds confirmed occurrences only, under the same integration identity for both ways in. Cursors and unverified notifications have their own files. The store lock is not the loop lock and is never held while a cluster is read.
4. **Confirmation.** One read-only GET to a base URL from the local config, with no redirects. Absent, silenced, ambiguous or unavailable is unconfirmed, never resolved.
5. **Unverified notifications.** For manual review only, withheld when they may hold a credential, and kept where no runbook command looks.
6. **Credentials in a text.** A field from chat or from a provider that may hold one is withheld as a whole. Hiding only the value needs to know where it ends, and a text with several quoted values can be read in more than one way. See [What is withheld](#what-is-withheld).

The start time rule for Alertmanager and Grafana has three parts:

1. Both start times are read as RFC 3339 with at most nine fractional digits. Their APIs print milliseconds and cut the rest, so a value with nothing below a millisecond matches when the message, cut the same way, is equal. It is never rounded. A value with more digits has to match in full.
2. Two alerts with one fingerprint in that millisecond are unverified.
3. A stored occurrence for the same provider, integration, fingerprint and target in that millisecond keeps its id, resolved or not. The two rules below say when a message or a webhook belongs to it.

**Two webhook starts in one millisecond.** A webhook is signed and carries every digit, so a different start below a millisecond is a different occurrence.

- A webhook goes to the row that recorded its start, or to the row whose id has its digits, unless another webhook start is recorded there. An occurrence that chat intake stored from a message without digits below the millisecond (`...123000000Z`) accepts one webhook start with other digits, while it is the only one in its millisecond. The start is recorded beside it.
- Any other webhook start gets its own row, status, report and triage. When chat intake has touched an occurrence in that millisecond, all rows there become `conflicting`, because nobody can say which start the chat message was about. This happens before the triage of the second start reads the cluster, and it is not undone.
- A conflicting occurrence authorizes nothing. `runbooks preview`, `replay` and `execute` refuse it, also with an approval from before the conflict, and `execute` checks again right before it starts a step. That last check and the claim of the step happen under one hold of the store lock. A conflict that was stored first stops the step, and the approval is not used up. One that comes after the claim stops the steps after it. Handle both by hand. `webhooks lookup` prints the conflict.
- The incident id of a stored occurrence never changes. A second start with the same digits as the id of a chat occurrence that another webhook claimed gets an incident id that ends in `:second-start`, and a report of its own.
- Occurrences stored by 0.4.0, and webhook starts in a millisecond that chat intake never touched, do not conflict and behave as before.

**A chat message beside a stored occurrence.** The provider's API confirms the millisecond. Digits below it are only the message's word, so they never change a stored row or stop its runbook steps.

- A message joins the only occurrence of its millisecond when its digits are those of the id or of the recorded webhook start, or when it has none below the millisecond.
- With other digits, with several occurrences there, or with a conflicting one, the message is unverified (`ambiguous-occurrence`), and no cluster is read. This also holds for a second chat message.
- When the provider does not list the alert, the store is read again after its answer, so a start that was stored in the meantime counts.
- If another start was stored while the message was being triaged, the message is unverified (`ambiguous-after-triage`). The report stays in `outbox/webhooks/` and belongs to no occurrence.

**The scrubber.** Agent notes and what is read from a cluster hide the value and keep the text around it. A webhook report withholds a field that may hold a credential, and a clean field beside it stays. A note that clearly contains a credential is not saved, and the draft stays. A hand-edited note that still contains one is withheld when a bundle, a journal, a timeline or a prompt reads it, with a pointer to `memory/agent.md`, and the file is left as it is. All of it uses `src/scrub.mjs`. Chat intake and a webhook report use it as one of the signs that a field has to be withheld.

- Every rule looks at the same text and marks what it would hide. All marks are merged and hidden. No rule sees text that another rule changed.
- The rules of 0.4.0, in their old order, are one of the inputs. So nothing is shown that 0.4.0 hid.
- A name or a credential flag is looked for apart from its value. Where a quote can close one string or open the next, both readings are marked, and the rest of the line stays. It can close one when a space, a comma or a closing bracket follows, and the quotes before it on the line are odd in number or the last of them stands where a string begins. Before `&`, `|`, `<`, `>`, `:`, `.` and `/>` only the second sign counts. When a hidden value took the quote that this depends on, the closing quote is hidden as well: `https://hooks.slack.com/x,"name secret=" pod=demo-0` becomes `[redacted] secret=[redacted] pod=demo-0`. A value in escaped quotes, as in JSON inside a string, ends at its own closing quote, down to three strings deep.
- What starts inside a value that is clearly closed ends with it. In `{"cmd":"tool --token 'a --password b'","pod":"demo-0"}` the second flag does not take the pod. When the first quote of the value can also close a string, a quote inside that is not closed can still hide the rest of the line: `url="a;",password=" x --token 'y" pod=demo-0` loses the pod.
- Two settings side by side, each in its own quotes, lose both secrets and keep what follows, as in `url="jdbc:demo;password=": password="a b" pod=demo-0`. The texts that can be read in two ways are listed with their reasons in `tests/fixtures/scrub/two-settings.mjs`.
- Apart from what 0.4.0 hid, the rest of the line is hidden only when a name or a flag opens a quote that is not closed on that line. A quote after a backslash does not close a value, so `--kubeconfig "C:\kube\" next` counts as not closed. A private key with no end is hidden up to the next quote or the end of its line, because no line of a key holds a quote.
- Scrubbing a scrubbed text changes nothing. For that, a space follows the hidden value of a flag when something is joined to it: `--password="a",orders` becomes `--password=[redacted] ,orders`. The same goes for an authorization value whose quotes are hidden with it.
- A text that still changes after twelve rounds is replaced as a whole. Only a text built for it does that.

These stay:

- The value of a flag goes up to the next space when it has no quotes of its own, or when it is in escaped quotes and holds no space. In JSON on one line that takes the fields after it: `{"cmd":"tool --password abc","pod":"demo-0"}` becomes `{"cmd":"tool --password [redacted]`.
- The body of a private key that is split over several strings, as in `["-----BEGIN PRIVATE KEY-----","MIIE..."]`.
- The later lines of a quoted value that is not closed. A JSON string that closes on a later line is hidden.
- What follows a comma that has a space, a semicolon, a quote or a closing bracket in a value without quotes, and what is joined to a quoted value, as `b` in `password="a"b`. A comma with no space hides the next value, as `b` in `password=a,b`. In `--password="a",orders` a space is written on purpose, and `orders` stays. In `--client-key A,client_secret: B` both values are hidden, because each has its own name.
- `password => "X"` stays. `pass=` stays. `the password is set` stays, because the next word is only small letters.

Microsoft Teams is not supported yet. The core in `src/chat-intake.mjs` holds nothing about Slack messages, so an adapter that polls can use it.
