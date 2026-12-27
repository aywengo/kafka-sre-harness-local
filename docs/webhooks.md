# Webhooks

An on-call engineer can receive Grafana Alerting, PagerDuty Webhooks V3, and Prometheus Alertmanager on this machine. The receiver is off unless a config file sets `enabled` to true. A delivery is authenticated, then mapped by local rules to one cluster and one namespace. A firing occurrence runs the existing read-only triage. The engineer does not write an incident file, paste the alert into chat, or start a health check by hand.

`incidents/example-lag.json` stays the rehearsal fixture. A webhook does not replace it.

The raw body is not passed to `triage --file`, not logged, and not followed when it contains a URL. Alert text does not choose a command, a credential, a model, or a delivery destination. The receiver does not remediate, run a runbook, or change provider state. Provider status is the provider's word. It is not a verified recovery. Offsets are not read, so consumer lag stays unverified even when every pod is healthy.

Run one `webhooks serve`. The occurrence store `.state/webhooks.json` is shared with [chat intake](chat-intake.md), and both can run at once: a short file lock guards the store, and a lock for each alert, beside the store, keeps two processes from triaging one occurrence twice. Neither is the loop lock. When the state folder cannot be written, the receiver still writes its report and takes the lock beside the report, so receivers with different `--outbox` folders can each triage the same alert, and no row is stored. The store can be a symbolic link, also one whose target does not exist yet: the file behind it is used and the link stays. An occurrence that chat intake stored first can keep an id that differs from the webhook's start below a millisecond, and a second webhook start in that millisecond makes both conflicting. A conflicting occurrence authorizes no runbook step. See [the start time rule](chat-intake.md#decisions).

## Turn it on

Copy [the example](../config/webhooks.example.json):

```bash
cp config/webhooks.example.json config/webhooks.json
```

The example includes Alertmanager, so the receiver is HTTPS. Create the certificate and key before you set `enabled` to true. The example already names `config/certs/webhook.pem` and `config/certs/webhook.key`. An enabled Alertmanager integration with either path empty does not listen.

```bash
mkdir -p config/certs
openssl req -x509 -newkey rsa:2048 -keyout config/certs/webhook.key -out config/certs/webhook.pem -days 365 -nodes -subj /CN=localhost -addext subjectAltName=DNS:localhost,IP:127.0.0.1
```

Set `enabled` to true only after those two files exist. `host` is `127.0.0.1` or `::1`. `port` defaults to 8788. Port 4173 is refused, because that is the dashboard.

Each integration names its secret with `secretEnv`. The example uses `GRAFANA_WEBHOOK_SECRET`, `PAGERDUTY_WEBHOOK_SECRET`, and `ALERTMANAGER_WEBHOOK_TOKEN`. The file stores the name, not the value. Export the values in the shell that starts the receiver. An enabled integration with an empty variable does not listen, and the message names the integration.

```bash
export GRAFANA_WEBHOOK_SECRET='replace-me'
export PAGERDUTY_WEBHOOK_SECRET='replace-me'
export ALERTMANAGER_WEBHOOK_TOKEN='replace-me'
node src/cli.mjs webhooks serve --config config/webhooks.json --clusters config/clusters.json
```

When the file is missing, or `enabled` is false, the command prints that the receiver is off and exits 0. When it is listening, stdout names the loopback host and port and says the dashboard is not this port.

A rule belongs to the integration that authenticated the delivery. For Grafana and Alertmanager, a rule matches when every label on the rule equals the alert's label. The alert may have more labels. A rule with no labels matches every alert on that integration, so leave the labels empty only when that contact point is dedicated to one cluster and namespace. Two rules that name the same cluster and namespace are one target. More than one target is ambiguous. An unknown cluster, or a namespace that is not the environment's namespace or a configured Kafka Connect namespace, is refused. The response gives the reason. The cluster is not read.

An integration with `"webhook": false` is an identity and its rules for chat intake only. It needs no `secretEnv`, and the receiver has no route for it.

PagerDuty matches `service.id` to `serviceIds`. An empty list is refused when the config is loaded. It does not match every service.

Only `alertname` and the label keys named on that integration's rules are kept. Other labels are dropped, including a label that looks like a command, a model, or a delivery target.

## Grafana

Point the contact point at:

`https://127.0.0.1:8788/webhooks/grafana/<integration id>`

The example id is `grafana-orders`. Use the contact-point HMAC secret as `GRAFANA_WEBHOOK_SECRET`. Grafana signs the raw body with HMAC-SHA256 and sends the hex digest in `X-Grafana-Alerting-Signature`. Also send `X-Grafana-Alerting-Signature-Timestamp`, ten unix seconds. The signed bytes are the timestamp, a colon, and the raw body. The default allowed skew is 300 seconds (`maxSkewSeconds`, from 30 to 3600). A missing signature, a bad signature, or a stale timestamp is rejected before any cluster read.

Each alert is handled on its own. `firing` starts one triage for that fingerprint and start instant. The instant is stored as fixed-width UTC with nine fractional digits, so lexicographic order matches chronological order. `2021-10-12T09:51:03.157076+02:00` is `2021-10-12T07:51:03.157076000Z`. Equivalent instants collapse: `Z`, `.000Z`, `.000000000Z`, and an offset of the same moment are one occurrence. A different sub-millisecond start stays a different occurrence. More than nine fractional digits is refused. A value that is not a bounded RFC 3339 timestamp is refused before any cluster read. `resolved` records provider status on the same occurrence and does not read the cluster. A firing event for an occurrence that is already resolved does not triage and does not write a report. A different instant is a new occurrence and can start another investigation.

## PagerDuty

PagerDuty's cloud cannot call loopback. A reverse proxy on a reachable host may forward only `/webhooks/` to `https://127.0.0.1:8788`. No other path is forwarded. Port 4173 stays closed.

Point the subscription at:

`https://<reachable-host>/webhooks/pagerduty/<integration id>`

The example id is `pagerduty-orders`. The secret is the subscription secret, used as UTF-8. PagerDuty sends `X-PagerDuty-Signature` as one or more comma-separated `v1=` HMAC-SHA256 hex digests of the raw body. Any one match is accepted, which is how a rotated secret still verifies. There is no timestamp check.

`incident.triggered` starts triage when that event is allowed to apply and the report is not already written. `occurred_at` is stored as the same fixed-width UTC instant. Comparison uses a strict earlier-than check. At an equal instant, firing does not replace a recorded status, an acknowledgement replaces firing, and a resolution wins over a trigger or an acknowledgement, in either arrival order. Replaying an event id leaves the occurrence as it was. `incident.acknowledged`, `incident.unacknowledged`, and `incident.resolved` are recorded against `event.data.id`. They do not read the cluster. The receiver keeps each event id and its `occurred_at`. An older event does not replace a newer status. A delayed trigger still writes a missing report and leaves a newer acknowledgement unchanged. A trigger later than the recorded status is applied even when the report is already written, and that trigger does not investigate again. An unacknowledgement at that same later instant is the status in either arrival order. The event time moves only when the status is applied, so a skipped report cannot hide that unacknowledgement. A firing event after resolution does not triage, does not write a report, and does not point the occurrence at a report that was never written. Resolved stays resolved. A new incident id can start another investigation. Any other `event_type` is ignored and changes nothing.

## Alertmanager

Alertmanager is authenticated with HTTPS and a bearer token. Create the certificate in [Turn it on](#turn-it-on) before startup, and keep `tls.certFile` and `tls.keyFile` pointed at those files. An enabled config that includes an Alertmanager integration and an empty certificate path does not listen. A request that is not TLS is rejected even when the bearer is correct. When Alertmanager is not on this machine, use the same proxy and only the `/webhooks/` prefix.

Point Alertmanager at:

`https://127.0.0.1:8788/webhooks/alertmanager/<integration id>`

The example id is `alertmanager-orders`.

```yaml
receivers:
  - name: kafka-sre
    webhook_configs:
      - url: https://127.0.0.1:8788/webhooks/alertmanager/alertmanager-orders
        http_config:
          authorization:
            type: Bearer
            credentials: "<the token>"
          tls_config:
            ca_file: /path/to/the/receiver/cert.pem
            server_name: localhost
```

The token is the value of `ALERTMANAGER_WEBHOOK_TOKEN`. It is one line, 1 to 256 characters, from `A-Z`, `a-z`, `0-9`, `.`, `_`, `~`, `+`, `/`, and `-`. The header is `Authorization: Bearer <token>`.

The body is webhook version 4. Each alert uses its own status, so one group can mix firing and resolved. `truncatedAlerts` above zero is stored on each occurrence in that delivery and printed on the report. The omitted alerts are not fetched. A firing alert is triaged once per fingerprint and start instant, using the same UTC normalization as Grafana. Resolved only records provider status.

## Test delivery

Start `webhooks serve`, then post a fixture. `deliver` reads the host, port, and certificate from the same config, signs the body with the environment secret, and trusts `tls.certFile` as the CA. It does not turn certificate checks off. The host must be loopback.

```bash
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/grafana-firing.json --integration grafana-orders
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/pagerduty-triggered.json --integration pagerduty-orders
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/alertmanager-firing.json --integration alertmanager-orders
```

Verify all three. The first post of each fixture prints `200` and `"action":"investigated"`. Grafana and PagerDuty are signed. Alertmanager is HTTPS with the bearer. A second post of the same firing fixture does not triage again.

A 200 response has one result per alert. `investigated` means a report was written. `duplicate` means that occurrence already had one. `recorded` means provider status was saved and the cluster was not read. `late` means the occurrence was already resolved and was not reopened. `rejected` means the alert did not map to one target. `verifiedRecovery` is false on every result.

## Look up a report

```bash
node src/cli.mjs webhooks lookup --source grafana --id abc123fingerprint
node src/cli.mjs webhooks lookup --source pagerduty --id QDEMO123
node src/cli.mjs webhooks lookup --source alertmanager --id amfingerprint01
```

`--source` is `grafana`, `pagerduty`, or `alertmanager`. For Grafana and Alertmanager, `--id` is the alert fingerprint. For PagerDuty it is the incident id. The output lists each occurrence, its incident id, the cluster and namespace, the provider status, `verified recovery: no`, the report path, and whether the group was truncated. A line `webhook start` gives the exact start the webhook sent when the occurrence id, which chat intake can set, has another one. The incident id is `<provider>:<occurrence id>`. No match exits 1. Two occurrences that share that id are not one trusted lookup. A cluster alone selects a row when that leaves exactly one. The caller can also name the integration and the namespace. Zero rows or several rows is not a match, and a file that only carries a status is not an occurrence.

The firing report is `outbox/webhooks/<20 hex characters>.md`. State is `.state/webhooks.json`. The report is written to a temporary file and renamed into place, so a partial write is not a finished report. Each alert in a group is saved before the next alert runs. A retry, a repeated notification, or a process restart finds the finished report and does not triage again. If the report was renamed and the state write failed, a later mapped event for that occurrence, including a resolution, records the finished report and does not read the cluster again. Lookup shows the latest provider status. The report file stays the snapshot from the firing triage, so a later resolved notification does not rewrite it.

## HTTPS without exposing the dashboard

The dashboard listens on `127.0.0.1:4173` and has no webhook route. Leave it there. The receiver binds `127.0.0.1:8788` (or another free loopback port) and refuses 4173.

When the config includes Alertmanager, the receiver itself is HTTPS. Create the certificate before startup. A reverse proxy may route only `/webhooks/` to `https://127.0.0.1:8788`, using the receiver certificate as the upstream CA and `localhost` as the server name. It does not route `/`, and it does not route anything to port 4173. Do not publish port 4173, and do not send `/webhooks/` to the dashboard. Plain HTTP to the receiver fails Alertmanager authentication, because the check is the TLS socket and not only the bearer token.

Grafana and PagerDuty use the same HTTPS port when a certificate is configured. Their check is still the HMAC.

## What a report means

What was reported is the claim: the alert name and the summary or description, or the PagerDuty title, with links removed. Observed is the harness read of the Kafka resource, the pods, and the events for the cluster and namespace the rule named. For a lag alert, Not checked says offsets were not read. Healthy pods do not confirm the lag the alert claims.

Webhook and confirmed Slack reports use the scrubbed alert name first, then the claim. Consumer lag selects `consumer-lag`, under-replication selects `strimzi-health`, and a broker down selects `pod-not-ready`. Healthy and unmatched alerts show `Playbook: none`. These labels change the report only. The same read-only checks run in the mapped namespace.

A truncated group adds the count the provider omitted. Those alerts are not retrieved.

The receiver does not call the runbook executor. A later, separate command can match a runbook to the normalized incident. Matching does not run a step. See [Runbook execution](runbook-executor.md).

## Fixtures

The files in [fixtures/webhooks](../fixtures/webhooks) are offline. A hostile marker, URL, and command-shaped label sit in fields the receiver must drop.

| Fixture | What it covers |
| --- | --- |
| [grafana-firing.json](../fixtures/webhooks/grafana-firing.json) | Signed firing alert. Labels that name a cluster, a namespace, a command, a model, or a delivery target are dropped. The summary is the claim. |
| [grafana-resolved.json](../fixtures/webhooks/grafana-resolved.json) | The same fingerprint and start time, resolved. Records provider status and does not read again. |
| [grafana-firing-again.json](../fixtures/webhooks/grafana-firing-again.json) | The same fingerprint with a new start time. A new occurrence. |
| [grafana-mixed.json](../fixtures/webhooks/grafana-mixed.json) | One firing alert and one resolved alert in one group. |
| [grafana-truncated.json](../fixtures/webhooks/grafana-truncated.json) | `truncatedAlerts` is 2. The omitted alerts are not fetched. |
| [grafana-nomatch.json](../fixtures/webhooks/grafana-nomatch.json) | No rule matches. No cluster read. |
| [grafana-ambiguous.json](../fixtures/webhooks/grafana-ambiguous.json) | Service `orders` plus severity `page` matches both example rules. No cluster read. |
| [grafana-partial.json](../fixtures/webhooks/grafana-partial.json) | One alert matches and one does not. Only the match is triaged. |
| [grafana-schema-words.json](../fixtures/webhooks/grafana-schema-words.json) | The claim talks about a schema. The report shows `Playbook: none` and makes no registry request. |
| [malformed.txt](../fixtures/webhooks/malformed.txt) | Not JSON. |
| [pagerduty-triggered.json](../fixtures/webhooks/pagerduty-triggered.json) | `incident.triggered` for service `PDEMO1`. |
| [pagerduty-acknowledged.json](../fixtures/webhooks/pagerduty-acknowledged.json) | Acknowledgement of incident `QDEMO123`. |
| [pagerduty-resolved.json](../fixtures/webhooks/pagerduty-resolved.json) | Resolution of the same incident. |
| [pagerduty-new.json](../fixtures/webhooks/pagerduty-new.json) | A second incident id, which can start another investigation. |
| [pagerduty-unknown.json](../fixtures/webhooks/pagerduty-unknown.json) | An event type the receiver does not act on. |
| [pagerduty-missing-type.json](../fixtures/webhooks/pagerduty-missing-type.json) | No `event_type`. |
| [pagerduty-nomatch.json](../fixtures/webhooks/pagerduty-nomatch.json) | A service id that no rule lists. |
| [alertmanager-firing.json](../fixtures/webhooks/alertmanager-firing.json) | One firing alert. Requires HTTPS. |
| [alertmanager-resolved.json](../fixtures/webhooks/alertmanager-resolved.json) | The same occurrence, resolved. |
| [alertmanager-mixed.json](../fixtures/webhooks/alertmanager-mixed.json) | Firing and resolved alerts in one group. |
| [alertmanager-truncated.json](../fixtures/webhooks/alertmanager-truncated.json) | A truncated group. |
| [alertmanager-nomatch.json](../fixtures/webhooks/alertmanager-nomatch.json) | No rule matches. |

A bad signature, a stale Grafana timestamp, a bearer on clear text, a body over the size limit, and more than 50 alerts are refused the same way: a reason, and no cluster read. The tests build those requests. They are not extra fixture files.

## Limits

The default body limit is 256 KiB. The config may set `maxBodyBytes` from 1024 to 1048576. A larger request is refused and the body is not kept. More than 50 alerts is malformed. `truncatedAlerts` must be a whole number from 0 to 100000.

A log line is the provider, the integration id, the result, and the HTTP status. Secrets and raw payloads are not written there.

The receiver does not call a model. It does not post back to Grafana, PagerDuty, or Alertmanager.
