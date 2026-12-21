# Webhooks

An on-call engineer can receive Grafana Alerting, PagerDuty Webhooks V3, and Prometheus Alertmanager on this machine. The receiver is off unless a config file sets `enabled` to true. A delivery is authenticated, then mapped by local rules to one cluster and one namespace. A firing occurrence runs the existing read-only triage. The engineer does not write an incident file, paste the alert into chat, or start a health check by hand.

`incidents/example-lag.json` stays the rehearsal fixture. A webhook does not replace it.

The raw body is not passed to `triage --file`, not logged, and not followed when it contains a URL. Alert text does not choose a command, a credential, a model, or a delivery destination. The receiver does not remediate, run a runbook, or change provider state. Provider status is the provider's word. It is not a verified recovery. Offsets are not read, so consumer lag stays unverified even when every pod is healthy.

Run one `webhooks serve`. The state file is guarded by an in-process lock, so a second process is not a second receiver.

## Turn it on

Copy [the example](../config/webhooks.example.json):

```bash
cp config/webhooks.example.json config/webhooks.json
```

Set `enabled` to true. `host` is `127.0.0.1` or `::1`. `port` defaults to 8788. Port 4173 is refused, because that is the dashboard.

Each integration names its secret with `secretEnv`. The example uses `GRAFANA_WEBHOOK_SECRET`, `PAGERDUTY_WEBHOOK_SECRET`, and `ALERTMANAGER_WEBHOOK_TOKEN`. The file stores the name, not the value. Export the values in the shell that starts the receiver. An enabled integration with an empty variable does not listen, and the message names the integration.

```bash
export GRAFANA_WEBHOOK_SECRET='replace-me'
export PAGERDUTY_WEBHOOK_SECRET='replace-me'
export ALERTMANAGER_WEBHOOK_TOKEN='replace-me'
node src/cli.mjs webhooks serve --config config/webhooks.json --clusters config/clusters.json
```

When the file is missing, or `enabled` is false, the command prints that the receiver is off and exits 0. When it is listening, stdout names the loopback host and port and says the dashboard is not this port.

A rule belongs to the integration that authenticated the delivery. For Grafana and Alertmanager, a rule matches when every label on the rule equals the alert's label. The alert may have more labels. A rule with no labels matches every alert on that integration, so leave the labels empty only when that contact point is dedicated to one cluster and namespace. Two rules that name the same cluster and namespace are one target. More than one target is ambiguous. An unknown cluster, or a namespace that is not the environment's namespace or a configured Kafka Connect namespace, is refused. The response gives the reason. The cluster is not read.

PagerDuty matches `service.id` to `serviceIds`. An empty list is refused when the config is loaded. It does not match every service.

Only `alertname` and the label keys named on that integration's rules are kept. Other labels are dropped, including a label that looks like a command, a model, or a delivery target.

## Grafana

Point the contact point at:

`https://127.0.0.1:8788/webhooks/grafana/<integration id>`

The example id is `grafana-orders`. Use the contact-point HMAC secret as `GRAFANA_WEBHOOK_SECRET`. Grafana signs the raw body with HMAC-SHA256 and sends the hex digest in `X-Grafana-Alerting-Signature`. Also send `X-Grafana-Alerting-Signature-Timestamp`, ten unix seconds. The signed bytes are the timestamp, a colon, and the raw body. The default allowed skew is 300 seconds (`maxSkewSeconds`, from 30 to 3600). A missing signature, a bad signature, or a stale timestamp is rejected before any cluster read.

Each alert is handled on its own. `firing` starts one triage for that fingerprint and `startsAt`. `resolved` records provider status on the same occurrence and does not read the cluster again. A later firing of that same occurrence does not reopen it. A new `startsAt` is a new occurrence and can start another investigation.

## PagerDuty

Point the subscription at:

`https://127.0.0.1:8788/webhooks/pagerduty/<integration id>`

The example id is `pagerduty-orders`. The secret is the subscription secret, used as UTF-8. PagerDuty sends `X-PagerDuty-Signature` as one or more comma-separated `v1=` HMAC-SHA256 hex digests of the raw body. Any one match is accepted, which is how a rotated secret still verifies. There is no timestamp check.

`incident.triggered` starts triage. `incident.acknowledged`, `incident.unacknowledged`, and `incident.resolved` are recorded against `event.data.id`. They do not read the cluster. A triggered event that arrives after resolved does not reopen that incident. A new incident id can start another investigation. Any other `event_type` is ignored and changes nothing.

## Alertmanager

Alertmanager is authenticated with HTTPS and a bearer token. Set `tls.certFile` and `tls.keyFile`. An enabled config that includes an Alertmanager integration and no certificate does not listen. A request that is not TLS is rejected even when the bearer is correct.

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

The body is webhook version 4. Each alert uses its own status, so one group can mix firing and resolved. `truncatedAlerts` above zero is stored on each occurrence in that delivery and printed on the report. The omitted alerts are not fetched. A firing alert is triaged once per fingerprint and `startsAt`. Resolved only records provider status.

## Test delivery

Start `webhooks serve`, then post a fixture. `deliver` reads the host, port, and certificate from the same config, signs the body with the environment secret, and trusts `tls.certFile` as the CA. It does not turn certificate checks off. The host must be loopback.

```bash
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/grafana-firing.json --integration grafana-orders
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/pagerduty-triggered.json --integration pagerduty-orders
node src/cli.mjs webhooks deliver --config config/webhooks.json --fixture fixtures/webhooks/alertmanager-firing.json --integration alertmanager-orders
```

A 200 response has one result per alert. `investigated` means a report was written. `duplicate` means that occurrence already had one. `recorded` means provider status was saved and the cluster was not read. `late` means the occurrence was already resolved and was not reopened. `rejected` means the alert did not map to one target. `verifiedRecovery` is false on every result.

## Look up a report

```bash
node src/cli.mjs webhooks lookup --source grafana --id abc123fingerprint
node src/cli.mjs webhooks lookup --source pagerduty --id QDEMO123
node src/cli.mjs webhooks lookup --source alertmanager --id amfingerprint01
```

`--source` is `grafana`, `pagerduty`, or `alertmanager`. For Grafana and Alertmanager, `--id` is the alert fingerprint. For PagerDuty it is the incident id. The output lists each occurrence, the cluster and namespace, the provider status, `verified recovery: no`, the report path, and whether the group was truncated. No match exits 1.

The firing report is `outbox/webhooks/<20 hex characters>.md`. State is `.state/webhooks.json`. A retry, a repeated notification, or a process restart finds the same report and does not triage again. Lookup shows the latest provider status. The report file stays the snapshot from the firing triage, so a later resolved notification does not rewrite it.

## HTTPS without exposing the dashboard

The dashboard listens on `127.0.0.1:4173` and has no webhook route. Leave it there. The receiver binds `127.0.0.1:8788` (or another free loopback port) and refuses 4173.

When the config includes Alertmanager, the receiver itself is HTTPS. A reverse proxy on this machine may forward only `/webhooks/` to `https://127.0.0.1:8788`, using the receiver certificate as the upstream CA and `localhost` as the server name. Do not publish port 4173, and do not send `/webhooks/` to the dashboard. Plain HTTP to the receiver fails Alertmanager authentication, because the check is the TLS socket and not only the bearer token.

Grafana and PagerDuty use the same HTTPS port when a certificate is configured. Their check is still the HMAC.

## What a report means

What was reported is the claim: the alert name and the summary or description, or the PagerDuty title, with links removed. Observed is the harness read of the Kafka resource, the pods, and the events for the cluster and namespace the rule named. Not checked says consumer lag was not read. Healthy pods do not confirm the lag the alert claims.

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
| [grafana-schema-words.json](../fixtures/webhooks/grafana-schema-words.json) | The claim talks about a schema. The playbook stays consumer lag, and nothing is fetched. |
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
