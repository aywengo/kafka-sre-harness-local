# Broker evidence in live triage

Run kafka-brokers-mcp v1.1.0 separately with streamable HTTP bound to
`127.0.0.1`, `VIEWONLY=true` for the chosen cluster and a dedicated Kafka
principal restricted to reads. Keep bootstrap addresses and Kafka credentials
in that server's environment. The client never launches it or chooses a default
cluster. Use a trusted local machine. The broker inventory verifies the configured
alias and endpoints, not a Kafka UUID. The five permitted tools cannot read a UUID.

Add a binding to the environment in the ignored `config/clusters.json`.
Pin each expected broker as a triple of numeric ID, host and port, using
an independently verified inventory. Endpoints must be unique across
environments. Renew the pins after checking any membership change.

```json
{
  "name": "demo",
  "trust": "read-only",
  "kubeContext": "demo-context",
  "namespace": "demo",
  "kafka": "sample",
  "brokerMcp": {
    "server": "kafka-brokers-mcp",
    "url": "http://127.0.0.1:8000/mcp",
    "cluster": "demo",
    "expectedBrokers": [[1, "broker", 9092], [2, "second", 9092]],
    "timeoutMs": 10000
  }
}
```

For HTTP bearer authentication, add `"tokenEnv": "KAFKA_BROKERS_READONLY_DEMO_TOKEN"`
inside `brokerMcp`. Set that variable externally with a dedicated read-only token.
Never reuse Slack, webhook or administrator credentials. The client sends it
only as an HTTP header. It follows no redirects.

Use structured incident fields `group_id` and `topic` for a named read. Free text
never supplies arguments. A live full triage reads brokers first, then cluster
replication, optionally the named topic, then the named group. Without a group
it counts groups and leaves lag unknown. Fixtures, namespace-only webhook reads
and scheduled checks skip this path.

One ten-second deadline covers initialization and all reads. A smaller positive
integer timeout is allowed. Each tool requests one page of up to 1000 rows.
A partial page, an invalid offset, a failed identity check or an oversized
receipt leaves the affected reading unknown. Independent reads continue
unless identity fails or the shared deadline expires. A nonempty subset of
pinned brokers establishes identity. An unexpected broker stops all further
reads. An explicit cluster conflict in any subsequent page or row also stops
the session. A group ID conflict on an offset page or row invalidates lag.
The report lists the live count, expected count and missing IDs.
The receipt identity is the SHA-256 digest of the configured triples sorted
by numeric ID and encoded as compact JSON. No count establishes pod readiness.

Local delivery writes a sibling `*.broker-receipts.json` with chained diagnostic
receipt hashes. Each entry is at most 16384 bytes. Its stdout contains only
selected fields. The verifier checks scope and freshness (60 seconds) and
recomputes lag from offsets. Only cluster-wide ISR and named group reads can
satisfy those ontology checks in `triage --cite`. The sidecar is a record of
this triage, separate from a `diagnose --json` plan. A hash detects edits
when compared with a trusted copy. It does not authenticate the server.
