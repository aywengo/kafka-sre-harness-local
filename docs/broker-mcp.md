# Broker evidence in live triage

Run kafka-brokers-mcp v1.1.0 separately with streamable HTTP bound to
`127.0.0.1`, `VIEWONLY=true` for the chosen cluster and a dedicated Kafka
principal restricted to reads. Keep bootstrap addresses and Kafka credentials
in that server's environment. The client never launches it or chooses a default
cluster. Use a trusted local machine. The broker inventory verifies the configured
alias and endpoints, not a Kafka UUID. The five permitted tools cannot read a UUID.

Add a binding to the environment in the ignored `config/clusters.json`.
Replace the sample digest with the SHA-256 hex digest of the independently
verified broker inventory. Encode the list of triples as compact UTF-8 JSON,
sorted by numeric broker ID, without a trailing newline, for example
`[[1,"broker",9092]]`. Renew the pin after checking any membership change.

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
    "brokerSha256": "5bc2c7c91037974c370a61bd1a2bb3ebb8a6c02a93ba242710d67bf6fc641f5d",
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
receipt leaves the affected reading and remaining steps unknown. Earlier
verified observations retain their scope. No count establishes pod readiness.

Local delivery writes a sibling `*.broker-receipts.json` with chained diagnostic
receipt hashes. Each entry is at most 16384 bytes. Its stdout contains only
selected fields. The verifier checks scope and freshness (60 seconds) and
recomputes lag from offsets. Only cluster-wide ISR and named group reads can
satisfy those ontology checks in `triage --cite`. The sidecar is a record of
this triage, separate from a `diagnose --json` plan. A hash detects edits
when compared with a trusted copy. It does not authenticate the server.
