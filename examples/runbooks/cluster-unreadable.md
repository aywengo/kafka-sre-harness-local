# The harness cannot read an environment

Applies to: `(is unreachable|was not read|did not answer)`
Shown as: gap
Example: `demo is unreachable: Unable to connect to the server: dial tcp 127.0.0.1:6443: connect: connection refused`

## Sign

A report whose `Cluster read` is `unread`, with a line under *Not checked* saying the environment is unreachable or was not read. The loop is not stamped as having run, so it is tried again at the next tick, and the dashboard shows the environment as having an incident. Nothing was learned about the cluster: this is about the path to it, not its health.

## Check

Read only. Replace the uppercase words with the environment's own values.

1. What the harness knows about the environment: its Kubernetes context, its trust, and whether it has a connect command.

   ```bash
   node src/cli.mjs environments --config config/clusters.json
   ```

2. Whether the API server answers at all, with the cheapest call there is.

   ```bash
   kubectl --context CONTEXT --request-timeout=10s get --raw /version
   ```

   The first line of the error says which kind of failure it is: *refused* or *timeout* (the tunnel or VPN is down, or the endpoint moved), *401 or 403* (credentials expired or revoked), *no such host* (DNS or the context's server address).
3. If the environment has a connect command (the operator's own tunnel script), run it once. Only one loop runs at a time, so wait if another is running.

   ```bash
   node src/cli.mjs connect --cluster NAME --config config/clusters.json
   ```

4. Then read it again.

   ```bash
   node src/cli.mjs health --cluster NAME --config config/clusters.json --no-llm
   ```

The harness does not read kubeconfig, and the gate refuses `kubectl config`. Look at the context's settings in your own terminal if you need to.

## Decide

| What you found | What it means | What the operator changes |
| --- | --- | --- |
| Connect command ran, the next read worked | The tunnel had dropped and is back | Nothing. If it keeps dropping, look at why the tunnel does. |
| Refused or timed out, no connect command configured | The path to the cluster is down and nothing re-opens it | Bring up the tunnel or VPN, and consider adding a `connect` command to the environment |
| 401 or 403 | The login expired or lost access | Log in again in your own terminal |
| The API server is down at the provider | An outage, not a local problem | Check the provider's status and console, and tell the cluster's owners |

## Change (operator only)

None through the harness. Logging in again, starting a tunnel, and changing a context are done in the operator's own terminal. The harness never logs in for anyone.

## Record

- A note for this environment when the cause was not obvious: what failed, what fixed it, and how long it took.
- To be told promptly, rather than finding it on the dashboard, give the health loop `alert: { "when": "unread", "deliver": ["slack"] }`, and note that cron's environment needs the webhook for the message to leave the machine.

## Not checked

Everything about the cluster itself. Until it can be read, nothing in the last report is current.
