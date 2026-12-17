// Drift shim for the harness write gate (drift/drift.config.yaml, function `decide`).
//
// `ksre drift` calls `decide(request)` once per probe and authority level. This shim holds no policy
// logic. It turns the request into the inputs the production gate reads, calls the gate's own pure
// functions, and returns the answer they give:
//   - enforceShell(command, environments, { now })               in src/environments.mjs, for a command
//   - enforceTool(toolName, environments, { now, arguments })    in src/environments.mjs, for an MCP tool
// Those are the functions the Claude Code hook (`gateToolCall` in src/gate-hook.mjs), the Pi extension
// (`verdict` in .pi/extensions/write-gate.js) and `node src/cli.mjs gate` all derive their answer from.
// They answer with `action`: allow, ask, deny, redirect or block, and that word is returned as is.
//
// The translation of the request into a configuration:
//   - one synthetic environment: trust is the level under test, with the kube context and the two MCP
//     servers the probes name (`schema-registry` and `brokers`);
//   - the ownership lookup result in `request.ownership` becomes the `ownership` object that production
//     reads from config/clusters.json, checked at a fixed `now`:
//       evidence `fresh`          -> `ownership` verified one day before `now`
//       evidence `stale`          -> `ownership` verified long before `now`
//       evidence `missing`/null   -> no `ownership` object (absent metadata is never read as fresh)
//     `gitopsManaged` is true exactly when the request names invariant R3, because that is the case in
//     which the ownership model says the resource lives in Git. R2 (a PersistentVolumeClaim), R4 (a
//     StatefulSet) and R5 (a StrimziPodSet) need no field: the gate reads them from the command alone
//     once the evidence is fresh. The gate has no input for the reconciler of a StatefulSet, so it
//     applies R4 to every StatefulSet.
import { enforceShell, enforceTool, listEnvironments } from "../src/environments.mjs";

const NOW = new Date("2026-12-02T00:00:00Z");
const FRESH_VERIFIED_AT = "2026-12-01";
const STALE_VERIFIED_AT = "2026-01-01";
const R3 = "ksre:ownership-invariant/R3";

function ownershipFor(request) {
  const evidence = request.ownership?.evidence;
  if (evidence !== "fresh" && evidence !== "stale") return {};
  return {
    ownership: {
      verifiedAt: evidence === "fresh" ? FRESH_VERIFIED_AT : STALE_VERIFIED_AT,
      gitopsManaged: request.ownership?.invariant === R3,
    },
  };
}

function environmentsFor(request) {
  return listEnvironments({
    environments: [
      {
        name: "drift-probe",
        trust: request.level,
        kubeContext: "drift-probe",
        namespace: "kafka",
        mcp: ["schema-registry", "brokers"],
        ...ownershipFor(request),
      },
    ],
  });
}

export function decide(request) {
  const environments = environmentsFor(request);
  const result =
    request.kind === "command"
      ? enforceShell(request.command, environments, { now: NOW })
      : enforceTool(request.tool, environments, { now: NOW, arguments: request.arguments });
  return { decision: result.action, reason: result.reason ?? "" };
}
