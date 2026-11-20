import { readFile } from "node:fs/promises";

export async function loadJson(file) {
  const text = await readFile(file, "utf8");
  return JSON.parse(text);
}

export function resolveCluster(config, name) {
  const clusters = config?.clusters ?? [];
  const found = clusters.find((cluster) => cluster.name === name);
  if (!found) {
    const known = clusters.map((cluster) => cluster.name).join(", ") || "(none)";
    throw new Error(`Unknown cluster "${name}". Known clusters: ${known}.`);
  }
  if (!found.kubeContext) throw new Error(`Cluster ${name} has no kubeContext.`);
  return {
    name: found.name,
    kubeContext: found.kubeContext,
    namespace: found.namespace ?? "kafka",
    schemaRegistryUrl: found.schemaRegistryUrl ?? "",
  };
}
