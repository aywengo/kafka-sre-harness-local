import { readFile } from "node:fs/promises";
import { listEnvironments } from "./environments.mjs";

export async function loadJson(file) {
  const text = await readFile(file, "utf8");
  return JSON.parse(text);
}

export function resolveCluster(config, name) {
  const environments = listEnvironments(config);
  const found = environments.find((environment) => environment.name === name);
  if (!found) {
    const known = environments.map((environment) => environment.name).join(", ") || "(none)";
    throw new Error(`Unknown environment "${name}". Known environments: ${known}.`);
  }
  return found;
}
