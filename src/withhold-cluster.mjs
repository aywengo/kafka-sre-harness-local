// What kubectl answers during a triage that chat intake started. A report shows names,
// states and messages of a cluster, and each of them can hold a credential in the same
// forms as an alert text. Every string is checked by itself, after the list was cut to
// the resources of the alert, because that goes by the name. So a finding stays, with
// its status and its reason, also when a name or a message is withheld.

import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { classifyThrown } from "./failure-classifier.mjs";

export const CLUSTER_WITHHELD = "Text withheld because it may contain a credential. Read it in the cluster.";
export const KUBECTL_WITHHELD = "Text withheld because it may contain a credential. Check the local kubectl error.";
export const NAME_WITHHELD = "(name withheld)";
// The name of a resource, a container or an object, and of a Connect cluster.
const NAMES = new Set(["name", "strimzi.io/cluster"]);

// A list from kubectl without the strings that may hold a credential.
export function cleanList(unsafe, value, key = "") {
  if (typeof value === "string") return !unsafe(value) ? value : NAMES.has(key) ? NAME_WITHHELD : CLUSTER_WITHHELD;
  if (Array.isArray(value)) return value.map((item) => cleanList(unsafe, item, key));
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).map(([name, item]) => [name, cleanList(unsafe, item, name)]));
}

// kubectl itself. An error, or an answer that is no JSON, is text as a whole.
export function guardedExec(guard, exec = promisify(execFile)) {
  return async (...call) => {
    let answer;
    try {
      answer = await exec(...call);
    } catch (error) {
      const said = `${error?.message ?? error}\n${error?.stderr ?? ""}`;
      if (!guard.holds(said)) throw error;
      // What kind of failure it is was decided by the text that goes.
      const failure = { ...classifyThrown(error), message: KUBECTL_WITHHELD };
      throw Object.assign(new Error(KUBECTL_WITHHELD), { code: error?.code, killed: error?.killed, failure });
    }
    const stdout = String(answer?.stdout ?? "");
    try {
      JSON.parse(stdout);
    } catch {
      // The error of the reader quotes the start of what it could not read.
      if (guard.holds(stdout)) return { ...answer, stdout: "withheld" };
    }
    return answer;
  };
}
