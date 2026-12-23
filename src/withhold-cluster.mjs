// What kubectl answers during a triage that chat intake started. A report shows the
// messages of a cluster, and they can hold a credential in the same forms as an alert
// text. A message that may hold one is withheld. The resource, its status and the
// reason beside it stay, so the finding is still there.

import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { classifyThrown } from "./failure-classifier.mjs";

const CLUSTER_WITHHELD = "Text withheld because it may contain a credential. Read it in the cluster.";
// The fields that reach a report. Names stay as they are: Kubernetes allows no sign in
// them that a credential needs, and they say which resource a line is about.
const FREE_TEXT = new Set(["message", "trace", "reason"]);
const SHORT = new Set(["kafkaVersion", "version", "status", "phase", "state"]);

export function guardedExec(guard, exec = promisify(execFile)) {
  return async (...call) => {
    let answer;
    try {
      answer = await exec(...call);
    } catch (error) {
      const said = `${error?.message ?? error}\n${error?.stderr ?? ""}`;
      if (!guard.holds(said)) throw error;
      // What kind of failure it is was decided by the text that goes.
      const failure = { ...classifyThrown(error), message: CLUSTER_WITHHELD };
      throw Object.assign(new Error(CLUSTER_WITHHELD), { code: error?.code, killed: error?.killed, failure });
    }
    const stdout = String(answer?.stdout ?? "");
    let changed = false;
    let value;
    try {
      value = JSON.parse(stdout, (key, item) => {
        if (typeof item !== "string" ? !FREE_TEXT.has(key) || item === null : !FREE_TEXT.has(key) && !SHORT.has(key)) return item;
        // As a whole, also a trace of many lines: a key or a value can go on in the
        // next line, and nothing there says what it is.
        if (!guard.holds(typeof item === "string" ? item : JSON.stringify(item))) return item;
        changed = true;
        return CLUSTER_WITHHELD;
      });
    } catch {
      // The error of the reader quotes the start of what it could not read.
      return guard.holds(stdout) ? { ...answer, stdout: "withheld" } : answer;
    }
    return changed ? { ...answer, stdout: JSON.stringify(value) } : answer;
  };
}
