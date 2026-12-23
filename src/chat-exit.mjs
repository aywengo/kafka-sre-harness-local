// The way out of chat intake. Every line it prints, every file it writes, every report
// and failure packet and every error it ends with goes through here. A string that may
// hold a credential does not leave, whatever field it is in.
//
// A field that the harness needs later cannot be changed here without harm: a message
// or an alert with a credential in its ids is refused before anything is kept of it.
// The rule is in docs/chat-intake.md, "What is withheld".

import { credentialGuard, plainText, WITHHELD } from "./withhold.mjs";
import { cleanList, CLUSTER_WITHHELD, guardedExec, KUBECTL_WITHHELD } from "./withhold-cluster.mjs";

export const LINE_WITHHELD = "Text withheld because it may contain a credential.";
const SENTENCES = new Set([WITHHELD, CLUSTER_WITHHELD, KUBECTL_WITHHELD, LINE_WITHHELD]);
// A time of this machine's clock, or a message id, which is one of Slack's. Digits of a
// credential can stand in one by chance. A message id is checked when it comes in.
const CLOCK = /^(?:\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z|\d{10}\.\d{6})$/;
// The files are written often and hold the same strings each time.
const REMEMBERED = 50_000;
const REMEMBERED_LENGTH = 2_000;

export function chatExit(secrets = []) {
  const guard = credentialGuard(secrets);
  const answers = new Map();
  const cut = secrets.some((secret) => typeof secret === "string" && [secret, plainText(secret)].some((form) => form.includes(": ")));

  function holds(text) {
    if (text === "" || SENTENCES.has(text) || CLOCK.test(text)) return false;
    const known = answers.get(text);
    if (known !== undefined) return known;
    const answer = guard.holds(text);
    if (text.length <= REMEMBERED_LENGTH) {
      if (answers.size >= REMEMBERED) answers.clear();
      answers.set(text, answer);
    }
    return answer;
  }

  // Whether any string in a value may hold a credential.
  function unsafe(value) {
    if (typeof value === "string") return holds(value);
    return Boolean(value) && typeof value === "object" && Object.values(value).some(unsafe);
  }

  // One line. What a line is about comes before its first colon, and stays when only
  // the rest is unsafe: "Warning Failed on demo-0: ...".
  function line(text) {
    if (!holds(text)) return text;
    let length = text.length;
    while (length > 0 && text[length - 1] === "\n") length -= 1;
    const body = text.slice(0, length);
    const end = text.slice(length);
    const colon = body.indexOf(": ");
    // A configured credential can have a colon and a space in it. Then no head stays,
    // because it could be the first half.
    const head = colon > 0 && !cut ? body.slice(0, colon + 2) : "";
    return `${holds(head) || holds(head.slice(0, -2)) ? "" : head}${LINE_WITHHELD}${end}`;
  }

  const mapped = (value, change) => {
    if (typeof value === "string") return change(value);
    if (Array.isArray(value)) return value.map((item) => mapped(item, change));
    if (!value || typeof value !== "object") return value;
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, mapped(item, change)]));
  };

  return {
    guard,
    unsafe,
    line,
    // A value for a file of its own. A waiting alert that lost a field here belongs to
    // no pinned publisher at the next start, and is settled then.
    file: (value) => mapped(value, (text) => (holds(text) ? WITHHELD : text)),
    // For a triage: kubectl, a list from it, and the lines of a report or a packet.
    exec: (execImpl) => guardedExec(guard, execImpl),
    triage: { unsafe, list: (list) => cleanList(holds, list), lines: (value) => mapped(value, line) },
  };
}
