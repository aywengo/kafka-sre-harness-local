// The way out of chat intake. Every line it prints, every file it writes, every report
// and failure packet and every error it ends with goes through here. A string that may
// hold a credential does not leave, whatever field it is in.
//
// A field that the harness needs later cannot be changed here without harm: a message
// or an alert with a credential in its ids is refused before anything is kept of it.
// The rule is in docs/chat-intake.md, "What is withheld".

import { credentialGuard, plainText, WITHHELD } from "./withhold.mjs";
import { cleanList, CLUSTER_WITHHELD, guardedExec, KUBECTL_WITHHELD, NAME_WITHHELD } from "./withhold-cluster.mjs";

export const LINE_WITHHELD = "Text withheld because it may contain a credential.";
const SENTENCES = new Set([WITHHELD, CLUSTER_WITHHELD, KUBECTL_WITHHELD, LINE_WITHHELD]);
// A time of this machine's clock, or a message id, which is one of Slack's. Digits of a
// credential can stand in one by chance. A message id is checked when it comes in.
const CLOCK = /^(?:\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z|\d{10}\.\d{6})$/;
// The names that intake gives to the fields of its own files. A placeholder such as
// "pending" can be the value of a credential, and the files must still be read.
const OWN_FIELDS = new Set(("version channels limits notifications cursor readAt gaps pending awaiting handled from to reason foundAt "
  + "messageId messageAt index integrationId provider origin botId appId preview lookupId occurrenceId startsAt hint firstSeenAt nextAt deadline id status channel alert").split(" "));
// The words in the names that intake puts together from an id, such as "source:<id>".
const OWN_WORDS = new Set(["slack", "source", "auth.test", "apps.connections.open", "conversations.history"]);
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
  const anyIn = (value, test) => (typeof value === "string" ? test(value)
    : Boolean(value) && typeof value === "object" && Object.values(value).some((item) => anyIn(item, test)));
  const unsafe = (value) => anyIn(value, holds);
  // The same for what came from outside, or was read back from a file. A message id and a
  // time are no exception there.
  const given = (value) => anyIn(value, (text) => guard.holds(text));

  // Whether the name of a field may hold a credential. One that is only in a word of
  // intake's own does not count.
  function unsafeName(key, test) {
    if (OWN_FIELDS.has(key) || !test(key)) return false;
    const parts = key.split(":");
    return parts.some((part) => !OWN_WORDS.has(part) && test(part))
      || !parts.some((part) => OWN_WORDS.has(part) && (test(`${part}:`) || test(`:${part}`)));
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

  const mapped = (value, change, names = false) => {
    if (typeof value === "string") return change(value);
    if (Array.isArray(value)) return value.map((item) => mapped(item, change, names));
    if (!value || typeof value !== "object") return value;
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      let name = key;
      // No field is lost, also when several of them lose their name.
      if (names && unsafeName(key, holds)) for (let n = 1; name === key || Object.hasOwn(value, name) || Object.hasOwn(out, name); n += 1) name = n === 1 ? NAME_WITHHELD : `${NAME_WITHHELD} ${n}`;
      Object.defineProperty(out, name, { value: mapped(item, change, names), enumerable: true, configurable: true, writable: true });
    }
    return out;
  };

  return {
    guard,
    unsafe,
    given,
    name: (key) => unsafeName(key, (text) => guard.holds(text)),
    line,
    // A value for a file of its own. A waiting alert that lost a field here belongs to
    // no pinned publisher at the next start, and is settled then. The name of a field can
    // come from outside here, or from a file that was read back.
    file: (value) => mapped(value, (text) => (holds(text) ? WITHHELD : text), true),
    // For a triage: kubectl, a list from it, and the lines of a report or a packet.
    exec: (execImpl) => guardedExec(guard, execImpl),
    triage: { unsafe, list: (list) => cleanList(holds, list), lines: (value) => mapped(value, line) },
  };
}
