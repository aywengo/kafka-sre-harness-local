// The way out of chat intake. Every line it prints, every file it writes, every report
// and failure packet and every error it ends with goes through here. A string that may
// hold a credential does not leave, whatever field it is in.
//
// An id or a key is no text. It is compared with the values of the configured credentials
// and nothing else, and nothing is ever put in its place: what cannot be written stops
// the listener.
// The rule is in docs/chat-intake.md, "What is withheld".

import { credentialGuard, plainText, WITHHELD } from "./withhold.mjs";
import { cleanList, CLUSTER_WITHHELD, guardedExec, KUBECTL_WITHHELD } from "./withhold-cluster.mjs";

export const LINE_WITHHELD = "Text withheld because it may contain a credential.";
const SENTENCES = new Set([WITHHELD, CLUSTER_WITHHELD, KUBECTL_WITHHELD, LINE_WITHHELD]);
// A time of this machine's clock, or a message id, which is one of Slack's. Digits of a
// credential can stand in one by chance. A message id is checked when it comes in.
const CLOCK = /^(?:\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z|\d{10}\.\d{6})$/;
// The names of the fields in the cursor file and the review file. Every other name
// there is a key.
export const FIELDS = new Set(("version channels limits notifications cursor readAt gaps pending awaiting handled from to reason foundAt "
  + "messageId messageAt index integrationId provider origin botId appId preview lookupId occurrenceId startsAt hint firstSeenAt nextAt deadline id status channel alert").split(" "));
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
  // The same for what came from outside. A message id and a time are no exception there.
  const given = (value) => anyIn(value, (text) => guard.holds(text));

  // One line. What a line is about comes before its first colon, and stays when only
  // the rest is unsafe: "Warning Failed on demo-0: ...". ids is what intake puts before
  // the text, made of ids. The two are not read as one text.
  function line(text, ids = "") {
    if (ids) {
      const said = `${ids}${line(text)}`;
      return guard.knows(said) ? `${LINE_WITHHELD}\n` : said;
    }
    return holds(text) ? withheld(text) : text;
  }

  function withheld(text) {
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

  // The text of a report, which names the integration. neutral is the same text, written
  // with another word in the place of the id. An id is no text, so the forms are looked
  // for in that one, and the configured values in both.
  const claim = (text, neutral) => (holds(neutral) || guard.knows(text) || guard.knows(plainText(text)) ? withheld(text) : text);

  const mapped = (value, change) => {
    if (typeof value === "string") return change(value);
    if (Array.isArray(value)) return value.map((item) => mapped(item, change));
    if (!value || typeof value !== "object") return value;
    const out = {};
    for (const [key, item] of Object.entries(value)) Object.defineProperty(out, key, { value: mapped(item, change), enumerable: true, configurable: true, writable: true });
    return out;
  };

  return {
    guard,
    unsafe,
    given,
    line,
    // For a triage: kubectl, a list from it, and the lines of a report or a packet.
    exec: (execImpl) => guardedExec(guard, execImpl),
    triage: { unsafe, list: (list) => cleanList(holds, list), lines: (value) => mapped(value, line), claim },
  };
}
