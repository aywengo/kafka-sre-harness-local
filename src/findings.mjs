// Reading the finding lines a report already contains: what they are about,
// why they failed, which ones fail the same way, and what changed between two
// checks. Pure functions over the one-line summaries k8s.mjs writes, so they
// work on any report in outbox/, old or new.

const RESOURCE_NAME_PATTERNS = [
  /^KafkaConnector\s+(\S+)/,
  /^KafkaConnect\s+(\S+)/,
  /^Kafka\s+(\S+)/,
  /^Pod\s+(\S+)/,
  /^Disk\s+(\S+)/,
  /^Warning\s+\S+\s+on\s+(\S+?):/,
];

export function resourceNameFrom(line) {
  for (const pattern of RESOURCE_NAME_PATTERNS) {
    const match = pattern.exec(line);
    if (match) return match[1];
  }
  return null;
}

// The Connect cluster a KafkaConnector line names after its name, "(east-connect)".
// Empty for other kinds and for lines written before connectors carried it.
export function resourceQualifier(line) {
  const match = /^KafkaConnector\s+\S+\s+\(([^)\s]+)\)/.exec(String(line ?? ""));
  return match ? match[1] : "";
}

// What to call a finding's resource on screen: the name, and the Connect
// cluster when there is one, because the name alone can be two connectors.
export function resourceLabel(line) {
  const name = resourceNameFrom(line);
  if (!name) return String(line ?? "");
  const qualifier = resourceQualifier(line);
  return qualifier ? `${name} (${qualifier})` : name;
}

function kindOf(line) {
  const word = String(line).split(/\s+/, 1)[0];
  return ["KafkaConnector", "KafkaConnect", "Kafka", "Pod", "Disk", "Warning"].includes(word) ? word : "Other";
}

// Why one finding line is a finding, as a short phrase. For a connector this
// is the error its tasks failed with (the cause k8s.mjs already picked out of
// the trace); for a pod the container's waiting reason; for a resource its
// Ready condition; for an event its reason and message.
export function findingCause(line) {
  const text = String(line ?? "").trim();
  const kind = kindOf(text);

  if (kind === "KafkaConnector") {
    const tasks = /tasks not ready: (.+)$/.exec(text);
    if (tasks) {
      // "task-0, task-1 FAILED: <cause>; task-2 FAILED". Prefer the entry that
      // covers the most tasks; an entry with no trace falls back to its state.
      const entries = tasks[1].split(/; (?=task-)/).map((entry) => {
        const match = /^((?:task-[\w?]+)(?:, task-[\w?]+)*) (\w+)(?:: (.*))?$/.exec(entry);
        if (!match) return { count: 1, cause: entry };
        return { count: match[1].split(", ").length, cause: match[3] || `${match[2]} with no error reported` };
      });
      entries.sort((a, b) => b.count - a.count);
      return entries[0].cause;
    }
    const ready = /(Ready=False[^,]*|Ready condition missing)/.exec(text);
    const state = /connector state (\w+)/.exec(text);
    return [ready?.[1], state ? `connector ${state[1]}` : ""].filter(Boolean).join(", ") || text;
  }

  if (kind === "Pod") {
    const notReady = /not ready: (.+)$/.exec(text);
    if (notReady) {
      const reasons = notReady[1].split("; ").map((part) => {
        const words = part.replace(/\s+restarts\s+\d+$/, "").split(" ");
        return words.length > 1 ? words.slice(1).join(" ") : words[0];
      });
      return `not ready: ${[...new Set(reasons)].join(", ")}`;
    }
    return text.replace(/^Pod\s+\S+\s+/, "");
  }

  if (kind === "Disk") {
    // The same on every broker under the minimum, whatever its percentage, so
    // they group as one cause and one acknowledgement covers them.
    const minimum = /below the (\d+)% minimum$/.exec(text);
    if (minimum) return `free space below the ${minimum[1]}% minimum`;
    // The hours differ on every check and every broker, so they stay out of the
    // cause: the same projection is one cause, and one acknowledgement covers it.
    const projected = /projected below the (\d+)% minimum in /.exec(text);
    if (projected) return `projected to fall below the ${projected[1]}% minimum`;
    return text.replace(/^Disk\s+\S+\s+/, "");
  }

  if (kind === "Kafka" || kind === "KafkaConnect") {
    const ready = /(Ready=False.*|Ready condition missing.*)$/.exec(text);
    return ready ? ready[1] : text;
  }

  if (kind === "Warning") {
    const event = /^Warning\s+(\S+)\s+on\s+\S+?:\s*(.*)$/.exec(text);
    return event ? `${event[1]}: ${event[2]}` : text;
  }

  return text;
}

// The same cause, written so that two findings failing the same way compare
// equal: ids, long numbers and object dumps are blanked, Java package names
// are dropped, and a truncation ellipsis is removed. Field names and quoted values are kept, because "field 'lines'"
// and "field 'flags'" are different problems with different owners.
export function normalizeCause(cause) {
  let text = String(cause ?? "").trim().replace(/…$/, "");
  // "java.lang.IllegalStateException" reads as "IllegalStateException": the
  // package is the same on every line and pushes the part that differs (which
  // field, which table) off the end of the label.
  text = text.replace(/\b(?:[a-z][a-z0-9_]*\.){2,}([A-Z][A-Za-z0-9_$]*)/g, "$1");
  text = text.replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, "<id>");
  text = text.replace(/\b[0-9a-f]{12,}\b/gi, "<id>");
  text = text.replace(/\b\d{5,}\b/g, "<n>");
  // Balanced braces, innermost first. A collapsed one becomes a marker with no
  // braces in it, so the brace around it can collapse on the next pass; a
  // "{…}" left in place would block that and keep the outer payload.
  const HOLE = "\u0000";
  let previous;
  do {
    previous = text;
    text = text.replace(/\{[^{}]*\}/g, HOLE);
  } while (text !== previous);
  // Then a brace the 240-character cut left open, payload and all.
  text = text.replace(/\{[^}]*$/, HOLE).replaceAll(HOLE, "{…}");
  return text.replace(/\s+/g, " ").trim();
}

// One key per kind of problem: what an acknowledgement is attached to, and
// what findings are grouped by.
export function causeKey(line) {
  return `${kindOf(line)}|${normalizeCause(findingCause(line))}`;
}

// One key per finding: the resource and its cause. Used to tell new findings
// from ones the previous check already had, so a task id changing on a
// connector that is still failing the same way is not "new".
export function findingKey(line) {
  const qualifier = resourceQualifier(line);
  return `${resourceNameFrom(line) ?? normalizeCause(line)}${qualifier ? `@${qualifier}` : ""}|${causeKey(line)}`;
}

// Findings that fail the same way, largest group first. `label` is readable
// and stable (the normalized cause); `kind` says what failed.
export function groupFindings(lines) {
  const groups = new Map();
  for (const line of lines ?? []) {
    const key = causeKey(line);
    if (!groups.has(key)) {
      groups.set(key, { key, kind: kindOf(line), label: normalizeCause(findingCause(line)), lines: [] });
    }
    groups.get(key).lines.push(line);
  }
  return [...groups.values()].sort((a, b) => b.lines.length - a.lines.length || a.label.localeCompare(b.label));
}

// The coarser level above the causes: one error hitting several things. Causes
// whose text differs only in what is quoted, a field name or a datatype, are the
// same error, and the quoted parts are what tell them apart. So each quoted value
// is blanked to find the family, and the first quoted value of each cause (the
// field, for the usual "Field name is 'x'") is what is listed under it. It is only
// a view: an acknowledgement still belongs to one cause, and the buttons on a
// cause still act on that one.
const QUOTED = /'[^']*'|"[^"]*"/g;

export function causeFamily(label) {
  return String(label ?? "").replace(QUOTED, "'…'");
}

function firstQuoted(label) {
  const match = /'([^']*)'|"([^"]*)"/.exec(String(label ?? ""));
  return match ? (match[1] ?? match[2] ?? "") : "";
}

// Causes grouped into families, largest first. A family of one is just that
// cause; `groups` keeps each cause whole, and `fields` names what differs.
export function groupFamilies(groups) {
  const families = new Map();
  for (const group of groups ?? []) {
    const key = `${group.kind}|${causeFamily(group.label)}`;
    if (!families.has(key)) families.set(key, { key, kind: group.kind, label: causeFamily(group.label), groups: [] });
    families.get(key).groups.push(group);
  }
  return [...families.values()]
    .map((family) => ({
      ...family,
      lines: family.groups.reduce((total, group) => total + group.lines.length, 0),
      fields: family.groups.map((group) => ({ name: firstQuoted(group.label), lines: group.lines.length })),
    }))
    .sort((left, right) => right.lines - left.lines || left.label.localeCompare(right.label));
}

// What changed from the previous check to the latest one.
export function diffFindings(latest, previous) {
  const before = new Set((previous ?? []).map(findingKey));
  const after = new Set((latest ?? []).map(findingKey));
  return {
    added: (latest ?? []).filter((line) => !before.has(findingKey(line))),
    resolved: (previous ?? []).filter((line) => !after.has(findingKey(line))),
  };
}

// The bullet lines of one "## Heading" section of a report.
export function extractSection(markdown, heading) {
  const lines = String(markdown ?? "").split("\n");
  const start = lines.indexOf(heading);
  if (start === -1) return [];
  const section = [];
  for (let i = start + 1; i < lines.length; i += 1) {
    const line = lines[i];
    if (line.startsWith("## ")) break;
    if (line.startsWith("- ")) section.push(line.slice(2).trim());
  }
  return section;
}

export const NO_FINDINGS_LINE = "No failing condition was present in the collected facts.";
// No call returned, so the empty Findings line must not read as a healthy cluster.
export const CLUSTER_UNREAD_LINE = "The cluster could not be read, so nothing can be concluded.";
// Some calls returned and some did not. The ones that did not are under Not checked.
export const INCOMPLETE_READ_LINE = "The result is incomplete. See Not checked.";

const NOT_A_FINDING = new Set([NO_FINDINGS_LINE, CLUSTER_UNREAD_LINE, INCOMPLETE_READ_LINE]);

// The lines under Findings. A failed read is named here. It is not a finding,
// and extractFindings leaves it out, so a journal does not count it as one.
// Disk reads are counted apart from the cluster reads. A real finding stays
// when the cluster reads failed, and a disk check that failed on its own is
// not reported as a healthy result. Coverage is the collectors this check
// asked for and the ones that returned something usable. An unread check is
// named before the healthy line, and a finding is kept beside that line.
// A partial or truncated read is incomplete coverage. It is not a healthy
// result, and it is not the same as a cluster that could not be read.
export function findingsLines(report) {
  const findings = Array.isArray(report?.findings) ? report.findings : [];
  // A registry fetch that threw is a failed read of its own. It is counted
  // with the cluster and disk failures, so the Findings line is not healthy.
  const failed = (Number(report?.reads?.failed) || 0) + (Number(report?.diskReads?.failed) || 0) + (Number(report?.registryReads?.failed) || 0);
  const succeeded = (Number(report?.reads?.succeeded) || 0) + (Number(report?.diskReads?.succeeded) || 0);
  const partial = (Number(report?.reads?.partial) || 0) + (Number(report?.diskReads?.partial) || 0);
  const requested = Number(report?.coverage?.requested) || 0;
  const usable = Number(report?.coverage?.usable) || 0;
  const short = requested > usable;
  // A disk read that came back whole is a measurement, even when the cluster
  // collectors did not. That check is incomplete. It is not one from which
  // nothing can be concluded, so a recovered volume is not thrown away.
  const disk = report?.diskReads ?? {};
  const diskVerified = (Number(disk.succeeded) || 0) > 0 && (Number(disk.failed) || 0) === 0 && (Number(disk.partial) || 0) === 0;
  const unread = partial === 0 && (report?.clusterRead === "unread" || (requested > 0 && usable === 0 && succeeded === 0));
  if (findings.length) {
    if (failed > 0 || short || partial > 0 || report?.clusterRead === "unread") return [...findings, INCOMPLETE_READ_LINE];
    return findings;
  }
  if (!diskVerified && (unread || (partial === 0 && failed > 0 && succeeded === 0) || (partial === 0 && requested > 0 && usable === 0))) return [CLUSTER_UNREAD_LINE];
  if (failed > 0 || short || partial > 0 || (diskVerified && report?.clusterRead === "unread")) return [INCOMPLETE_READ_LINE];
  return [NO_FINDINGS_LINE];
}

// The finding lines a report lists, without the lines that say there were none
// or that a read failed.
export function extractFindings(markdown) {
  return extractSection(markdown, "## Findings").filter((line) => line && !NOT_A_FINDING.has(line));
}
