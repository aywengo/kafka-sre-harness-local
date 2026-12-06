// A unified diff of two texts, with no dependency. The output is what Git
// reads: "--- a/<path>" and "+++ b/<path>" headers (or "--- /dev/null" for a
// file that is new), hunk headers with the right counts, and the marker line
// for a text that does not end in a newline. Lines are split on "\n" only, so a
// "\r" stays in its line and a CRLF file comes back byte for byte.
//
// Memory stays bounded. The common start and end are trimmed first, the middle
// is diffed with a capped search, and a middle that is too big or too different
// becomes one replaced block, which is still a correct diff.

const NO_EOL_MARK = "\\ No newline at end of file";
// The middle section is diffed only up to these limits.
export const MAX_MIDDLE_LINES = 20000;
export const MAX_EDITS = 1000;

// The key of a line: its text, with a suffix on a last line that has no newline,
// so "x" at the end of a file with no newline is not equal to "x" with one. A
// line never holds "\n", so the suffix cannot be mistaken for text.
const NO_EOL_SUFFIX = "\n\u0000";

function splitLines(text) {
  if (text === "") return { lines: [], noEol: false };
  const parts = text.split("\n");
  if (parts[parts.length - 1] === "") {
    parts.pop();
    return { lines: parts, noEol: false };
  }
  return { lines: parts, noEol: true };
}

function keysOf({ lines, noEol }) {
  if (!noEol || lines.length === 0) return lines;
  const keys = lines.slice();
  keys[keys.length - 1] += NO_EOL_SUFFIX;
  return keys;
}

// The edit script of a[from..] against b[from..] as "=", "-" and "+" steps, or
// null when it is past the limits. Myers' O(ND) search with the trace kept so
// the path can be walked back.
function editScript(a, b) {
  const n = a.length;
  const m = b.length;
  if (n + m > MAX_MIDDLE_LINES) return null;
  const limit = Math.min(MAX_EDITS, n + m);
  const offset = limit + 1;
  const v = new Int32Array(2 * limit + 3);
  const trace = [];
  for (let d = 0; d <= limit; d += 1) {
    trace.push(v.slice());
    for (let k = -d; k <= d; k += 2) {
      let x;
      if (k === -d || (k !== d && v[offset + k - 1] < v[offset + k + 1])) x = v[offset + k + 1];
      else x = v[offset + k - 1] + 1;
      let y = x - k;
      while (x < n && y < m && a[x] === b[y]) {
        x += 1;
        y += 1;
      }
      v[offset + k] = x;
      if (x >= n && y >= m) return walkBack(trace, n, m, offset);
    }
  }
  return null;
}

function walkBack(trace, n, m, offset) {
  const steps = [];
  let x = n;
  let y = m;
  for (let d = trace.length - 1; d >= 0; d -= 1) {
    const v = trace[d];
    const k = x - y;
    const down = k === -d || (k !== d && v[offset + k - 1] < v[offset + k + 1]);
    const prevK = down ? k + 1 : k - 1;
    const prevX = v[offset + prevK];
    const prevY = prevX - prevK;
    while (x > prevX && y > prevY) {
      steps.push("=");
      x -= 1;
      y -= 1;
    }
    if (d > 0) steps.push(x === prevX ? "+" : "-");
    x = prevX;
    y = prevY;
  }
  return steps.reverse();
}

// "=", "-" and "+" steps for the whole middle, with the fallback of one replaced block.
function middleSteps(a, b) {
  if (a.length === 0) return b.map(() => "+");
  if (b.length === 0) return a.map(() => "-");
  const steps = editScript(a, b);
  if (steps) return steps;
  return [...a.map(() => "-"), ...b.map(() => "+")];
}

function rangeText(start, count) {
  if (count === 1) return `${start}`;
  return `${start},${count}`;
}

function headerName(prefix, path) {
  // Git writes a tab after a name with white space in it, so the name has an end.
  return /\s/.test(path) ? `${prefix}${path}\t` : `${prefix}${path}`;
}

// The operations of the part that is shown: the context before the first
// change, the middle, and the context after the last change.
function buildOps(old, next, context) {
  const a = old.keys;
  const b = next.keys;
  const limit = Math.min(a.length, b.length);
  let prefix = 0;
  while (prefix < limit && a[prefix] === b[prefix]) prefix += 1;
  let suffix = 0;
  while (suffix < limit - prefix && a[a.length - 1 - suffix] === b[b.length - 1 - suffix]) suffix += 1;
  const before = Math.min(context, prefix);
  const after = Math.min(context, suffix);
  const steps = [
    ...Array(before).fill("="),
    ...middleSteps(a.slice(prefix, a.length - suffix), b.slice(prefix, b.length - suffix)),
    ...Array(after).fill("="),
  ];
  let ai = prefix - before;
  let bi = prefix - before;
  return steps.map((kind) => {
    const op = { kind, ai, bi };
    if (kind !== "+") ai += 1;
    if (kind !== "-") bi += 1;
    return op;
  });
}

function hunkRanges(ops, context) {
  const ranges = [];
  let index = 0;
  while (index < ops.length) {
    while (index < ops.length && ops[index].kind === "=") index += 1;
    if (index >= ops.length) break;
    const from = Math.max(0, index - context);
    let last = index;
    let scan = index;
    while (scan < ops.length) {
      if (ops[scan].kind !== "=") {
        last = scan;
        scan += 1;
        continue;
      }
      let end = scan;
      while (end < ops.length && ops[end].kind === "=") end += 1;
      if (end >= ops.length || end - scan > 2 * context) break;
      scan = end;
    }
    const to = Math.min(last + context + 1, ops.length);
    ranges.push([from, to]);
    index = to;
  }
  return ranges;
}

// Standard unified diff text, or "" when the two texts are the same. oldText
// null or undefined means the file is new. Options: path (the name in the
// headers), context (lines of context, 3 by default).
export function unifiedDiff(oldText, newText, { path, context = 3 } = {}) {
  if (typeof path !== "string" || path === "") throw new Error("unifiedDiff needs a path.");
  if (typeof newText !== "string") throw new Error("unifiedDiff needs the new text.");
  if (!Number.isInteger(context) || context < 0 || context > 1000) throw new Error("context is a whole number from 0 to 1000.");
  const isNew = oldText === null || oldText === undefined;
  const oldPart = splitLines(isNew ? "" : oldText);
  const newPart = splitLines(newText);
  if (!isNew && oldText === newText) return "";
  const old = { ...oldPart, keys: keysOf(oldPart) };
  const next = { ...newPart, keys: keysOf(newPart) };
  const ops = buildOps(old, next, context);
  const lines = [
    isNew ? "--- /dev/null" : headerName("--- a/", path),
    headerName("+++ b/", path),
  ];
  const mark = (part, index) => (part.noEol && index === part.lines.length - 1 ? [NO_EOL_MARK] : []);
  for (const [from, to] of hunkRanges(ops, context)) {
    const slice = ops.slice(from, to);
    const oldCount = slice.filter((op) => op.kind !== "+").length;
    const newCount = slice.filter((op) => op.kind !== "-").length;
    const oldStart = oldCount === 0 ? slice[0].ai : slice[0].ai + 1;
    const newStart = newCount === 0 ? slice[0].bi : slice[0].bi + 1;
    lines.push(`@@ -${rangeText(oldStart, oldCount)} +${rangeText(newStart, newCount)} @@`);
    for (const op of slice) {
      if (op.kind === "=") lines.push(` ${old.lines[op.ai]}`, ...mark(old, op.ai));
      else if (op.kind === "-") lines.push(`-${old.lines[op.ai]}`, ...mark(old, op.ai));
      else lines.push(`+${next.lines[op.bi]}`, ...mark(next, op.bi));
    }
  }
  return `${lines.join("\n")}\n`;
}

// The numbers of lines a diff adds and removes, for a one-line summary. The
// header lines and the marker line are not counted.
export function diffStats(diff) {
  let added = 0;
  let removed = 0;
  let inHunk = false;
  for (const line of String(diff).split("\n")) {
    if (line.startsWith("@@ ")) inHunk = true;
    else if (!inHunk) continue;
    else if (line.startsWith("+")) added += 1;
    else if (line.startsWith("-")) removed += 1;
  }
  return { added, removed };
}
