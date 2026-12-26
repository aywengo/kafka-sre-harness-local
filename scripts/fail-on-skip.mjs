// Node exits 0 when a test is skipped. This reporter names each skipped test and
// fails the run. Keep the spec reporter beside it so a failure is still printed.

function named(event) {
  const data = event?.data ?? {};
  const name = typeof data.name === "string" && data.name ? data.name : "(unnamed)";
  const file = typeof data.file === "string" ? data.file : "";
  const why = typeof data.skip === "string" && data.skip ? ` (${data.skip})` : "";
  return file ? `${name}${why}\n  ${file}` : `${name}${why}`;
}

// true, or any string reason, including "". false, null, and 0 are not a skip.
function skipActive(value) {
  return value === true || typeof value === "string";
}

function leftOut(event) {
  const type = event?.type;
  if (type === "test:skip") return true;
  // An empty reason is a string, so a pass or a failure can still be a skip.
  // A real failure has no skip value and stays with the spec reporter.
  if (type !== "test:pass" && type !== "test:fail") return false;
  return skipActive(event.data?.skip);
}

export default async function* failOnSkip(source) {
  const skipped = [];
  for await (const event of source) {
    if (leftOut(event)) skipped.push(named(event));
  }
  if (skipped.length === 0) return;
  yield `A test was skipped:\n${skipped.map((line) => `- ${line}`).join("\n")}\n`;
  process.exitCode = 1;
}
