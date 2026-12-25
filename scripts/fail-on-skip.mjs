// Node exits 0 when a test is skipped. This reporter names each skipped test and
// fails the run. Keep the spec reporter beside it so a failure is still printed.

function named(event) {
  const data = event?.data ?? {};
  const name = typeof data.name === "string" && data.name ? data.name : "(unnamed)";
  const file = typeof data.file === "string" ? data.file : "";
  const why = typeof data.skip === "string" && data.skip ? ` (${data.skip})` : "";
  return file ? `${name}${why}\n  ${file}` : `${name}${why}`;
}

function leftOut(event) {
  if (event?.type === "test:skip") return true;
  return event?.type === "test:pass" && Boolean(event.data?.skip);
}

export default async function* failOnSkip(source) {
  const skipped = [];
  for await (const event of source) {
    if (leftOut(event)) skipped.push(named(event));
  }
  if (skipped.length === 0) return;
  process.stderr.write(`A test was skipped:\n${skipped.map((line) => `- ${line}`).join("\n")}\n`);
  process.exitCode = 1;
}
