export async function probeRegistry(url, fetchImpl = globalThis.fetch) {
  if (!url) {
    return { checked: false, lines: ["Schema Registry URL is not set for this cluster."] };
  }
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    return { checked: false, lines: [`Schema Registry URL is not a URL: ${url}`] };
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return { checked: false, lines: ["Schema Registry URL must be http or https."] };
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 5_000);
  try {
    const response = await fetchImpl(new URL("/subjects", parsed), {
      redirect: "error",
      signal: controller.signal,
    });
    if (!response.ok) {
      return { checked: true, lines: [`Schema Registry ${parsed.origin} returned HTTP ${response.status} for /subjects.`] };
    }
    const body = await response.json();
    const count = Array.isArray(body) ? body.length : null;
    const sample = Array.isArray(body) ? body.slice(0, 15).join(", ") : "";
    const countText = count == null ? "response was not a subject list" : `${count} subjects`;
    const sampleText = sample ? ` Sample: ${sample}` : "";
    return { checked: true, lines: [`Schema Registry ${parsed.origin} is reachable, ${countText}.${sampleText}`] };
  } catch (error) {
    const reason = error?.name === "AbortError" ? "timed out" : "request failed";
    return { checked: false, lines: [`Schema Registry ${parsed.origin} was not reached (${reason}).`] };
  } finally {
    clearTimeout(timer);
  }
}
