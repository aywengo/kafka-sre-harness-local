import { callWithClassifiedRetry, classifyFailure, classifyThrown, FAILURE_CLASS, inspectRegistryBody } from "./failure-classifier.mjs";

export async function probeRegistry(url, fetchImpl = globalThis.fetch, options = {}) {
  if (!url) {
    return { checked: false, lines: ["Schema Registry URL is not set for this cluster."], failures: [] };
  }
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    return { checked: false, lines: [`Schema Registry URL is not a URL: ${url}`], failures: [] };
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return { checked: false, lines: ["Schema Registry URL must be http or https."], failures: [] };
  }

  const outcome = await callWithClassifiedRetry(async () => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5_000);
    try {
      const response = await fetchImpl(new URL("/subjects", parsed), {
        redirect: "error",
        signal: controller.signal,
      });
      if (!response.ok) {
        const failure = classifyFailure({ status: response.status, message: `HTTP ${response.status}`, collector: "registry" });
        if (failure.class === FAILURE_CLASS.TEMPORARY) {
          const err = new Error(`HTTP ${response.status}`);
          err.failure = failure;
          err.status = response.status;
          throw err;
        }
        return { response, failure };
      }
      return { response, failure: null };
    } catch (error) {
      if (error?.failure) throw error;
      const timedOut = error?.name === "AbortError" || error?.name === "TimeoutError";
      const failure = classifyFailure({
        name: error?.name,
        code: error?.code || error?.cause?.code,
        message: String(error?.message ?? error),
        timedOut,
        collector: "registry",
      });
      const err = new Error(String(error?.message ?? error));
      err.failure = failure;
      err.name = error?.name;
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }, { retryCap: options.retryCap, delay: options.delay });

  if (!outcome.ok) {
    const status = outcome.error?.status;
    if (Number.isInteger(status)) {
      return {
        checked: true,
        lines: [`Schema Registry ${parsed.origin} returned HTTP ${status} for /subjects.`],
        failures: outcome.failure ? [{ ...outcome.failure, inputs: { origin: parsed.origin } }] : [],
      };
    }
    const timedOut = outcome.failure?.class === FAILURE_CLASS.TEMPORARY;
    const reason = timedOut ? "timed out" : "request failed";
    const line = `Schema Registry ${parsed.origin} was not reached (${reason}).`;
    return {
      checked: false,
      lines: [line],
      failures: outcome.failure ? [{ ...outcome.failure, message: line, inputs: { origin: parsed.origin } }] : [],
    };
  }

  const { response, failure } = outcome.value;
  if (!response.ok) {
    return {
      checked: true,
      lines: [`Schema Registry ${parsed.origin} returned HTTP ${response.status} for /subjects.`],
      failures: failure ? [{ ...failure, inputs: { origin: parsed.origin } }] : [],
    };
  }

  let body;
  try {
    body = await response.json();
  } catch (error) {
    const parsedFailure = classifyThrown(Object.assign(error, { contract: "unparseable-json", collector: "registry" }));
    const line = `Schema Registry ${parsed.origin} is reachable, response was not a subject list.`;
    return {
      checked: true,
      lines: [line],
      failures: [{
        ...parsedFailure,
        check: "registry-subject-list",
        message: `CONTRACT_VIOLATION registry-subject-list: ${line}`,
        inputs: { origin: parsed.origin },
      }],
    };
  }

  const contracts = inspectRegistryBody(body, parsed.origin).map((item) => ({ ...item, inputs: { origin: parsed.origin } }));
  const count = Array.isArray(body) ? body.length : null;
  const sample = Array.isArray(body) ? body.slice(0, 15).join(", ") : "";
  const countText = count == null ? "response was not a subject list" : `${count} subjects`;
  const sampleText = sample ? ` Sample: ${sample}` : "";
  return {
    checked: true,
    lines: [`Schema Registry ${parsed.origin} is reachable, ${countText}.${sampleText}`],
    failures: contracts,
  };
}
