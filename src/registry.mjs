import { callWithClassifiedRetry, classifyFailure, classifyThrown, FAILURE_CLASS, inspectRegistryBody } from "./failure-classifier.mjs";
import { scrubText } from "./scrub.mjs";
import { canonicalJson } from "./verifier.mjs";

export const SCHEMA_SUBJECT = /^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$/;
export const COMPATIBILITY_LEVELS = Object.freeze([
  "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE",
]);
export const SUBJECT_COMPATIBILITY_KIND = "SchemaSubjectCompatibility";

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);
const REGISTRY_TIMEOUT_MS = 5_000;

// One read-only GET with no redirect and a 5 second bound. A status the
// classifier calls temporary is thrown, so it is retried. Any other status
// comes back as { status, body }, with body null when it is not JSON.
async function registryGet(target, fetchImpl, options) {
  return callWithClassifiedRetry(async () => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), REGISTRY_TIMEOUT_MS);
    try {
      const response = await fetchImpl(target, {
        method: "GET",
        redirect: "error",
        signal: controller.signal,
        headers: { accept: "application/vnd.schemaregistry.v1+json, application/json" },
      });
      if (!response.ok) {
        const failure = classifyFailure({ status: response.status, message: `HTTP ${response.status}`, collector: "registry" });
        if (failure.class === FAILURE_CLASS.TEMPORARY) {
          const err = new Error(`HTTP ${response.status}`);
          err.failure = failure;
          err.status = response.status;
          throw err;
        }
        return { status: response.status, body: null };
      }
      let body = null;
      try {
        body = await response.json();
      } catch {
        body = null;
      }
      return { status: response.status, body };
    } catch (error) {
      if (error?.failure) throw error;
      const timedOut = error?.name === "AbortError" || error?.name === "TimeoutError";
      const err = new Error(timedOut ? "timed out" : "request failed");
      err.failure = classifyFailure({
        name: error?.name,
        code: error?.code || error?.cause?.code,
        message: String(error?.message ?? error),
        timedOut,
        collector: "registry",
      });
      err.name = error?.name;
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }, { retryCap: options.retryCap, delay: options.delay });
}

// The compatibility level and the registered version numbers of one subject,
// for ksre:collector/inspect-schema-compatibility. It sends GET only: the
// subject's /config (the global /config when the subject has none of its own)
// and /subjects/<subject>/versions. It never reads a schema body or a message.
//
// options: { cluster, namespace, kafka, fetchImpl, env, retryCap, delay }.
// Returns { ok, status, code, payload, error, return_code, stdout, stderr }.
// return_code is 0 only when the level is a known one and at least one version
// is registered: a policy mode with no registered schema is not evidence about
// a schema, so it is return_code 1 with an empty stdout. In a sandbox
// (KAFKA_SRE_SANDBOX=1) a registry that is not on loopback is refused before
// any request. Never throws.
export async function probeSubjectCompatibility(url, subject, options = {}) {
  const fail = (code, message, status = null, payload = null) => {
    const error = scrubText(String(message));
    return { ok: false, status, code, payload, error, return_code: 1, stdout: "", stderr: error };
  };
  if (typeof subject !== "string" || !SCHEMA_SUBJECT.test(subject)) {
    return fail("invalid-subject", "The subject is not a Schema Registry subject name of letters, digits, dots, dashes and underscores.");
  }
  if (typeof url !== "string" || url.trim() === "") return fail("unconfigured-registry", "Schema Registry URL is not set for this cluster.");
  let parsed;
  try {
    parsed = new URL(url.trim());
  } catch {
    return fail("invalid-url", "Schema Registry URL is not a URL.");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return fail("invalid-url", "Schema Registry URL must be http or https.");
  if (parsed.username !== "" || parsed.password !== "") return fail("invalid-url", "Schema Registry URL must not carry a user or a password.");
  const sandboxed = options.env?.KAFKA_SRE_SANDBOX === "1" || process.env.KAFKA_SRE_SANDBOX === "1";
  if (sandboxed && !LOOPBACK_HOSTS.has(parsed.hostname)) {
    return fail("refused-sandbox", "refused-sandbox: a sandbox rehearsal reads a Schema Registry on loopback only, so no request was sent.");
  }
  const fetchImpl = typeof options.fetchImpl === "function" ? options.fetchImpl : globalThis.fetch;
  if (typeof fetchImpl !== "function") return fail("no-fetch", "No HTTP client is available, so the registry was not called.");

  const name = encodeURIComponent(subject);
  const get = async (pathname) => {
    const outcome = await registryGet(new URL(pathname, parsed.origin), fetchImpl, options);
    if (outcome.ok) return outcome.value;
    const status = Number.isInteger(outcome.error?.status) ? outcome.error.status : null;
    return { failed: true, status, reason: status === null ? String(outcome.error?.message ?? "request failed") : `HTTP ${status}` };
  };
  const unreached = (what, answer) => fail(
    answer.status === null ? "unreachable" : "http-error",
    answer.status === null
      ? `Schema Registry ${parsed.origin} was not reached for ${what} (${answer.reason}).`
      : `Schema Registry ${parsed.origin} returned HTTP ${answer.status} for ${what}.`,
    answer.status,
  );

  let compatibilityScope = "subject";
  let config = await get(`/config/${name}`);
  if (!config.failed && config.status === 404) {
    compatibilityScope = "global";
    config = await get("/config");
  }
  if (config.failed) return unreached("the compatibility config", config);
  if (config.status !== 200) return unreached("the compatibility config", { status: config.status });
  const body = config.body;
  const level = body && typeof body === "object" && !Array.isArray(body) ? (body.compatibilityLevel ?? body.compatibility) : undefined;
  if (typeof level !== "string" || !COMPATIBILITY_LEVELS.includes(level)) {
    return fail("contract-violation", `Schema Registry ${parsed.origin} did not answer with a known compatibility level.`, config.status);
  }

  const listed = await get(`/subjects/${name}/versions`);
  if (listed.failed) return unreached("the subject's versions", listed);
  if (listed.status !== 200 && listed.status !== 404) return unreached("the subject's versions", { status: listed.status });
  // Only what the registry listed counts: a 404, a body that is not a list, or
  // an entry that is not a positive whole number leaves no version.
  const versions = listed.status === 200 && Array.isArray(listed.body) && listed.body.every((item) => Number.isInteger(item) && item >= 1)
    ? [...listed.body]
    : [];
  const payload = {
    kind: SUBJECT_COMPATIBILITY_KIND,
    cluster: typeof options.cluster === "string" ? options.cluster : "",
    namespace: typeof options.namespace === "string" ? options.namespace : "",
    ...(typeof options.kafka === "string" && options.kafka !== "" ? { kafka: options.kafka } : {}),
    subject,
    compatibilityLevel: level,
    compatibilityScope,
    versionCount: versions.length,
    versions,
  };
  if (versions.length === 0) {
    return fail("no-registered-versions", `Schema Registry ${parsed.origin} lists no registered schema version for the subject, so its compatibility level alone observes nothing.`, listed.status, payload);
  }
  return { ok: true, status: 200, code: null, payload, error: "", return_code: 0, stdout: scrubText(canonicalJson(payload)), stderr: "" };
}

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
