// Post-hoc calibration of the option scorer's probe probabilities, and the
// limits the scorer and its config share (src/option-scorer.mjs,
// src/option-eval-config.mjs).
//
// A calibration file holds, for each probe it names, either Platt scaling
// { "a": slope, "b": intercept } or { "temperature": T }, never both:
//
//   { "version": 1, "status": "selected",
//     "probes": { "data_loss": { "a": 1.2, "b": -0.1 }, "roll": { "temperature": 1.5 } } }
//
// The transform is sigmoid(a * logit(p) + b), or sigmoid(logit(p) / T). The
// slope and the temperature are above zero, so a higher raw probability never
// becomes a lower calibrated one. A probe the file does not name is left as it
// was. A file whose status is "candidate" is what
// scripts/calibrate-option-scorer.mjs writes: it is not used until a person
// changes the word to "selected" and names the file in "calibrationFile".
//
// This is a leaf module: Node only. An error names what is wrong and never
// repeats a path, a key or a value.

import { constants } from "node:fs";
import { lstat, open } from "node:fs/promises";
import path from "node:path";

export const MAX_CALIBRATION_FILE_BYTES = 16384;
export const CALIBRATION_VERSION = 1;
export const CALIBRATION_STATUSES = Object.freeze(["selected", "candidate"]);
export const CALIBRATION_KEYS = Object.freeze(["version", "status", "probes", "fit"]);
export const CALIBRATION_FIT_BACKENDS = Object.freeze(["deterministic", "local-logprobs", "jev"]);
export const CALIBRATION_FIT_COUNTS = Object.freeze(["seed", "fit_families", "eval_families", "fit_scenarios", "eval_scenarios"]);
export const MAX_CALIBRATION_FIT_COUNT = 2147483647;

export const MIN_PLATT_SLOPE = 0.05;
export const MAX_PLATT_SLOPE = 20;
export const MIN_PLATT_INTERCEPT = -20;
export const MAX_PLATT_INTERCEPT = 20;
export const MIN_TEMPERATURE = 0.05;
export const MAX_TEMPERATURE = 20;
// A probability is held inside [PROBABILITY_EPSILON, 1 - PROBABILITY_EPSILON] before its logit
// is taken, so 0 and 1 have one.
export const PROBABILITY_EPSILON = 1e-6;

export const DEFAULT_PROBE_CONCURRENCY = 4;
export const MIN_PROBE_CONCURRENCY = 1;
export const MAX_PROBE_CONCURRENCY = 7;
export const DEFAULT_UNCERTAINTY_BAND = Object.freeze([0.25, 0.75]);
export const MAX_CALIBRATION_PATH_CHARS = 1024;

// Why a model backend was not used and the rules answered alone. The list is closed: a score
// that fell back names one of these and nothing else.
export const FALLBACK_REASONS = Object.freeze([
  "calibration-file-missing",
  "calibration-file-unreadable",
  "calibration-file-too-large",
  "calibration-file-invalid",
  "probe-timeout",
  "probe-network-error",
  "probe-redirect-refused",
  "probe-egress-refused",
  "probe-invalid-response",
  "probe-incomplete-batch",
]);

function refuse(message) {
  return new Error(`option-eval config: ${message}`);
}

function invalid(message) {
  return new Error(`option-eval calibration: ${message}`);
}

// A whole number from 1 to 7. Anything else is refused and never moved into the range.
export function checkedProbeConcurrency(value) {
  if (typeof value !== "number" || !Number.isInteger(value) || value < MIN_PROBE_CONCURRENCY || value > MAX_PROBE_CONCURRENCY) {
    throw refuse(`"probeConcurrency" must be a whole number from ${MIN_PROBE_CONCURRENCY} to ${MAX_PROBE_CONCURRENCY}.`);
  }
  return value;
}

// A plain list of exactly two finite numbers, [lo, hi], with 0 <= lo < hi <= 1. A new list.
export function checkedUncertaintyBand(value) {
  const bad = () => refuse('"uncertaintyBand" must be a list of two numbers [lo, hi] with 0 <= lo < hi <= 1.');
  if (!Array.isArray(value)) throw bad();
  const keys = Reflect.ownKeys(value);
  if (keys.length !== 3) throw bad();
  const out = [];
  for (const index of ["0", "1"]) {
    const d = Object.getOwnPropertyDescriptor(value, index);
    if (!d || d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value") || !d.enumerable) throw bad();
    if (typeof d.value !== "number" || !Number.isFinite(d.value)) throw bad();
    out.push(d.value);
  }
  const length = Object.getOwnPropertyDescriptor(value, "length");
  if (!length || length.value !== 2) throw bad();
  if (!(out[0] >= 0 && out[0] < out[1] && out[1] <= 1)) throw bad();
  return out;
}

// The path of a calibration file as it may be written in a config: a plain file path. A home
// shorthand, a URL of any scheme (file://, http://), a path that climbs with "..", and a
// control character are refused. The path is returned as given, and an error never repeats it.
export function checkedCalibrationPath(value) {
  const bad = () => refuse('"calibrationFile" must be a plain file path: no "~", no "..", and no URL.');
  if (typeof value !== "string" || value === "" || value.length > MAX_CALIBRATION_PATH_CHARS) throw bad();
  if (/[\u0000-\u001f\u007f]/.test(value)) throw bad();
  if (value.trim() !== value) throw bad();
  if (value.startsWith("~")) throw bad();
  if (/^[A-Za-z][A-Za-z0-9+.-]*:/.test(value) || value.includes("://")) throw bad();
  if (value.split(/[\\/]/).some((part) => part === ".." || part === "~")) throw bad();
  return value;
}

// The object's own fields, read from their descriptors so no getter is called.
function ownFields(value, allowed, what) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) throw invalid(`${what} must be a JSON object.`);
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) throw invalid(`${what} must be a plain object.`);
  const fields = new Map();
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string") throw invalid(`${what} has a key that is not a name.`);
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (!d || d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value") || !d.enumerable) {
      throw invalid(`every field of ${what} must be a plain value.`);
    }
    if (allowed !== null && !allowed.includes(key)) throw invalid(`${what} has a field that is not known.`);
    fields.set(key, d.value);
  }
  return fields;
}

function boundedNumber(value, min, max) {
  return typeof value === "number" && Number.isFinite(value) && value >= min && value <= max;
}

// One probe's transform, checked: { a, b } or { temperature }, and nothing else.
export function parseProbeCalibration(value) {
  const fields = ownFields(value, ["a", "b", "temperature"], "a probe");
  const platt = fields.has("a") || fields.has("b");
  const temperature = fields.has("temperature");
  if (platt && temperature) throw invalid('a probe takes "a" and "b", or "temperature", never both.');
  if (temperature) {
    if (!boundedNumber(fields.get("temperature"), MIN_TEMPERATURE, MAX_TEMPERATURE)) {
      throw invalid(`"temperature" must be a number from ${MIN_TEMPERATURE} to ${MAX_TEMPERATURE}.`);
    }
    return Object.freeze({ temperature: fields.get("temperature") });
  }
  if (!fields.has("a") || !fields.has("b")) throw invalid('a probe needs "a" and "b", or "temperature".');
  if (!boundedNumber(fields.get("a"), MIN_PLATT_SLOPE, MAX_PLATT_SLOPE)) throw invalid(`"a" must be a number from ${MIN_PLATT_SLOPE} to ${MAX_PLATT_SLOPE}.`);
  if (!boundedNumber(fields.get("b"), MIN_PLATT_INTERCEPT, MAX_PLATT_INTERCEPT)) throw invalid(`"b" must be a number from ${MIN_PLATT_INTERCEPT} to ${MAX_PLATT_INTERCEPT}.`);
  return Object.freeze({ a: fields.get("a"), b: fields.get("b") });
}

function parseFit(value) {
  const fields = ownFields(value, ["backend", ...CALIBRATION_FIT_COUNTS], '"fit"');
  const out = {};
  if (fields.has("backend")) {
    if (!CALIBRATION_FIT_BACKENDS.includes(fields.get("backend"))) throw invalid('"fit.backend" is not a known backend.');
    out.backend = fields.get("backend");
  }
  for (const name of CALIBRATION_FIT_COUNTS) {
    if (!fields.has(name)) continue;
    const count = fields.get(name);
    if (!Number.isInteger(count) || count < 0 || count > MAX_CALIBRATION_FIT_COUNT) throw invalid(`"fit.${name}" must be a whole number.`);
    out[name] = count;
  }
  return Object.freeze(out);
}

// The checked calibration: { version, status, probes, fit? }. knownProbeIds are the ids a probe
// entry may have. Throws one short line for the first thing that is wrong.
export function parseCalibration(value, knownProbeIds) {
  const known = Array.isArray(knownProbeIds) ? knownProbeIds : [];
  const fields = ownFields(value, CALIBRATION_KEYS, "the calibration");
  if (fields.get("version") !== CALIBRATION_VERSION) throw invalid(`"version" must be ${CALIBRATION_VERSION}.`);
  if (!CALIBRATION_STATUSES.includes(fields.get("status"))) throw invalid(`"status" must be one of: ${CALIBRATION_STATUSES.join(", ")}.`);
  if (!fields.has("probes")) throw invalid('"probes" is missing.');
  const probes = {};
  for (const [id, entry] of ownFields(fields.get("probes"), null, '"probes"')) {
    if (!known.includes(id)) throw invalid('"probes" names a probe that is not known.');
    probes[id] = parseProbeCalibration(entry);
  }
  const out = { version: CALIBRATION_VERSION, status: fields.get("status"), probes: Object.freeze(probes) };
  if (fields.has("fit")) out.fit = parseFit(fields.get("fit"));
  return Object.freeze(out);
}

export function logit(p) {
  const held = Math.min(1 - PROBABILITY_EPSILON, Math.max(PROBABILITY_EPSILON, p));
  return Math.log(held / (1 - held));
}

export function sigmoid(x) {
  return 1 / (1 + Math.exp(-x));
}

// The calibrated probability of one probe. With no transform for the probe, p is returned as
// it is. params is a checked entry of parseProbeCalibration.
export function calibrateProbability(p, params) {
  if (!params) return p;
  const x = logit(p);
  if (params.temperature !== undefined) return sigmoid(x / params.temperature);
  return sigmoid(params.a * x + params.b);
}

function failed(reason) {
  return { ok: false, reason, calibration: null };
}

// The bytes behind an open handle, when it is a regular file of at most
// MAX_CALIBRATION_FILE_BYTES: { ok: true, bytes } or { ok: false, reason }. The size is checked
// on the handle, and then one byte more than the limit is asked for, so a file that grew after
// it was checked is refused by what was really read and not by what its size said.
export async function readBoundedHandle(handle) {
  const opened = await handle.stat();
  if (!opened.isFile()) return { ok: false, reason: "calibration-file-unreadable" };
  if (opened.size > MAX_CALIBRATION_FILE_BYTES) return { ok: false, reason: "calibration-file-too-large" };
  const buffer = Buffer.alloc(MAX_CALIBRATION_FILE_BYTES + 1);
  let total = 0;
  while (total < buffer.length) {
    const { bytesRead } = await handle.read(buffer, total, buffer.length - total, total);
    if (!Number.isInteger(bytesRead) || bytesRead <= 0) break;
    total += bytesRead;
  }
  if (total > MAX_CALIBRATION_FILE_BYTES) return { ok: false, reason: "calibration-file-too-large" };
  return { ok: true, bytes: buffer.subarray(0, total) };
}

const READ_FLAGS =(constants.O_RDONLY ?? 0) | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);

// Reads a calibration file. Never throws. { ok: true, calibration } when the file is a regular
// file of at most MAX_CALIBRATION_FILE_BYTES that holds a valid calibration with the status
// "selected", and { ok: false, reason } with one of the four calibration-file-* reasons otherwise.
//
// The file is checked before it is opened and again on the open handle, and at most one byte
// more than the limit is read, so a file that grows while it is read is still refused. A
// symlink, a directory, a FIFO, a socket or a device is not read. A relative path is read from
// root, which is the working directory when none is given.
export async function loadCalibrationFile(file, { knownProbeIds, root } = {}) {
  let target;
  try {
    target = path.resolve(typeof root === "string" && root !== "" ? root : process.cwd(), checkedCalibrationPath(file));
  } catch {
    return failed("calibration-file-unreadable");
  }
  let handle = null;
  let bytes;
  try {
    let info;
    try {
      info = await lstat(target);
    } catch (error) {
      return failed(error?.code === "ENOENT" || error?.code === "ENOTDIR" ? "calibration-file-missing" : "calibration-file-unreadable");
    }
    if (info.isSymbolicLink() || !info.isFile()) return failed("calibration-file-unreadable");
    if (info.size > MAX_CALIBRATION_FILE_BYTES) return failed("calibration-file-too-large");
    try {
      handle = await open(target, READ_FLAGS);
    } catch (error) {
      return failed(error?.code === "ENOENT" ? "calibration-file-missing" : "calibration-file-unreadable");
    }
    const read = await readBoundedHandle(handle);
    if (!read.ok) return failed(read.reason);
    bytes = read.bytes;
  } catch {
    return failed("calibration-file-unreadable");
  } finally {
    if (handle) await handle.close().catch(() => undefined);
  }
  try {
    // Bytes that are not UTF-8 are refused, and so is a byte order mark: the file is JSON and nothing else.
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    if (text.charCodeAt(0) === 0xfeff) return failed("calibration-file-invalid");
    const calibration = parseCalibration(JSON.parse(text), knownProbeIds);
    if (calibration.status !== "selected") return failed("calibration-file-invalid");
    return { ok: true, reason: null, calibration };
  } catch {
    return failed("calibration-file-invalid");
  }
}
