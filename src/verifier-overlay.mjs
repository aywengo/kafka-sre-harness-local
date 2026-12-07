// Private knowledge for the loopback verifier. The service takes one overlay
// directory (--overlay-dir), reads it once at startup, and never follows a
// link. This module copies the operator's runbooks and curated memory skills
// into one staged folder under .state/ with plain reads and writes, so every
// staged file is a regular file with a link count of 1. It does not read file
// contents for secrets: the service does its own credential scan.

import { constants } from "node:fs";
import { chmod, lstat, mkdir, open, readdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { PROTECTED_SKILLS } from "./memory.mjs";
import { CONFIG_FILE, DEFAULT_RISK_JUDGE, parseRiskJudgeConfig } from "./risk-judge-config.mjs";
import { VERIFIER_COMMIT, relativeSourcePath, resolveVerifierUrl } from "./verifier.mjs";

export const STAGE_DIR = ".state/verifier-overlay";
export { CONFIG_FILE };
export const MAX_FILE_BYTES = 262144;
export const MAX_DEPTH = 8;
export const NAME_RULE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/;
export const SKILL_NAME_RULE = /^[a-z0-9][a-z0-9-]{0,63}$/;
const SUFFIXES = new Set([".md", ".yaml", ".yml"]);

export const DEFAULT_OVERLAY_CONFIG = Object.freeze({ runbooks: true, skills: Object.freeze([]) });

function plain(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function parseOverlaySection(value) {
  if (value.overlay === undefined) return { runbooks: true, skills: [] };
  if (!plain(value.overlay)) throw new Error(`${CONFIG_FILE} overlay must be an object.`);
  for (const key of Object.keys(value.overlay)) {
    if (key !== "runbooks" && key !== "skills") throw new Error(`${CONFIG_FILE} overlay has an unknown key: ${key}.`);
  }
  const runbooks = value.overlay.runbooks ?? true;
  if (typeof runbooks !== "boolean") throw new Error(`${CONFIG_FILE} overlay.runbooks must be true or false.`);
  const skills = value.overlay.skills ?? [];
  if (!Array.isArray(skills)) throw new Error(`${CONFIG_FILE} overlay.skills must be an array of skill names.`);
  const seen = new Set();
  for (const name of skills) {
    if (typeof name !== "string" || !SKILL_NAME_RULE.test(name)) throw new Error(`${CONFIG_FILE} overlay.skills has a bad skill name.`);
    if (PROTECTED_SKILLS.has(name)) throw new Error(`${CONFIG_FILE} overlay.skills names ${name}, which ships with the repo and is not memory.`);
    if (seen.has(name)) throw new Error(`${CONFIG_FILE} overlay.skills names ${name} twice.`);
    seen.add(name);
  }
  return { runbooks, skills: [...skills] };
}

// The whole file: the overlay and the risk judge switch. Returns
// { overlay, riskJudge } or throws one short line.
export function parseVerifierConfig(value) {
  if (!plain(value)) throw new Error(`${CONFIG_FILE} must be a JSON object.`);
  for (const key of Object.keys(value)) {
    if (key !== "overlay" && key !== "riskJudge") throw new Error(`${CONFIG_FILE} has an unknown key: ${key}.`);
  }
  return { overlay: parseOverlaySection(value), riskJudge: parseRiskJudgeConfig(value.riskJudge) };
}

// Checks the parsed shape. Returns { runbooks, skills } or throws one short line.
// A riskJudge key is checked too, and is not part of the result.
export function parseOverlayConfig(value) {
  return parseVerifierConfig(value).overlay;
}

// A missing file means the defaults (the judge is off). A file that cannot be
// read or parsed is an error, so it never reads as "off" for an operator who
// switched the judge on.
export async function loadVerifierConfig(root) {
  const file = path.join(root, CONFIG_FILE);
  let text;
  try {
    text = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return parseVerifierConfig({});
    throw new Error(`${CONFIG_FILE} could not be read.`);
  }
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error(`${CONFIG_FILE} is not valid JSON.`);
  }
  return parseVerifierConfig(parsed);
}

export async function loadOverlayConfig(root) {
  return (await loadVerifierConfig(root)).overlay;
}

async function statOrNull(file) {
  try {
    return await lstat(file);
  } catch (error) {
    if (error?.code === "ENOENT" || error?.code === "ENOTDIR") return null;
    throw error;
  }
}

// Removes the old stage. Only that exact directory goes, and only after its
// resolved path is checked to be inside <root>/.state/.
async function removeStage(root) {
  const stateDir = path.join(root, ".state");
  const stateStat = await statOrNull(stateDir);
  if (!stateStat) return;
  if (stateStat.isSymbolicLink() || !stateStat.isDirectory()) throw new Error(".state is not a plain directory.");
  const realState = await realpath(stateDir);
  const stage = path.join(realState, "verifier-overlay");
  if (!stage.startsWith(`${realState}${path.sep}`)) throw new Error("The stage path is outside .state.");
  await rm(stage, { recursive: true, force: true });
}

async function ensureDir(dir) {
  await mkdir(dir, { recursive: true, mode: 0o700 });
  await chmod(dir, 0o700);
}

// Opens the source without following a link, checks the open handle, and
// copies from that handle. Returns false (nothing written) when the source is a
// link, not a regular file, or over the size bound.
export async function copyRegularFile(from, to) {
  let handle;
  try {
    handle = await open(from, constants.O_RDONLY | constants.O_NOFOLLOW);
  } catch {
    return false;
  }
  try {
    const info = await handle.stat();
    if (!info.isFile() || info.size > MAX_FILE_BYTES) return false;
    const bytes = await handle.readFile();
    if (bytes.length > MAX_FILE_BYTES) return false;
    await writeFile(to, bytes, { flag: "wx", mode: 0o600 });
    await chmod(to, 0o600);
    return true;
  } finally {
    await handle.close();
  }
}

async function copyTree(from, to, depth, counts) {
  let entries;
  try {
    entries = await readdir(from);
  } catch {
    counts.skipped += 1;
    return;
  }
  entries.sort();
  for (const name of entries) {
    if (name.startsWith(".") || !NAME_RULE.test(name)) {
      counts.skipped += 1;
      continue;
    }
    const source = path.join(from, name);
    const info = await lstat(source);
    if (info.isDirectory()) {
      if (depth + 1 > MAX_DEPTH) {
        counts.skipped += 1;
        continue;
      }
      const target = path.join(to, name);
      await ensureDir(target);
      await copyTree(source, target, depth + 1, counts);
    } else if (info.isFile() && SUFFIXES.has(path.extname(name)) && await copyRegularFile(source, path.join(to, name))) {
      counts.files += 1;
    } else {
      counts.skipped += 1;
    }
  }
}

async function memorySkillFile(root, name) {
  const dir = await statOrNull(path.join(root, "skills", name));
  const file = await statOrNull(path.join(root, "skills", name, "SKILL.md"));
  if (!dir || dir.isSymbolicLink() || !dir.isDirectory() || !file || !file.isFile()) {
    throw new Error(`Skill ${name} has no skills/${name}/SKILL.md file.`);
  }
  return file;
}

// Builds the stage from empty. Returns { dir, files, skipped }, where dir is
// relative to root, or null when nothing was staged (and no stage is left).
export async function stageOverlay(root, config = DEFAULT_OVERLAY_CONFIG) {
  const settings = parseOverlayConfig({ overlay: { runbooks: config.runbooks, skills: [...(config.skills ?? [])] } });
  const skillNames = settings.skills;
  for (const name of skillNames) await memorySkillFile(root, name);
  await removeStage(root);
  const counts = { files: 0, skipped: 0 };
  const stage = path.join(root, STAGE_DIR);
  // An existing .state is the operator's: its mode is left alone.
  await mkdir(path.join(root, ".state"), { recursive: true, mode: 0o700 });
  await ensureDir(stage);
  if (settings.runbooks) {
    const source = path.join(root, "runbooks");
    const info = await statOrNull(source);
    if (info?.isSymbolicLink()) {
      counts.skipped += 1;
    } else if (info?.isDirectory()) {
      const target = path.join(stage, "runbooks");
      await ensureDir(target);
      await copyTree(source, target, 1, counts);
    }
  }
  for (const name of skillNames) {
    const target = path.join(stage, "skills", name);
    await ensureDir(target);
    if (await copyRegularFile(path.join(root, "skills", name, "SKILL.md"), path.join(target, "SKILL.md"))) counts.files += 1;
    else counts.skipped += 1;
  }
  if (counts.files === 0) {
    await removeStage(root);
    return { dir: null, files: 0, skipped: counts.skipped };
  }
  return { dir: STAGE_DIR, files: counts.files, skipped: counts.skipped };
}

// The command that starts the pinned service. The host is only ever loopback,
// taken from the verifier URL the harness itself accepts. No option, flag or
// variable names another bind address. The overlay path stays relative. The
// judge flags are added only for a riskJudge that is enabled, and the same
// rules that read the config are applied again before they are written.
export function verifierLaunch({ env = process.env, overlayDir = null, port, riskJudge = DEFAULT_RISK_JUDGE } = {}) {
  const url = resolveVerifierUrl({ baseUrl: env.KAFKA_SRE_VERIFIER_URL ?? "" });
  if (!url) throw new Error("KAFKA_SRE_VERIFIER_URL must be http on 127.0.0.1, localhost or ::1, with no path or user information.");
  const bare = url.hostname.startsWith("[") ? url.hostname.slice(1, -1) : url.hostname;
  const host = bare === "::1" ? "::1" : bare === "127.0.0.1" || bare === "localhost" ? "127.0.0.1" : null;
  if (host === null) throw new Error("The verifier host must be loopback.");
  const chosen = String(port ?? (url.port || "80"));
  if (!/^\d{1,5}$/.test(chosen) || Number(chosen) > 65535) throw new Error("The verifier port is not valid.");
  const args = [
    "--from",
    `git+https://github.com/aywengo/kafka-sre-verifier-mcp@${VERIFIER_COMMIT}`,
    "kafka-sre-verifier-mcp",
    "--transport",
    "http",
    "--host",
    host,
    "--port",
    chosen,
    "--audit-log",
  ];
  if (overlayDir !== null) {
    if (typeof overlayDir !== "string" || !relativeSourcePath(overlayDir)) throw new Error("The overlay path must be relative.");
    args.push("--overlay-dir", overlayDir);
  }
  const judge = parseRiskJudgeConfig(riskJudge);
  if (judge.enabled) {
    args.push("--enable-risk-judge", "--judge-url", judge.url, "--judge-model", judge.model, "--judge-timeout-ms", String(judge.timeoutMs));
  }
  return { command: "uvx", args };
}
