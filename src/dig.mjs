import { execFile } from "node:child_process";
import { mkdir, readFile, readdir, stat, unlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

// "Dig" hands a cause bundle to another agent: a new terminal window, in a
// configured directory, running a configured agent command with the bundle as
// its first prompt. What runs is fixed by config/dig.json, never by the page:
// the browser says which cause, and nothing else.
//
//   { "directory": "~/projects", "command": "my-agent",
//     "args": [], "promptVia": "argument", "preface": "..." }

export const DEFAULT_PREFACE = [
  "You are asked to investigate a Kafka incident found by the kafka-sre harness.",
  "Find the root cause and say what would fix it. Read and diagnose first; do not change anything on a cluster or in a repository without asking me.",
  "The harness's own findings follow.",
].join(" ");

const PROMPT_VIA = ["argument", "clipboard"];
// An executable by name or path. A leading "/" is an absolute path and "./"
// is a relative one. A bare slash, a trailing slash, a ".." segment, a leading
// "-", whitespace, and anything a shell would read as syntax are out.
const COMMAND_SEGMENT = "[A-Za-z0-9_][A-Za-z0-9_.-]*";
export const COMMAND = new RegExp(`^(?:\\./(?:${COMMAND_SEGMENT}/)*${COMMAND_SEGMENT}|/(?:${COMMAND_SEGMENT}/)*${COMMAND_SEGMENT}|${COMMAND_SEGMENT}(?:/${COMMAND_SEGMENT})*)$`);
const HARNESS_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PROMPT_KEEP_MS = 7 * 24 * 3600 * 1000;

export function expandHome(value, home = os.homedir()) {
  const text = String(value ?? "");
  if (text === "~") return home;
  return text.startsWith("~/") ? path.join(home, text.slice(2)) : text;
}

// The config, or null when there is none (the button is then not shown).
// A file that exists but is wrong throws, saying what to fix.
export async function loadDigConfig(file, home = os.homedir()) {
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return null;
    throw error;
  }
  let value;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new Error(`${file} is not valid JSON.`);
  }
  return normalizeDigConfig(value, home);
}

export function normalizeDigConfig(value, home = os.homedir()) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("dig config must be an object.");
  if (value.enabled === false) return null;
  const command = String(value.command ?? "").trim();
  if (!COMMAND.test(command)) throw new Error('dig config needs "command": the agent to run, such as "my-agent" (a name or path, no spaces or shell characters).');
  const directory = path.resolve(expandHome(value.directory || "~", home));
  const args = value.args ?? [];
  if (!Array.isArray(args) || args.some((arg) => typeof arg !== "string" || /[\0\n]/.test(arg))) throw new Error('dig config "args" must be a list of strings.');
  const promptVia = value.promptVia ?? "argument";
  if (!PROMPT_VIA.includes(promptVia)) throw new Error('dig config "promptVia" must be one of: ' + PROMPT_VIA.join(", ") + ".");
  const terminal = value.terminal ?? "Terminal";
  if (terminal !== "Terminal") throw new Error('dig config "terminal" must be "Terminal" (macOS Terminal.app), the only one supported.');
  const preface = value.preface === undefined ? DEFAULT_PREFACE : String(value.preface);
  return { label: buttonLabel(value.label, "Dig"), command, args, directory, promptVia, terminal, preface };
}

// The words on a button: short, one line, and plain text (the page escapes it).
export function buttonLabel(value, fallback) {
  if (value === undefined || value === null || value === "") return fallback;
  const label = String(value).trim();
  if (!label || label.length > 20 || /[\0\n<>]/.test(label)) throw new Error('"label" is the words on the button: one line of at most 20 characters.');
  return label;
}

// An agent the dashboard can start in a terminal with a cause as its first
// prompt, with its command, arguments and starting directory already filled in:
// the config then holds only what differs. It starts in the harness's own
// directory by default, so the project's rules, skills and write gate are the
// ones that apply to it.
export const AGENT_PRESETS = {
  claude: { label: "Claude", file: "claude.json", command: "claude", args: [] },
  // A preset with a launcher never runs its command directly. The button runs
  // `node <launcher> [--opencode-bin <command>] -- <args>`, and the launcher
  // starts the command only after its checks pass.
  opencode: { label: "OpenCode", file: "opencode.json", command: "opencode", args: ["--prompt"], launcher: "scripts/opencode-safe.mjs" },
};

export function normalizeAgentConfig(value, preset, { harnessDir = "", preface, home = os.homedir() } = {}) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`${preset.file} must be an object.`);
  if (value.enabled === false) return null;
  const config = normalizeDigConfig({
    command: preset.command,
    args: preset.args,
    directory: harnessDir || "~",
    preface,
    ...value,
  }, home);
  const label = buttonLabel(value.label, preset.label);
  if (!preset.launcher) return { ...config, label };
  // config.command was checked above, so it is safe to hand on as a plain argument.
  const launcher = path.resolve(harnessDir || HARNESS_ROOT, preset.launcher);
  const named = value.command === undefined ? [] : ["--opencode-bin", config.command];
  return { ...config, label, command: "node", args: [launcher, ...named, "--", ...config.args] };
}

export async function loadAgentConfig(file, preset, options = {}) {
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return null;
    throw error;
  }
  let value;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new Error(`${file} is not valid JSON.`);
  }
  return normalizeAgentConfig(value, preset, options);
}

export function buildPrompt(config, markdown) {
  return `${config.preface ? `${config.preface}\n\n` : ""}${markdown}\n`;
}

// POSIX single quoting: safe for any text, including quotes and newlines.
export function shellQuote(text) {
  return `'${String(text).replaceAll("'", `'\\''`)}'`;
}

// What the new terminal types. The prompt is read from a file by the shell, so
// it is never escaped into the command line itself.
export function buildShellLine(config, promptFile) {
  const run = [config.command, ...config.args.map(shellQuote)].join(" ");
  const go = `cd ${shellQuote(config.directory)}`;
  if (config.promptVia === "clipboard") {
    return `${go} && pbcopy < ${shellQuote(promptFile)} && echo 'The prompt is on your clipboard: paste it into the agent with Cmd-V.' && ${run}`;
  }
  return `${go} && ${run} "$(cat ${shellQuote(promptFile)})"`;
}

function appleScriptString(text) {
  return `"${String(text).replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
}

async function pruneOld(dir, now) {
  let names = [];
  try {
    names = await readdir(dir);
  } catch {
    return;
  }
  await Promise.all(names.map(async (name) => {
    const file = path.join(dir, name);
    try {
      if (now.getTime() - (await stat(file)).mtimeMs > PROMPT_KEEP_MS) await unlink(file);
    } catch {
      // Already gone, or not ours to remove: nothing to do.
    }
  }));
}

// Write the prompt where only this user can read it, and open the terminal.
export async function launchDig(config, markdown, options = {}) {
  const { stateDir, now = new Date(), execImpl = execFileAsync, platform = process.platform } = options;
  if (platform !== "darwin") throw new Error("Dig opens macOS Terminal, so it only works on a Mac.");
  if (!stateDir) throw new Error("Dig has nowhere to keep the prompt.");
  const dir = path.join(stateDir, "dig");
  await mkdir(dir, { recursive: true, mode: 0o700 });
  await pruneOld(dir, now);
  const file = path.join(dir, `${now.toISOString().replace(/[:.]/g, "-")}-${Math.random().toString(36).slice(2, 8)}.md`);
  await writeFile(file, buildPrompt(config, markdown), { mode: 0o600, flag: "wx" });
  const script = [
    'tell application "Terminal"',
    "activate",
    `do script ${appleScriptString(buildShellLine(config, file))}`,
    "end tell",
  ].join("\n");
  try {
    await execImpl("osascript", ["-e", script], { timeout: 15_000 });
  } catch (error) {
    const first = String(error?.stderr || error?.message || error).trim().split("\n")[0].slice(0, 200);
    throw new Error(`Terminal could not be opened: ${first}`);
  }
  return { file, directory: config.directory, command: config.command, promptVia: config.promptVia };
}
