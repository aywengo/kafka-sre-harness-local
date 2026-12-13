// Layered sandbox for a rehearsal run.
//
// Layer A is an ephemeral workdir: outbox, memory, and state stay there,
// Slack/Teams/email are refused, and every environment is read-only.
// Layer B is a real containment boundary. auto picks one that exists and
// never runs the command on the host when the chosen backend is missing.
// bwrap and containers cannot filter "loopback only", so that combination
// is refused instead of being described as isolated.

import { spawn } from "node:child_process";
import { constants } from "node:fs";
import { access, appendFile, mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { scrubText } from "./scrub.mjs";

export const BACKENDS = Object.freeze(["seatbelt", "bwrap", "docker", "podman"]);
export const NETWORKS = Object.freeze(["none", "loopback", "host"]);
// A container --ro-bind uses the same path as its mount target. These are
// the paths the runtime and this launcher already own inside the container.
export const RESERVED_CONTAINER_PATHS = Object.freeze([
  "/", "/workspace", "/sandbox", "/tmp", "/etc", "/proc", "/dev", "/usr", "/bin", "/sbin", "/lib", "/lib64",
]);
export const HARNESS_COMMANDS = Object.freeze([
  "triage", "health", "dig", "propose", "gate", "memory", "loops", "runbooks", "journal", "diagnose",
]);
export const DEFAULT_IMAGE = "kafka-sre-sandbox:local";
export const BWRAP_SYSTEM_DIRS = Object.freeze([
  "/usr", "/bin", "/lib", "/lib64", "/etc", "/opt", "/sbin", "/usr/local",
]);
const SYSTEM_READ = Object.freeze([
  "/usr", "/bin", "/sbin", "/opt", "/System", "/Library", "/dev",
  "/private/etc", "/etc", "/usr/local", "/opt/homebrew", "/private/var/db",
]);
const KNOWN_FLAGS = new Set([
  "backend", "network", "offline", "kubeconfig", "context", "config", "workdir",
  "keep-workdir", "image", "memory-limit", "pids-limit", "ro-bind", "dry-run", "json",
]);
// The CLI shares these path flags with every command. The sandbox workdir owns
// outbox, memory, state, and audit, so the values are accepted and not applied.
const PLACE_FLAGS = new Set([
  "outbox", "memory", "audit", "state", "loop-state", "journal-state", "lock",
  "correlation-id", "incident-id",
]);
const KEEP_ENV = ["PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TERM"];
const STRIP_EXACT = new Set([
  "GOOGLE_APPLICATION_CREDENTIALS", "GITHUB_TOKEN", "GH_TOKEN",
  "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "SSH_AUTH_SOCK", "KUBECONFIG",
]);
const STRIP_PREFIXES = ["AWS_", "GCP_", "SLACK_", "OPENCODE_CONFIG"];
const LOOPBACK_URLS = ["OMLX_URL", "VERIFIER_URL", "KAFKA_SRE_VERIFIER_URL"];
const STATE_DEFAULTS = new Set(["state", "loop-state", "journal-state", "lock", "audit"]);
const IMAGE_NAME = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,200}$/;
const MEMORY_LIMIT = /^\d+(\.\d+)?([bBkKmMgG])?$/;
const PIDS_LIMIT = /^[1-9]\d{0,4}$/;

export function harnessRoot() {
  return path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
}

export function autoOrder(platform) {
  if (platform === "darwin") return ["seatbelt", "docker", "podman"];
  if (platform === "linux") return ["bwrap", "podman", "docker"];
  return ["docker", "podman"];
}

// A path that will be pasted into an SBPL profile. Quotes, backslashes,
// parentheses, and control characters can close a rule or start another one.
export function assertProfilePath(filePath) {
  const value = String(filePath ?? "");
  if (value === "" || /["\\()\u0000-\u001f\u007f]/.test(value)) {
    throw new Error("Refusing a path that contains a quote, backslash, parenthesis, or control character.");
  }
  return value;
}

function sbQuote(filePath) {
  return `"${assertProfilePath(filePath)}"`;
}

function uniquePaths(list) {
  const seen = new Set();
  const out = [];
  for (const item of list) {
    if (!item || seen.has(item)) continue;
    seen.add(item);
    out.push(item);
  }
  return out;
}

async function pathAliases(filePath) {
  const logical = path.resolve(filePath);
  try {
    const real = await realpath(logical);
    return real === logical ? [] : [real];
  } catch {
    return [];
  }
}

export function sensitivePaths(home) {
  const root = assertProfilePath(home);
  return [
    path.join(root, ".ssh"),
    path.join(root, ".aws"),
    path.join(root, ".gnupg"),
    path.join(root, ".config", "gh"),
    path.join(root, ".kube"),
    path.join(root, ".netrc"),
    path.join(root, ".npmrc"),
    path.join(root, ".docker"),
    path.join(root, "Library", "Keychains"),
  ];
}

export function clampClusterTrust(config) {
  if (!config || typeof config !== "object" || Array.isArray(config)) {
    throw new Error("Cluster config must be an object.");
  }
  const copy = structuredClone(config);
  let lists = 0;
  for (const key of ["environments", "clusters"]) {
    if (copy[key] === undefined) continue;
    if (!Array.isArray(copy[key])) throw new Error(`Cluster config "${key}" must be a list.`);
    lists += 1;
    for (const entry of copy[key]) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
        throw new Error("Cluster config has an environment that is not an object.");
      }
      entry.trust = "read-only";
    }
  }
  if (lists === 0) throw new Error("Cluster config needs an environments list.");
  return copy;
}

export function isLoopbackUrl(value) {
  if (typeof value !== "string" || value === "") return false;
  let url;
  try {
    url = new URL(value);
  } catch {
    return false;
  }
  if (url.username || url.password) return false;
  if (url.protocol !== "http:" && url.protocol !== "https:") return false;
  const host = url.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  return host === "127.0.0.1" || host === "::1" || host === "localhost";
}

function strippedName(key) {
  if (STRIP_EXACT.has(key)) return true;
  return STRIP_PREFIXES.some((prefix) => key.startsWith(prefix));
}

// The child gets a short allowlist plus the sandbox variables. Everything
// named in the strip list is omitted even if it would otherwise be kept.
export function buildSandboxEnv(parent, options) {
  const env = {};
  for (const key of KEEP_ENV) {
    const value = parent[key];
    if (typeof value !== "string" || value === "" || /[\r\n\0]/.test(value)) continue;
    if (!strippedName(key)) env[key] = value;
  }
  env.KAFKA_SRE_SANDBOX = "1";
  env.KAFKA_SRE_SANDBOX_BACKEND = options.backend;
  env.KAFKA_SRE_SANDBOX_WORKDIR = options.workdir;
  env.KAFKA_SRE_NO_DELIVERY = "1";
  env.HOME = options.home;
  env.TMPDIR = options.tmpdir;
  if (options.configPath) {
    env.KAFKA_SRE_SANDBOX_CONFIG = options.configPath;
    env.KAFKA_SRE_CONFIG = options.configPath;
  }
  if (options.offline) env.KUBECONFIG = "/dev/null";
  else if (options.kubeconfig) env.KUBECONFIG = options.kubeconfig;
  for (const key of LOOPBACK_URLS) {
    const value = parent[key];
    if (value === undefined || value === "") continue;
    if (typeof value !== "string" || !isLoopbackUrl(value)) {
      return {
        ok: false,
        reason: `${key} is not a loopback URL (127.0.0.1, ::1, or localhost). Refusing to pass it into the sandbox.`,
      };
    }
    env[key] = value;
  }
  const stripped = Object.keys(parent).filter((key) => strippedName(key)).sort();
  return { ok: true, env, stripped };
}

export function sandboxWorkdir(env = process.env) {
  const raw = env.KAFKA_SRE_SANDBOX_WORKDIR;
  if (typeof raw !== "string" || raw.trim() === "") return "";
  return path.resolve(raw);
}

// Default --outbox, --memory, and --state (and the state files next to them)
// stay under the sandbox workdir when that variable is set. An explicit flag
// is the caller's choice and is not rewritten here.
export function resolveDefaultPath(name, fallback, env = process.env) {
  const root = sandboxWorkdir(env);
  if (!root) return path.resolve(fallback);
  if (name === "outbox") return path.join(root, "outbox");
  if (name === "memory") return path.join(root, "memory");
  if (STATE_DEFAULTS.has(name)) {
    if (path.isAbsolute(fallback)) return path.resolve(fallback);
    return path.resolve(root, fallback);
  }
  return path.resolve(fallback);
}

export function selectBackend({ platform, requested, available }) {
  const name = requested || "auto";
  if (name !== "auto" && !BACKENDS.includes(name)) {
    return { ok: false, backend: "", reason: `Unknown backend "${name}". Use auto, seatbelt, bwrap, docker, or podman.` };
  }
  if (name !== "auto") {
    if (!available[name]) {
      return {
        ok: false,
        backend: "",
        reason: `${name} is not available on this host. Refusing to run without the backend you asked for.`,
      };
    }
    return { ok: true, backend: name, reason: "" };
  }
  const order = autoOrder(platform);
  for (const candidate of order) {
    if (available[candidate]) return { ok: true, backend: candidate, reason: "" };
  }
  return {
    ok: false,
    backend: "",
    reason: `No sandbox backend is available (tried ${order.join(", ")}). Refusing to run unsandboxed.`,
  };
}

export function selectBuildBackend({ requested, available }) {
  if (requested && requested !== "docker" && requested !== "podman") {
    return { ok: false, backend: "", reason: "sandbox build uses docker or podman. seatbelt and bwrap have no image to build." };
  }
  if (requested) {
    if (!available[requested]) {
      return { ok: false, backend: "", reason: `${requested} is not available. Refusing to build without it.` };
    }
    return { ok: true, backend: requested, reason: "" };
  }
  if (available.docker) return { ok: true, backend: "docker", reason: "" };
  if (available.podman) return { ok: true, backend: "podman", reason: "" };
  return { ok: false, backend: "", reason: "Neither docker nor podman is available. Refusing to build." };
}

export function loopbackRefusal(backend) {
  if (backend === "bwrap") {
    return "bwrap cannot enforce a loopback-only network without sharing the host network namespace, and sharing it would not be loopback-only. Use --network none, or pass --network host if you mean the host network.";
  }
  const runtime = backend === "podman" ? "podman" : "docker";
  return `${runtime} cannot enforce loopback-only access to host services. A container has its own loopback, which is not the host's. Use --network none, or pass --network host if you need the host's loopback services.`;
}

export function assertNetwork(backend, network) {
  if (!NETWORKS.includes(network)) throw new Error("--network must be none, loopback, or host.");
  if (network === "loopback" && backend !== "seatbelt") throw new Error(loopbackRefusal(backend));
}

function networkGuarantee(backend, network) {
  if (network === "host") {
    return "Host network is an explicit opt-in. This backend does not filter destinations.";
  }
  if (network === "loopback") {
    return "Seatbelt allows traffic only to 127.0.0.1, ::1, and localhost, plus unix sockets inside the workdir. Other hosts stay denied.";
  }
  if (backend === "seatbelt") return "No network. Seatbelt applies (deny network*).";
  if (backend === "bwrap") return "No network. bwrap --unshare-all includes a new network namespace (--unshare-net). The host network is not shared.";
  return `No network. ${backend} is started with --network=none, which is air-gapped.`;
}

function filesystemGuarantee(backend) {
  if (backend === "seatbelt") {
    return "Read-only system runtime paths, the harness repository, one optional kubeconfig file, and optional --ro-bind paths. Read-write only in the workdir. Reads of ssh, aws, gnupg, gh, kube (except the opted-in file), netrc, npmrc, docker, and keychains are denied.";
  }
  if (backend === "bwrap") {
    return "Read-only binds of system runtime directories and the harness repository. The host home directory is not mounted. The workdir is a read-write bind. HOME and TMPDIR point at the workdir. /tmp is a fresh tmpfs.";
  }
  return "The repository is mounted read-only at /workspace. The workdir is mounted read-write at /sandbox. The root filesystem is read-only, capabilities are dropped, and the host home directory and the container socket are not mounted.";
}

export function imageName(value) {
  const image = value || DEFAULT_IMAGE;
  if (!IMAGE_NAME.test(image) || image.startsWith("-")) {
    throw new Error("--image must be a name such as kafka-sre-sandbox:local, with no leading dash.");
  }
  return image;
}

function memoryLimit(value) {
  if (value === undefined) return "2g";
  if (!MEMORY_LIMIT.test(value)) throw new Error("--memory-limit must be a size such as 2g or 512m.");
  return value;
}

function pidsLimit(value) {
  if (value === undefined) return "256";
  if (!PIDS_LIMIT.test(value)) throw new Error("--pids-limit must be a whole number from 1 to 99999.");
  return value;
}

function refuseContainerLimits(backend, memory, pids) {
  if ((memory !== undefined || pids !== undefined) && (backend === "seatbelt" || backend === "bwrap")) {
    throw new Error(`${backend} does not enforce --memory-limit or --pids-limit. Omit them, or use docker or podman.`);
  }
}

export function buildSeatbeltProfile(spec) {
  assertNetwork("seatbelt", spec.network);
  const paths = [spec.repo, spec.workdir, spec.home, ...(spec.homeAliases || []), ...(spec.roBind || [])];
  if (spec.nodePrefix) paths.push(spec.nodePrefix);
  if (spec.kubeconfig) paths.push(spec.kubeconfig);
  for (const filePath of paths) assertProfilePath(filePath);
  for (const filePath of sensitiveDenies(spec.home, spec.homeAliases || [])) assertProfilePath(filePath);
  const lines = [
    "(version 1)",
    "(deny default)",
    "; Mach lookup lets Node start. It is not a file or network grant.",
    "(allow mach-lookup)",
    "(allow ipc-posix-shm)",
    "(allow process-exec)",
    "(allow process-fork)",
    "(allow signal (target self))",
    "(allow sysctl-read)",
    "(allow file-map-executable)",
    "(allow file-ioctl)",
    "(allow file-read-metadata)",
    "; The root directory inode. This is not a read of the files inside it.",
    '(allow file-read* (literal "/"))',
  ];
  for (const dir of SYSTEM_READ) lines.push(`(allow file-read* (subpath ${sbQuote(dir)}))`);
  const repos = uniquePaths([spec.repo, ...(spec.repoAliases || [])]);
  const workdirs = uniquePaths([spec.workdir, ...(spec.workdirAliases || [])]);
  if (spec.nodePrefix) {
    for (const dir of uniquePaths([spec.nodePrefix, ...(spec.nodeAliases || [])])) {
      lines.push(`(allow file-read* (subpath ${sbQuote(dir)}))`);
    }
  }
  for (const dir of repos) lines.push(`(allow file-read* (subpath ${sbQuote(dir)}))`);
  for (const dir of repos) lines.push(`(deny file-write* (subpath ${sbQuote(dir)}))`);
  for (const dir of workdirs) {
    lines.push(`(allow file-read* (subpath ${sbQuote(dir)}))`);
    lines.push(`(allow file-write* (subpath ${sbQuote(dir)}))`);
  }
  for (const dir of spec.roBind || []) {
    assertRoBindShape(dir, spec.home, { container: false, homeAliases: spec.homeAliases || [] });
    lines.push(`(allow file-read* (subpath ${sbQuote(dir)}))`);
  }
  for (const device of ["/dev/null", "/dev/urandom", "/dev/random", "/dev/zero"]) {
    lines.push(`(allow file-read* (literal ${sbQuote(device)}))`);
  }
  lines.push(`(allow file-write* (literal "/dev/null"))`);
  if (spec.interactive) {
    lines.push('(allow file-read* (literal "/dev/tty"))');
    lines.push('(allow file-write* (literal "/dev/tty"))');
    lines.push('(allow file-ioctl (literal "/dev/tty"))');
  }
  // Last matching rule wins, so these denies beat a broader allow, and the
  // single kubeconfig allow beats the deny of ~/.kube.
  for (const dir of sensitiveDenies(spec.home, spec.homeAliases || [])) lines.push(`(deny file-read* (subpath ${sbQuote(dir)}))`);
  if (spec.kubeconfig) lines.push(`(allow file-read* (literal ${sbQuote(spec.kubeconfig)}))`);
  if (spec.network === "none") lines.push("(deny network*)");
  if (spec.network === "loopback") {
    // This sandbox-exec accepts "localhost" and rejects a numeric host.
    // The localhost token is loopback: 127.0.0.1 and ::1 are allowed, and
    // another address is EPERM.
    for (const proto of ["tcp", "udp"]) {
      lines.push(`(allow network-outbound (remote ${proto} "localhost:*"))`);
      lines.push(`(allow network-inbound (local ${proto} "localhost:*"))`);
      lines.push(`(allow network-bind (local ${proto} "localhost:*"))`);
    }
    for (const dir of workdirs) {
      lines.push(`(allow network-bind (local unix-socket (subpath ${sbQuote(dir)})))`);
      lines.push(`(allow network-outbound (remote unix-socket (subpath ${sbQuote(dir)})))`);
    }
  }
  if (spec.network === "host") lines.push("(allow network*)");
  return `${lines.join("\n")}\n`;
}

function sensitiveDenies(home, aliases = []) {
  return uniquePaths([home, ...aliases].filter(Boolean).flatMap((dir) => sensitivePaths(dir)));
}

// Resolves a symlinked home so the profile denies ~/.ssh (and the rest) on
// both the path the operator has and the path it points at.
export async function seatbeltProfileFor(spec) {
  const homeAliases = uniquePaths([
    ...(spec.homeAliases || []),
    ...(spec.home ? await pathAliases(spec.home) : []),
  ]);
  return buildSeatbeltProfile({ ...spec, homeAliases });
}

function isInside(parent, child) {
  const rel = path.relative(path.resolve(parent), path.resolve(child));
  return rel !== "" && rel !== ".." && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel);
}

function assertNotHomeMount(source, home) {
  const src = path.resolve(source);
  if (src === path.parse(src).root) throw new Error("Refusing to mount /.");
  if (!home) return;
  const dst = path.resolve(home);
  if (src === dst) throw new Error("Refusing to mount the host home directory.");
  if (isInside(src, dst)) throw new Error("Refusing to mount an ancestor of the home directory.");
}

function assertSensitiveMount(source, home) {
  if (!home) return;
  const src = path.resolve(source);
  for (const dir of sensitivePaths(home)) {
    const sens = path.resolve(dir);
    if (src === sens || isInside(sens, src) || isInside(src, sens)) {
      throw new Error("Refusing to mount a sensitive path.");
    }
  }
}

function normalContainerPath(filePath) {
  const resolved = path.resolve(filePath);
  if (resolved === path.parse(resolved).root) return "/";
  return resolved.replace(/\/+$/, "");
}

function collidesReservedContainerPath(filePath) {
  const target = normalContainerPath(filePath);
  for (const reserved of RESERVED_CONTAINER_PATHS) {
    if (target === reserved) return true;
    if (reserved === "/") continue;
    if (target.startsWith(`${reserved}/`) || reserved.startsWith(`${target}/`)) return true;
  }
  return false;
}

function assertReservedContainerMount(source) {
  if (!collidesReservedContainerPath(source)) return;
  throw new Error(`Refusing a container --ro-bind that collides with a reserved path (${normalContainerPath(source)}).`);
}

function assertRoBindShape(source, home, { container, homeAliases = [] } = {}) {
  assertNotHomeMount(source, home);
  assertSensitiveMount(source, home);
  for (const alias of homeAliases) {
    assertNotHomeMount(source, alias);
    assertSensitiveMount(source, alias);
  }
  if (container) assertReservedContainerMount(source);
}

// realpath, then the same refusal on both the path the operator named and the
// path it resolves to. An exact compare with $HOME does not catch /Users, /,
// ~/.ssh, or a symlink that lands on one of those.
async function assertRoBind(source, home, { container }) {
  const resolved = path.resolve(source);
  assertProfilePath(resolved);
  assertSocket(resolved);
  let real;
  try {
    real = await realpath(resolved);
  } catch {
    throw new Error(`--ro-bind path does not exist: ${resolved}`);
  }
  const homes = [];
  if (home) {
    homes.push(path.resolve(home));
    try {
      const realHome = await realpath(home);
      if (!homes.includes(realHome)) homes.push(realHome);
    } catch {
      // A missing home still has its logical path checked above.
    }
  }
  for (const candidate of uniquePaths([resolved, real])) {
    assertProfilePath(candidate);
    assertSocket(candidate);
    assertRoBindShape(candidate, home, { container, homeAliases: homes.slice(1) });
  }
  const info = await stat(real);
  if (!info.isFile() && !info.isDirectory()) throw new Error(`--ro-bind path does not exist: ${resolved}`);
  return real;
}

async function resolveReal(filePath) {
  const absolute = path.resolve(filePath);
  const missing = [];
  let cursor = absolute;
  for (;;) {
    try {
      const real = await realpath(cursor);
      let combined = real;
      for (let i = missing.length - 1; i >= 0; i -= 1) combined = path.join(combined, missing[i]);
      return combined;
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
      const parent = path.dirname(cursor);
      if (parent === cursor) return absolute;
      missing.push(path.basename(cursor));
      cursor = parent;
    }
  }
}

function pathsOverlap(left, right) {
  if (left === right) return true;
  return isInside(left, right) || isInside(right, left);
}

async function assertWorkdirIsolated(workdir, repo) {
  const realWork = await resolveReal(workdir);
  const realRepo = await resolveReal(repo);
  if (pathsOverlap(realWork, realRepo)) {
    throw new Error("Refusing --workdir that equals the repository, is inside it, or contains it.");
  }
}

function containerUser(uid, gid) {
  // docker and podman would otherwise run the entrypoint as root.
  if (uid === 0) return "10001:10001";
  return `${uid}:${gid}`;
}

function commandForContainer(command, repo, aliases = []) {
  const roots = uniquePaths([repo, ...aliases].filter(Boolean).map((item) => path.resolve(item)));
  return command.map((arg) => {
    if (arg === process.execPath) return "node";
    if (!path.isAbsolute(arg)) return arg;
    const resolved = path.resolve(arg);
    for (const root of roots) {
      if (resolved === root) return "/workspace";
      const rel = path.relative(root, resolved);
      if (rel === ".." || rel.startsWith(`..${path.sep}`) || path.isAbsolute(rel)) continue;
      return `/workspace/${rel.split(path.sep).join("/")}`;
    }
    return arg;
  });
}

function assertSocket(source) {
  const base = path.basename(source);
  if (base === "docker.sock" || base === "podman.sock" || source.endsWith("/docker.sock") || source.endsWith("/podman.sock")) {
    throw new Error("Refusing to mount a container socket.");
  }
}

export function buildBwrapArgv(spec) {
  assertNetwork("bwrap", spec.network);
  refuseContainerLimits("bwrap", spec.memoryLimit, spec.pidsLimit);
  assertNotHomeMount(spec.repo, spec.home);
  assertNotHomeMount(spec.workdir, spec.home);
  const argv = [spec.runtimePath || "bwrap", "--die-with-parent", "--new-session", "--unshare-all"];
  if (spec.network === "host") argv.push("--share-net");
  else argv.push("--unshare-net");
  const binds = [...(spec.systemDirs || [])];
  if (spec.nodePrefix && !binds.some((dir) => spec.nodePrefix === dir || spec.nodePrefix.startsWith(`${dir}${path.sep}`))) {
    binds.push(spec.nodePrefix);
  }
  for (const dir of binds) {
    assertNotHomeMount(dir, spec.home);
    argv.push("--ro-bind", dir, dir);
  }
  argv.push("--ro-bind", spec.repo, spec.repo);
  for (const dir of spec.roBind || []) {
    assertSocket(dir);
    assertRoBindShape(dir, spec.home, { container: false, homeAliases: spec.homeAliases || [] });
    argv.push("--ro-bind", dir, dir);
  }
  if (spec.kubeconfig) argv.push("--ro-bind", spec.kubeconfig, spec.kubeconfig);
  argv.push("--bind", spec.workdir, spec.workdir);
  argv.push("--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp");
  argv.push("--setenv", "HOME", spec.workdir);
  argv.push("--setenv", "TMPDIR", path.join(spec.workdir, "tmp"));
  argv.push("--chdir", spec.repo);
  argv.push("--", ...spec.command);
  return argv;
}

export function buildContainerArgv(spec) {
  const backend = spec.backend;
  if (backend !== "docker" && backend !== "podman") throw new Error("A container backend must be docker or podman.");
  assertNetwork(backend, spec.network);
  for (const source of [spec.repo, spec.workdir, spec.kubeconfig, ...(spec.roBind || [])].filter(Boolean)) {
    if (source.includes(":") || source.includes(",")) {
      throw new Error("Refusing a container mount path that contains ':' or ','.");
    }
    assertSocket(source);
    assertNotHomeMount(source, spec.home);
  }
  const argv = [spec.runtimePath || backend, "run", "--rm"];
  if (backend === "podman") argv.push("--userns=keep-id");
  argv.push(
    "--read-only",
    "--cap-drop=ALL",
    "--security-opt=no-new-privileges:true",
    `--pids-limit=${pidsLimit(spec.pidsLimit)}`,
    `--memory=${memoryLimit(spec.memoryLimit)}`,
    "--tmpfs",
    "/tmp:rw,noexec,nosuid,size=256m",
    `--network=${spec.network === "host" ? "host" : "none"}`,
    "--user",
    containerUser(spec.uid, spec.gid),
    "-v",
    `${spec.repo}:/workspace:ro`,
    "-v",
    `${spec.workdir}:/sandbox:rw`,
    "-w",
    "/workspace",
  );
  for (const dir of spec.roBind || []) {
    assertRoBindShape(dir, spec.home, { container: true, homeAliases: spec.homeAliases || [] });
    argv.push("-v", `${dir}:${dir}:ro`);
  }
  if (spec.kubeconfig) argv.push("-v", `${spec.kubeconfig}:/sandbox/kubeconfig:ro`);
  for (const [key, value] of Object.entries(spec.env || {})) {
    if (key === "PATH") continue;
    if (/[\r\n\0]/.test(String(value))) throw new Error(`Refusing to pass ${key} (it contains a control character).`);
    argv.push("-e", `${key}=${value}`);
  }
  // The image entrypoint treats the next argv element as the program.
  // A literal "--" becomes `exec: --: not found` on node:22-bookworm-slim.
  // Host paths inside the repository are /workspace/... in the container.
  argv.push(imageName(spec.image), ...commandForContainer(spec.command, spec.repo, spec.repoAliases || []));
  if (argv.includes("--privileged")) throw new Error("Refusing --privileged.");
  return argv;
}

export function buildImageArgv({ backend, image, dockerfile, context, runtimePath }) {
  return [runtimePath || backend, "build", "--file", dockerfile, "--tag", imageName(image), context];
}

export function readCurrentContext(text) {
  const match = /^current-context:[ \t]*["']?([^"'#\n]+?)["']?[ \t]*(?:#[^\n]*)?$/m.exec(String(text ?? ""));
  return match ? match[1].trim() : "";
}

// A broken symlink, or one whose target leaves the directory of the path the
// operator named, would expose a different file than the one they pointed at.
export async function inspectKubeconfig(file, context) {
  const absolute = path.resolve(file);
  assertProfilePath(absolute);
  let realParent;
  let real;
  try {
    realParent = await realpath(path.dirname(absolute));
    real = await realpath(absolute);
  } catch {
    throw new Error("Refusing a kubeconfig path that does not exist or uses a broken symlink.");
  }
  if (real !== path.join(realParent, path.basename(real)) && !real.startsWith(`${realParent}${path.sep}`)) {
    throw new Error("Refusing a kubeconfig symlink that resolves outside its directory.");
  }
  const info = await stat(real);
  if (!info.isFile()) throw new Error("kubeconfig must be a regular file.");
  const current = readCurrentContext(await readFile(real, "utf8"));
  if (context) {
    if (!current) throw new Error("kubeconfig has no current-context, so --context cannot be checked.");
    if (current !== context) throw new Error(`kubeconfig current-context is "${current}", not "${context}".`);
  }
  return { path: real, currentContext: current };
}

function insideRoot(file, root) {
  const resolved = path.resolve(root, file);
  const rel = path.relative(root, resolved);
  return rel !== ".." && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel);
}

export function classifyCommand(argv, repoRoot) {
  if (!Array.isArray(argv) || argv.length === 0 || argv.some((arg) => typeof arg !== "string")) {
    throw new Error("sandbox run needs a command after --.");
  }
  if (argv.some((arg) => /[\0\n\r]/.test(arg))) {
    throw new Error("Refusing a command argument that contains a control character.");
  }
  const [bin, ...rest] = argv;
  const base = path.basename(bin);
  const allowed = `Allowed commands: ${HARNESS_COMMANDS.join(", ")}, pi, claude, opencode-safe.`;
  if (base === "pi" || base === "claude") return { argv, kind: "interactive", name: base };
  if (base === "opencode-safe" || base === "opencode-safe.mjs") {
    if (bin.includes("/") && !insideRoot(bin, repoRoot)) throw new Error("Refusing opencode-safe outside this repository.");
    return { argv, kind: "interactive", name: "opencode-safe" };
  }
  if (base === "node" || base === "nodejs") {
    const script = rest[0];
    if (!script || script.startsWith("-")) {
      throw new Error("sandbox run refuses node flags. Pass src/cli.mjs with a harness command, or scripts/opencode-safe.mjs.");
    }
    if (!insideRoot(script, repoRoot)) throw new Error("sandbox run refuses a script outside this repository.");
    const scriptBase = path.basename(script);
    if (scriptBase === "opencode-safe.mjs") return { argv, kind: "interactive", name: "opencode-safe" };
    if (scriptBase !== "cli.mjs") throw new Error("sandbox run refuses that node script. Use src/cli.mjs or scripts/opencode-safe.mjs.");
    const sub = rest[1];
    if (!HARNESS_COMMANDS.includes(sub)) throw new Error(`sandbox run refuses "${sub ?? ""}". ${allowed}`);
    return { argv, kind: "harness", name: sub };
  }
  if (base === "kafka-sre") {
    const sub = rest[0];
    if (!HARNESS_COMMANDS.includes(sub)) throw new Error(`sandbox run refuses "${sub ?? ""}". ${allowed}`);
    return { argv, kind: "harness", name: sub };
  }
  if (HARNESS_COMMANDS.includes(bin) && bin === base) {
    // Seatbelt and bwrap run this host path. Docker and podman rewrite it
    // to /workspace/src/cli.mjs before the container is started.
    return {
      argv: [process.execPath, path.join(repoRoot, "src", "cli.mjs"), ...argv],
      kind: "harness",
      name: bin,
    };
  }
  throw new Error(`sandbox run refuses "${bin}". ${allowed}`);
}

export function rewriteConfig(argv, configPath) {
  const out = [];
  let replaced = false;
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === "--" && !replaced) {
      out.push("--config", configPath, "--");
      replaced = true;
      continue;
    }
    if (argv[i] === "--config") {
      const next = argv[i + 1];
      if (next === undefined || next.startsWith("--")) throw new Error("The command's --config needs a value.");
      out.push("--config", configPath);
      i += 1;
      replaced = true;
      continue;
    }
    out.push(argv[i]);
  }
  if (!replaced) out.push("--config", configPath);
  return out;
}

export async function commandOnPath(name, env = process.env) {
  if (!name || name.includes("/") || name.includes("\\")) return "";
  for (const dir of String(env.PATH || "").split(path.delimiter)) {
    if (!dir) continue;
    const candidate = path.join(dir, name);
    try {
      await access(candidate, constants.X_OK);
      return candidate;
    } catch {
      // The next PATH entry may hold it.
    }
  }
  return "";
}

async function canExecute(file) {
  try {
    await access(file, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

export async function probeAvailable(platform = process.platform, env = process.env) {
  return {
    seatbelt: platform === "darwin" && await canExecute("/usr/bin/sandbox-exec"),
    bwrap: platform === "linux" && Boolean(await commandOnPath("bwrap", env)),
    docker: Boolean(await commandOnPath("docker", env)),
    podman: Boolean(await commandOnPath("podman", env)),
  };
}

function reportOf({ ready, reason, backend, requested, network, image }) {
  return {
    ready,
    reason: reason || "",
    backend: backend || "",
    requestedBackend: requested || "auto",
    network: network || "none",
    guarantees: backend ? {
      filesystem: filesystemGuarantee(backend),
      network: networkGuarantee(backend, network),
      env: "Minimal allowlist. AWS_*, GCP_*, Google application credentials, GitHub tokens, Slack variables, OpenAI and Anthropic keys, SSH_AUTH_SOCK, and OPENCODE_CONFIG* are omitted. KUBECONFIG is set only for --offline or one opted-in file. OMLX_URL and VERIFIER_URL are kept only when they are loopback.",
      delivery: "KAFKA_SRE_NO_DELIVERY=1. Slack, Teams, and email (SMTP) are refused.",
      trust: "Every environment in the sandbox copy of the cluster file is trust read-only.",
      image,
    } : {
      filesystem: "",
      network: "",
      env: "",
      delivery: "KAFKA_SRE_NO_DELIVERY=1. Slack, Teams, and email (SMTP) are refused.",
      trust: "Every environment in the sandbox copy of the cluster file is trust read-only.",
      image,
    },
  };
}

function formatReport(report, asJson, exitCode) {
  if (asJson) return { exitCode, stdout: `${JSON.stringify(report)}\n`, stderr: "" };
  if (!report.ready) return { exitCode, stdout: "", stderr: `sandbox check: refused\n${report.reason}\n` };
  const lines = [
    "sandbox check: ready",
    `backend: ${report.backend}`,
    `requested: ${report.requestedBackend}`,
    `network: ${report.network}`,
    `filesystem: ${report.guarantees.filesystem}`,
    `network-enforcement: ${report.guarantees.network}`,
    `env: ${report.guarantees.env}`,
    `delivery: ${report.guarantees.delivery}`,
    `trust: ${report.guarantees.trust}`,
    `image: ${report.guarantees.image}`,
  ];
  return { exitCode, stdout: `${lines.join("\n")}\n`, stderr: "" };
}

async function imageStatus(backend, image, available) {
  if (backend !== "docker" && backend !== "podman") return "not-applicable";
  if (!available[backend]) return "runtime-missing";
  const bin = await commandOnPath(backend);
  if (!bin) return "runtime-missing";
  const result = await runCaptured(bin, ["image", "inspect", image], 2000);
  if (result.code === 0) return "present";
  if (result.timedOut) return "unavailable";
  return "absent";
}

function runCaptured(file, args, timeoutMs) {
  return new Promise((resolve) => {
    const child = spawn(file, args, { stdio: ["ignore", "ignore", "pipe"] });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGKILL");
    }, timeoutMs);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code: code ?? 1, stderr, timedOut });
    });
    child.on("error", (error) => {
      clearTimeout(timer);
      resolve({ code: 1, stderr: error.message, timedOut });
    });
  });
}

function valueFlag(flags, name) {
  const value = flags[name];
  if (value === undefined) return undefined;
  if (value === true || value === "") throw new Error(`--${name} needs a value.`);
  return String(value);
}

function boolFlag(flags, name) {
  if (flags[name] === undefined) return false;
  if (flags[name] !== true) throw new Error(`--${name} takes no value.`);
  return true;
}

function listFlag(flags, name) {
  const value = flags[name];
  if (value === undefined) return [];
  if (value === true) throw new Error(`--${name} needs a value.`);
  const list = Array.isArray(value) ? value : [value];
  if (list.some((item) => typeof item !== "string" || item === "")) throw new Error(`--${name} needs a value.`);
  return list;
}

function checkFlags(flags) {
  for (const key of Object.keys(flags)) {
    if (!KNOWN_FLAGS.has(key) && !PLACE_FLAGS.has(key)) throw new Error(`Unknown sandbox option --${key}.`);
  }
}

export async function evaluateInvocation(options) {
  const requested = options.backend || "auto";
  const network = options.network || "none";
  if (!NETWORKS.includes(network)) {
    return { ok: false, reason: "--network must be none, loopback, or host.", backend: "", network };
  }
  const available = options.available || await probeAvailable(options.platform);
  const selected = selectBackend({ platform: options.platform || process.platform, requested, available });
  if (!selected.ok) return { ok: false, reason: selected.reason, backend: "", network, available };
  try {
    assertNetwork(selected.backend, network);
    refuseContainerLimits(selected.backend, options.memoryLimit, options.pidsLimit);
  } catch (error) {
    return { ok: false, reason: error.message, backend: selected.backend, network, available };
  }
  return { ok: true, reason: "", backend: selected.backend, network, available };
}

async function resolveExecutable(argv) {
  const [bin, ...rest] = argv;
  if (bin.includes("/")) {
    try {
      return [await realpath(bin), ...rest];
    } catch {
      return argv;
    }
  }
  const found = await commandOnPath(bin);
  if (!found) return argv;
  try {
    return [await realpath(found), ...rest];
  } catch {
    return [found, ...rest];
  }
}

function nodePrefixOf(executable) {
  const binDir = path.dirname(executable);
  return path.basename(binDir) === "bin" ? path.dirname(binDir) : binDir;
}

export async function containProcess(spec) {
  const container = spec.backend === "docker" || spec.backend === "podman";
  // The image has its own node. A host absolute path would not exist there.
  const command = container ? spec.command.map((arg) => (arg === process.execPath ? "node" : arg)) : await resolveExecutable(spec.command);
  const spawnImpl = spec.spawnImpl || spawn;
  const childEnv = spec.env || {
    PATH: process.env.PATH || "",
    HOME: spec.workdir,
    TMPDIR: path.join(spec.workdir, "tmp"),
    KAFKA_SRE_SANDBOX: "1",
    KAFKA_SRE_NO_DELIVERY: "1",
    KAFKA_SRE_SANDBOX_WORKDIR: spec.workdir,
    KAFKA_SRE_SANDBOX_BACKEND: spec.backend,
  };
  let file;
  let args;
  if (spec.backend === "seatbelt") {
    const prefix = nodePrefixOf(command[0]);
    const profile = await seatbeltProfileFor({
      ...spec,
      nodePrefix: prefix,
      nodeAliases: await pathAliases(prefix),
      repoAliases: await pathAliases(spec.repo),
      workdirAliases: await pathAliases(spec.workdir),
      command,
    });
    const profilePath = path.join(spec.workdir, "seatbelt.sb");
    await writeFile(profilePath, profile, "utf8");
    file = "/usr/bin/sandbox-exec";
    args = ["-f", profilePath, "--", ...command];
  } else if (spec.backend === "bwrap") {
    const runtime = spec.runtimePath || await commandOnPath("bwrap");
    if (!runtime) throw new Error("bwrap is not available. Refusing to run unsandboxed.");
    const systemDirs = spec.systemDirs || await existingSystemDirs();
    file = runtime;
    args = buildBwrapArgv({ ...spec, command, runtimePath: runtime, systemDirs, nodePrefix: nodePrefixOf(command[0]) }).slice(1);
  } else if (container) {
    const runtime = spec.runtimePath || await commandOnPath(spec.backend);
    if (!runtime) throw new Error(`${spec.backend} is not available. Refusing to run unsandboxed.`);
    file = runtime;
    args = buildContainerArgv({
      ...spec,
      command,
      runtimePath: runtime,
      nodePrefix: undefined,
    }).slice(1);
  } else {
    throw new Error(`Unknown backend "${spec.backend || ""}". Refusing to run unsandboxed.`);
  }
  return waitFor(spawnImpl, file, args, {
    cwd: spec.cwd,
    env: container ? spec.hostEnv || process.env : childEnv,
    stdio: spec.stdio || "inherit",
  });
}

async function existingSystemDirs() {
  const found = [];
  for (const dir of BWRAP_SYSTEM_DIRS) {
    if (await canExecute(dir) || await isDir(dir)) found.push(dir);
  }
  return found;
}

async function isDir(dir) {
  try {
    return (await stat(dir)).isDirectory();
  } catch {
    return false;
  }
}

function waitFor(spawnImpl, file, args, options) {
  return new Promise((resolve, reject) => {
    let child;
    try {
      child = spawnImpl(file, args, options);
    } catch (error) {
      reject(error);
      return;
    }
    if (!child || typeof child.on !== "function") {
      reject(new Error("The sandbox spawn did not return a process."));
      return;
    }
    const piped = options.stdio === "pipe";
    let stdout = "";
    let stderr = "";
    if (piped) {
      child.stdout?.setEncoding?.("utf8");
      child.stderr?.setEncoding?.("utf8");
      child.stdout?.on?.("data", (chunk) => { stdout += chunk; });
      child.stderr?.on?.("data", (chunk) => { stderr += chunk; });
    }
    child.on("error", reject);
    child.on("close", (code, signal) => {
      resolve({ code: code ?? 1, signal: signal || "", stdout, stderr });
    });
  });
}

async function readClampedConfig(source, required) {
  let text;
  try {
    text = await readFile(source, "utf8");
  } catch (error) {
    if (required) throw new Error(`Cannot read --config (${error.code || "error"}).`);
    return null;
  }
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("--config is not JSON.");
  }
  return clampClusterTrust(parsed);
}

async function writeClampedConfig(clamped, hostWorkdir) {
  const destination = path.join(hostWorkdir, "config", "clusters.json");
  await mkdir(path.dirname(destination), { recursive: true });
  await writeFile(destination, `${JSON.stringify(clamped, null, 2)}\n`, "utf8");
  return destination;
}

function insidePath(container, hostWorkdir, hostPath) {
  if (!hostPath) return "";
  if (!container) return hostPath;
  const rel = path.relative(hostWorkdir, hostPath);
  if (rel.startsWith("..") || path.isAbsolute(rel)) return hostPath;
  return path.posix.join("/sandbox", rel.split(path.sep).join("/"));
}

export async function performSandbox({ sub, flags = {}, command = [] } = {}, hooks = {}) {
  if (!sub || !["check", "run", "build"].includes(sub)) throw new Error("sandbox takes check, run, or build.");
  checkFlags(flags);
  const asJson = boolFlag(flags, "json");
  const network = valueFlag(flags, "network") || "none";
  const requested = valueFlag(flags, "backend") || (sub === "build" ? "" : "auto");
  const platform = hooks.platform || process.platform;
  const available = hooks.available || await probeAvailable(platform);
  if (sub === "check") {
    const result = await runCheck({ flags, network, requested, platform, available, asJson });
    process.stdout.write(result.stdout);
    if (result.stderr) process.stderr.write(result.stderr);
    return result.exitCode;
  }
  if (sub === "build") {
    const result = await runBuild({ flags, requested, available, asJson });
    process.stdout.write(result.stdout);
    if (result.stderr) process.stderr.write(result.stderr);
    return result.exitCode;
  }
  const result = await runCommand({ flags, command, network, requested, platform, available, asJson, hooks });
  process.stdout.write(result.stdout);
  if (result.stderr) process.stderr.write(result.stderr);
  return result.exitCode;
}

async function runCheck({ flags, network, requested, platform, available, asJson }) {
  const kubeconfig = valueFlag(flags, "kubeconfig");
  const context = valueFlag(flags, "context");
  const offline = boolFlag(flags, "offline");
  if (offline && (kubeconfig || context)) {
    return formatReport(reportOf({
      ready: false,
      reason: "--offline exposes no kubeconfig. Drop --kubeconfig and --context, or drop --offline.",
      requested,
      network,
      image: "",
    }), asJson, 1);
  }
  if (context && !kubeconfig) {
    return formatReport(reportOf({
      ready: false,
      reason: "--context needs --kubeconfig so the current context can be checked.",
      requested,
      network,
      image: "",
    }), asJson, 1);
  }
  try {
    if (kubeconfig) await inspectKubeconfig(kubeconfig, context);
  } catch (error) {
    return formatReport(reportOf({ ready: false, reason: error.message, requested, network, image: "" }), asJson, 1);
  }
  const decision = await evaluateInvocation({
    backend: requested,
    network,
    platform,
    available,
    memoryLimit: valueFlag(flags, "memory-limit"),
    pidsLimit: valueFlag(flags, "pids-limit"),
  });
  if (!decision.ok) {
    return formatReport(reportOf({
      ready: false,
      reason: decision.reason,
      backend: decision.backend,
      requested,
      network,
      image: decision.backend ? await imageStatus(decision.backend, imageName(valueFlag(flags, "image")), available) : "",
    }), asJson, 1);
  }
  try {
    const container = decision.backend === "docker" || decision.backend === "podman";
    for (const extra of listFlag(flags, "ro-bind")) await assertRoBind(extra, homedir(), { container });
  } catch (error) {
    return formatReport(reportOf({
      ready: false,
      reason: error.message,
      backend: decision.backend,
      requested,
      network,
      image: "",
    }), asJson, 1);
  }
  const image = await imageStatus(decision.backend, imageName(valueFlag(flags, "image")), available);
  const imageBlocks = (decision.backend === "docker" || decision.backend === "podman") && image !== "present";
  const reason = imageBlocks
    ? `The sandbox image is ${image}. Run kafka-sre sandbox build before sandbox run.`
    : "";
  return formatReport(reportOf({
    ready: !imageBlocks,
    reason,
    backend: decision.backend,
    requested,
    network,
    image,
  }), asJson, imageBlocks ? 1 : 0);
}

async function runBuild({ flags, requested, available, asJson }) {
  const dryRun = boolFlag(flags, "dry-run");
  let selected;
  try {
    selected = selectBuildBackend({ requested: requested || "", available });
    if (!selected.ok) {
      const text = `sandbox build: refused\n${selected.reason}\n`;
      return asJson
        ? { exitCode: 1, stdout: `${JSON.stringify({ ready: false, reason: selected.reason })}\n`, stderr: "" }
        : { exitCode: 1, stdout: "", stderr: text };
    }
  } catch (error) {
    return { exitCode: 1, stdout: "", stderr: `${error.message}\n` };
  }
  const image = imageName(valueFlag(flags, "image"));
  const dockerfile = path.join(harnessRoot(), "sandbox", "Dockerfile");
  const context = path.join(harnessRoot(), "sandbox");
  const runtimePath = await commandOnPath(selected.backend) || selected.backend;
  const argv = buildImageArgv({ backend: selected.backend, image, dockerfile, context, runtimePath });
  if (dryRun) {
    const payload = { dryRun: true, backend: selected.backend, image, argv };
    return asJson
      ? { exitCode: 0, stdout: `${JSON.stringify(payload)}\n`, stderr: "" }
      : { exitCode: 0, stdout: `sandbox build: dry-run\nbackend: ${selected.backend}\nimage: ${image}\nargv: ${argv.join(" ")}\n`, stderr: "" };
  }
  const built = await waitFor(spawn, argv[0], argv.slice(1), { cwd: harnessRoot(), stdio: "inherit", env: process.env });
  return { exitCode: built.code, stdout: "", stderr: built.code === 0 ? "" : `sandbox build: ${selected.backend} exited ${built.code}\n` };
}

async function runCommand({ flags, command, network, requested, platform, available, asJson, hooks }) {
  const dryRun = boolFlag(flags, "dry-run");
  const offline = boolFlag(flags, "offline");
  const keep = boolFlag(flags, "keep-workdir") || Boolean(flags.workdir);
  const root = hooks.root || harnessRoot();
  const classified = classifyCommand(command, root);
  const decision = await evaluateInvocation({
    backend: requested,
    network,
    platform,
    available,
    memoryLimit: valueFlag(flags, "memory-limit"),
    pidsLimit: valueFlag(flags, "pids-limit"),
  });
  if (!decision.ok) return { exitCode: 1, stdout: "", stderr: `sandbox run: refused\n${decision.reason}\n` };
  const kubeconfigFlag = valueFlag(flags, "kubeconfig");
  const context = valueFlag(flags, "context");
  if (offline && (kubeconfigFlag || context)) {
    return { exitCode: 1, stdout: "", stderr: "sandbox run: refused\n--offline exposes no kubeconfig. Drop --kubeconfig and --context, or drop --offline.\n" };
  }
  if (context && !kubeconfigFlag) {
    return { exitCode: 1, stdout: "", stderr: "sandbox run: refused\n--context needs --kubeconfig so the current context can be checked.\n" };
  }
  let kube = null;
  if (kubeconfigFlag) kube = await inspectKubeconfig(kubeconfigFlag, context);
  const home = hooks.home || homedir();
  const container = decision.backend === "docker" || decision.backend === "podman";
  const roBind = [];
  for (const extra of listFlag(flags, "ro-bind")) roBind.push(await assertRoBind(extra, home, { container }));
  const explicitWorkdir = valueFlag(flags, "workdir");
  let hostWorkdir = "";
  let removeWorkdir = false;
  let exitCode = 1;
  try {
    if (explicitWorkdir) hostWorkdir = path.resolve(explicitWorkdir);
    else if (dryRun) hostWorkdir = path.join(tmpdir(), "kafka-sre-sandbox-dry-run");
    else {
      hostWorkdir = await mkdtemp(path.join(tmpdir(), "kafka-sre-sandbox-"));
      removeWorkdir = true;
    }
    if (decision.backend === "seatbelt") assertProfilePath(hostWorkdir);
    await assertWorkdirIsolated(hostWorkdir, root);
    const configSource = valueFlag(flags, "config")
      ? path.resolve(valueFlag(flags, "config"))
      : (process.env.KAFKA_SRE_CONFIG ? path.resolve(process.env.KAFKA_SRE_CONFIG) : path.join(root, "config", "clusters.json"));
    const clamped = await readClampedConfig(configSource, Boolean(valueFlag(flags, "config") || process.env.KAFKA_SRE_CONFIG));
    // --dry-run validates the clamped config in memory and does not create
    // or write an explicit --workdir. An ephemeral dry-run creates nothing either.
    let clampedHost = "";
    if (!dryRun) {
      await mkdir(path.join(hostWorkdir, "tmp"), { recursive: true });
      await mkdir(path.join(hostWorkdir, "outbox", "audit"), { recursive: true });
      await mkdir(path.join(hostWorkdir, "memory"), { recursive: true });
      await mkdir(path.join(hostWorkdir, ".state"), { recursive: true });
      if (clamped) clampedHost = await writeClampedConfig(clamped, hostWorkdir);
    } else if (clamped) {
      clampedHost = path.join(hostWorkdir, "config", "clusters.json");
    }
    const workIn = container ? "/sandbox" : hostWorkdir;
    const configIn = clampedHost ? insidePath(container, hostWorkdir, clampedHost) : "";
    const kubeIn = offline ? "" : (kube ? (container ? "/sandbox/kubeconfig" : kube.path) : "");
    const repoAliases = container ? await pathAliases(root) : [];
    let argv = container ? commandForContainer(classified.argv, root, repoAliases) : classified.argv.slice();
    if (classified.kind === "harness" && configIn) argv = rewriteConfig(argv, configIn);
    const built = buildSandboxEnv(process.env, {
      backend: decision.backend,
      workdir: workIn,
      home: workIn,
      tmpdir: container ? "/tmp" : path.join(hostWorkdir, "tmp"),
      configPath: configIn,
      offline,
      kubeconfig: kubeIn,
    });
    if (!built.ok) return { exitCode: 1, stdout: "", stderr: `sandbox run: refused\n${built.reason}\n` };
    const image = imageName(valueFlag(flags, "image"));
    const shownArgv = await plannedArgv({
      backend: decision.backend,
      command: argv,
      workdir: hostWorkdir,
      repo: root,
      repoAliases,
      network,
      home,
      kubeconfig: kube?.path || "",
      roBind,
      env: built.env,
      image,
      memoryLimit: valueFlag(flags, "memory-limit"),
      pidsLimit: valueFlag(flags, "pids-limit"),
      uid: typeof process.getuid === "function" ? process.getuid() : 10001,
      gid: typeof process.getgid === "function" ? process.getgid() : 10001,
    });
    if (dryRun) {
      const payload = {
        dryRun: true,
        backend: decision.backend,
        network,
        workdir: explicitWorkdir ? hostWorkdir : "ephemeral",
        image: container ? image : "not-applicable",
        delivery: "refused",
        trust: "read-only",
        stripped: built.stripped,
        argv: shownArgv,
      };
      return asJson
        ? { exitCode: 0, stdout: `${JSON.stringify(payload)}\n`, stderr: "" }
        : { exitCode: 0, stdout: `sandbox run: dry-run\nbackend: ${decision.backend}\nnetwork: ${network}\nworkdir: ${payload.workdir}\nimage: ${payload.image}\nargv: ${shownArgv.join(" ")}\n`, stderr: "" };
    }
    if (container) {
      const status = await imageStatus(decision.backend, image, available);
      if (status !== "present") {
        return { exitCode: 1, stdout: "", stderr: `sandbox run: refused\nThe sandbox image is ${status}. Run kafka-sre sandbox build before sandbox run.\n` };
      }
    }
    const audit = {
      at: new Date().toISOString(),
      event: "sandbox-launch",
      backend: decision.backend,
      network,
      offline,
      image: container ? image : null,
      command: argv.map((arg) => scrubText(arg)),
      kubeconfig: offline ? "offline" : (kube ? "opted-in" : "none"),
      delivery: "refused",
      trust: "read-only",
    };
    await appendFile(path.join(hostWorkdir, "outbox", "audit", "sandbox.jsonl"), `${JSON.stringify(audit)}\n`, "utf8");
    const finished = await containProcess({
      backend: decision.backend,
      command: argv,
      env: built.env,
      cwd: root,
      workdir: hostWorkdir,
      repo: root,
      network,
      home,
      repoAliases,
      kubeconfig: kube?.path || "",
      roBind,
      image,
      memoryLimit: valueFlag(flags, "memory-limit"),
      pidsLimit: valueFlag(flags, "pids-limit"),
      uid: typeof process.getuid === "function" ? process.getuid() : 10001,
      gid: typeof process.getgid === "function" ? process.getgid() : 10001,
      interactive: Boolean(process.stdin.isTTY && process.stdout.isTTY),
      stdio: "inherit",
      spawnImpl: hooks.spawnImpl,
    });
    exitCode = finished.code;
    return { exitCode, stdout: "", stderr: "" };
  } finally {
    if (removeWorkdir && !keep && hostWorkdir) await rm(hostWorkdir, { recursive: true, force: true });
  }
}

async function plannedArgv(spec) {
  if (spec.backend === "seatbelt") {
    const command = await resolveExecutable(spec.command);
    await seatbeltProfileFor({ ...spec, nodePrefix: nodePrefixOf(command[0]) });
    return ["/usr/bin/sandbox-exec", "-f", "<seatbelt-profile>", "--", ...command];
  }
  if (spec.backend === "bwrap") {
    const command = await resolveExecutable(spec.command);
    return buildBwrapArgv({
      ...spec,
      command,
      systemDirs: ["/usr", "/bin"],
      nodePrefix: nodePrefixOf(command[0]),
    });
  }
  return buildContainerArgv({
    ...spec,
    command: spec.command.map((arg) => (arg === process.execPath ? "node" : arg)),
  });
}

// These take no value. They must not swallow the next positional
// (`sandbox --offline run -- memory`, `sandbox run --dry-run memory`).
export const BOOL_FLAGS = new Set(["offline", "dry-run", "keep-workdir", "json"]);

export function parseSandboxInvocation(argv, { defaultSub } = {}) {
  const flags = {};
  const positionals = [];
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--") {
      positionals.push(...argv.slice(i + 1));
      break;
    }
    if (token.startsWith("--")) {
      const key = token.slice(2);
      if (BOOL_FLAGS.has(key)) {
        flags[key] = true;
        continue;
      }
      const next = argv[i + 1];
      const hasValue = next !== undefined && !next.startsWith("--");
      if (key === "ro-bind") {
        if (!hasValue) flags[key] = true;
        else {
          const current = flags[key];
          if (Array.isArray(current)) current.push(next);
          else flags[key] = current === undefined ? [next] : [current, next];
          i += 1;
        }
      } else if (!hasValue) flags[key] = true;
      else {
        flags[key] = next;
        i += 1;
      }
    } else positionals.push(token);
  }
  const known = new Set(["check", "run", "build"]);
  let sub = defaultSub || "";
  let command = positionals;
  if (positionals[0] && known.has(positionals[0])) {
    sub = positionals[0];
    command = positionals.slice(1);
  }
  return { sub, flags, command };
}

// Used by the live containment test. It runs the same profile and spawn path
// as `sandbox run`, with a command the operator allowlist does not accept.
export async function containForTest(spec) {
  await mkdir(spec.workdir, { recursive: true });
  return containProcess({ stdio: "pipe", ...spec, home: spec.home || homedir() });
}

