import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, constants } from "node:fs";
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { createServer } from "node:net";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { deliver } from "../src/channels.mjs";
import {
  assertProfilePath,
  buildBwrapArgv,
  buildContainerArgv,
  buildImageArgv,
  buildSandboxEnv,
  buildSeatbeltProfile,
  clampClusterTrust,
  classifyCommand,
  autoOrder,
  BOOL_FLAGS,
  containForTest,
  inspectKubeconfig,
  parseSandboxInvocation,
  performSandbox,
  seatbeltProfileFor,
  isLoopbackUrl,
  loopbackRefusal,
  readCurrentContext,
  resolveDefaultPath,
  rewriteConfig,
  selectBackend,
  selectBuildBackend,
  sensitivePaths,
} from "../src/sandbox.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const accessFile = promisify(access);
const home = "/home/user";
const repo = "/srv/harness";
const workdir = "/tmp/kafka-sre-sandbox";

function profile(network, extra = {}) {
  return buildSeatbeltProfile({
    network,
    repo,
    workdir,
    home,
    nodePrefix: "/usr/local",
    roBind: [],
    ...extra,
  });
}

test("seatbelt profile denies by default, allows the workdir, and denies sensitive paths", () => {
  const text = profile("none");
  assert.match(text, /^\(version 1\)\n\(deny default\)/);
  assert.match(text, /\(deny network\*\)/);
  assert.match(text, new RegExp(`\\(allow file-write\\* \\(subpath "${workdir}"\\)\\)`));
  assert.match(text, new RegExp(`\\(deny file-write\\* \\(subpath "${repo}"\\)\\)`));
  for (const dir of sensitivePaths(home)) {
    const rule = `(deny file-read* (subpath "${dir}"))`;
    assert.equal(text.includes(rule), true, rule);
  }
  assert.doesNotMatch(text, /\(allow network\*\)/);
});

test("seatbelt loopback allows only localhost and workdir sockets", () => {
  const text = profile("loopback");
  // sandbox-exec rejects a numeric host in a profile. "localhost" is the
  // loopback token: it allows 127.0.0.1 and ::1, and denies other addresses.
  for (const proto of ["tcp", "udp"]) {
    assert.match(text, new RegExp(`\\(allow network-outbound \\(remote ${proto} "localhost:\\*"\\)\\)`));
  }
  assert.match(text, new RegExp(`unix-socket \\(subpath "${workdir}"\\)`));
  assert.doesNotMatch(text, /127\.0\.0\.1/);
  assert.doesNotMatch(text, /\(allow network\*\)/);
  assert.doesNotMatch(text, /\(deny network\*\)/);
});

test("seatbelt host network is an explicit allow, and an opted-in kubeconfig beats the kube deny", () => {
  const kube = "/home/user/.kube/config";
  const text = profile("host", { kubeconfig: kube });
  assert.match(text, /\(allow network\*\)/);
  const denyAt = text.indexOf(`(deny file-read* (subpath "${path.join(home, ".kube")}"))`);
  const allowAt = text.indexOf(`(allow file-read* (literal "${kube}"))`);
  assert.ok(denyAt > 0 && allowAt > denyAt);
});

test("seatbelt refuses a path that can break out of the profile", () => {
  for (const bad of ['/tmp/a"b', "/tmp/a\\b", "/tmp/a(b)", "/tmp/a)b", "/tmp/a\nb", "/tmp/a\u0000b"]) {
    assert.throws(() => assertProfilePath(bad), /quote, backslash, parenthesis, or control character/);
    assert.throws(() => profile("none", { workdir: bad }), /quote, backslash, parenthesis, or control character/);
  }
});

test("bwrap argv is unshared, and loopback is refused", () => {
  const argv = buildBwrapArgv({
    network: "none",
    repo,
    workdir,
    home,
    command: ["node", "src/cli.mjs", "memory"],
    systemDirs: ["/usr", "/bin"],
    nodePrefix: "/usr/local",
  });
  assert.equal(argv[0], "bwrap");
  for (const flag of ["--die-with-parent", "--new-session", "--unshare-all", "--unshare-net", "--proc", "--dev", "--tmpfs"]) {
    assert.equal(argv.includes(flag), true, flag);
  }
  assert.equal(argv.includes("--share-net"), false);
  assert.deepEqual(argv.slice(argv.indexOf("--setenv"), argv.indexOf("--setenv") + 3), ["--setenv", "HOME", workdir]);
  assert.equal(argv.includes(home), false);
  const host = buildBwrapArgv({
    network: "host", repo, workdir, home, command: ["true"], systemDirs: ["/usr"], nodePrefix: "/usr",
  });
  assert.equal(host.includes("--share-net"), true);
  assert.equal(host.includes("--unshare-net"), false);
  assert.throws(() => buildBwrapArgv({
    network: "loopback", repo, workdir, home, command: ["true"], systemDirs: ["/usr"], nodePrefix: "/usr",
  }), new RegExp(loopbackRefusal("bwrap").slice(0, 40)));
  assert.match(loopbackRefusal("bwrap"), /--network none/);
  assert.match(loopbackRefusal("bwrap"), /--network host/);
});

test("docker and podman argv drop privileges, and loopback is refused", () => {
  const spec = {
    backend: "docker",
    network: "none",
    repo,
    workdir,
    home,
    command: ["node", "src/cli.mjs", "gate"],
    env: { KAFKA_SRE_SANDBOX: "1", PATH: "/secret" },
    image: "kafka-sre-sandbox:local",
    uid: 1000,
    gid: 1000,
  };
  const docker = buildContainerArgv(spec);
  for (const flag of ["--rm", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--pids-limit=256", "--memory=2g", "--network=none"]) {
    assert.equal(docker.includes(flag), true, flag);
  }
  assert.equal(docker.includes("--tmpfs"), true);
  assert.equal(docker[docker.indexOf("--tmpfs") + 1], "/tmp:rw,noexec,nosuid,size=256m");
  assert.equal(docker.includes("--privileged"), false);
  assert.equal(docker.join(" ").includes("docker.sock"), false);
  assert.equal(docker.includes(`${repo}:/workspace:ro`), true);
  assert.equal(docker.includes(`${workdir}:/sandbox:rw`), true);
  assert.equal(docker.includes("-w"), true);
  assert.equal(docker[docker.indexOf("-w") + 1], "/workspace");
  assert.equal(docker.includes("--user"), true);
  assert.equal(docker[docker.indexOf("--user") + 1], "1000:1000");
  assert.equal(docker.includes("--"), false);
  assert.equal(docker.includes("PATH=/secret"), false);
  const imageAt = docker.indexOf("kafka-sre-sandbox:local");
  assert.deepEqual(docker.slice(imageAt), ["kafka-sre-sandbox:local", "node", "src/cli.mjs", "gate"]);
  const podman = buildContainerArgv({ ...spec, backend: "podman" });
  assert.equal(podman.includes("--userns=keep-id"), true);
  assert.equal(podman[0], "podman");
  assert.throws(() => buildContainerArgv({ ...spec, network: "loopback" }), /--network none/);
  assert.match(loopbackRefusal("docker"), /--network host/);
  assert.match(loopbackRefusal("podman"), /podman cannot enforce loopback-only/);
  assert.throws(() => buildContainerArgv({ ...spec, repo: home }), /home directory/);
  assert.throws(() => buildContainerArgv({ ...spec, roBind: ["/var/run/docker.sock"] }), /container socket/);
});

test("image build argv is docker or podman and names the sandbox Dockerfile", () => {
  const argv = buildImageArgv({
    backend: "docker",
    image: "kafka-sre-sandbox:local",
    dockerfile: "/srv/harness/sandbox/Dockerfile",
    context: "/srv/harness/sandbox",
  });
  assert.deepEqual(argv, [
    "docker", "build", "--file", "/srv/harness/sandbox/Dockerfile",
    "--tag", "kafka-sre-sandbox:local", "/srv/harness/sandbox",
  ]);
});

test("auto picks one backend and an explicit miss does not fall back", () => {
  const available = { seatbelt: true, bwrap: false, docker: true, podman: true };
  assert.equal(selectBackend({ platform: "darwin", requested: "auto", available }).backend, "seatbelt");
  assert.equal(selectBackend({ platform: "linux", requested: "auto", available: { ...available, seatbelt: false, bwrap: true } }).backend, "bwrap");
  assert.equal(selectBackend({ platform: "freebsd", requested: "auto", available }).backend, "docker");
  const missed = selectBackend({ platform: "darwin", requested: "bwrap", available });
  assert.equal(missed.ok, false);
  assert.match(missed.reason, /bwrap is not available/);
  assert.match(missed.reason, /Refusing/);
  assert.equal(selectBuildBackend({ requested: "seatbelt", available }).ok, false);
  assert.equal(selectBuildBackend({ requested: "", available: { docker: false, podman: true } }).backend, "podman");
});

test("the sandbox env drops credentials and keeps only a loopback service URL", () => {
  const parent = {
    PATH: "/usr/bin",
    HOME: "/home/user",
    AWS_SECRET_ACCESS_KEY: "aws-secret",
    GCP_TOKEN: "gcp",
    GOOGLE_APPLICATION_CREDENTIALS: "/tmp/gcp.json",
    GITHUB_TOKEN: "gh",
    GH_TOKEN: "gh2",
    SLACK_TOKEN: "slack",
    OPENAI_API_KEY: "openai",
    ANTHROPIC_API_KEY: "anthropic",
    SSH_AUTH_SOCK: "/tmp/agent",
    OPENCODE_CONFIG_DIR: "/tmp/oc",
    KUBECONFIG: "/home/user/.kube/config",
    OMLX_URL: "http://127.0.0.1:8000/v1",
    VERIFIER_URL: "http://example.invalid/v1",
  };
  const bad = buildSandboxEnv(parent, { backend: "seatbelt", workdir, home: workdir, tmpdir: `${workdir}/tmp` });
  assert.equal(bad.ok, false);
  assert.match(bad.reason, /VERIFIER_URL/);
  delete parent.VERIFIER_URL;
  parent.KAFKA_SRE_VERIFIER_URL = "http://localhost:9/v1";
  const built = buildSandboxEnv(parent, {
    backend: "seatbelt", workdir, home: workdir, tmpdir: `${workdir}/tmp`, offline: true,
  });
  assert.equal(built.ok, true);
  assert.equal(built.env.KAFKA_SRE_SANDBOX, "1");
  assert.equal(built.env.KAFKA_SRE_NO_DELIVERY, "1");
  assert.equal(built.env.KAFKA_SRE_SANDBOX_WORKDIR, workdir);
  assert.equal(built.env.HOME, workdir);
  assert.equal(built.env.KUBECONFIG, "/dev/null");
  assert.equal(built.env.OMLX_URL, "http://127.0.0.1:8000/v1");
  assert.equal(built.env.AWS_SECRET_ACCESS_KEY, undefined);
  assert.equal(built.env.GITHUB_TOKEN, undefined);
  assert.equal(built.env.SLACK_TOKEN, undefined);
  assert.equal(built.env.SSH_AUTH_SOCK, undefined);
  assert.equal(isLoopbackUrl("http://[::1]:9/"), true);
  assert.equal(isLoopbackUrl("http://user:pass@127.0.0.1/"), false);
  assert.equal(isLoopbackUrl("http://example.invalid/"), false);
});

test("cluster trust is clamped to read-only and the config path is rewritten", () => {
  const clamped = clampClusterTrust({
    environments: [
      { name: "lab", trust: "allow-all" },
      { name: "demo", trust: "ask" },
    ],
  });
  assert.deepEqual(clamped.environments.map((entry) => entry.trust), ["read-only", "read-only"]);
  const argv = rewriteConfig(["node", "src/cli.mjs", "gate", "--config", "/real/clusters.json", "--", "kubectl", "get", "kafka"], "/tmp/sandbox/config/clusters.json");
  assert.deepEqual(argv, ["node", "src/cli.mjs", "gate", "--config", "/tmp/sandbox/config/clusters.json", "--", "kubectl", "get", "kafka"]);
  assert.equal(classifyCommand(["node", "src/cli.mjs", "memory"], repo).name, "memory");
  assert.throws(() => classifyCommand(["node", "-e", "process.exit(0)"], repo), /refuses node flags/);
  assert.throws(() => classifyCommand(["rm", "-rf", "/"], repo), /refuses "rm"/);
});

test("kubeconfig context is checked and an escaping symlink is refused", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-kube-"));
  try {
    const file = path.join(dir, "config");
    await writeFile(file, "apiVersion: v1\nkind: Config\ncurrent-context: kind-lab\ncontexts:\n- name: other\n");
    assert.equal(readCurrentContext(await readFile(file, "utf8")), "kind-lab");
    assert.equal(readCurrentContext("current-context: kind-lab # east\n"), "kind-lab");
    assert.equal(readCurrentContext("current-context: \"kind-lab\" # east\n"), "kind-lab");
    await writeFile(file, "apiVersion: v1\ncurrent-context: kind-lab # east\n");
    assert.equal((await inspectKubeconfig(file, "kind-lab")).currentContext, "kind-lab");
    const inspected = await inspectKubeconfig(file, "kind-lab");
    assert.equal(inspected.currentContext, "kind-lab");
    await assert.rejects(() => inspectKubeconfig(file, "prod-strimzi"), /not "prod-strimzi"/);
    const alias = path.join(dir, "alias");
    await symlink(file, alias);
    assert.equal((await inspectKubeconfig(alias)).path.endsWith("config"), true);
    const outside = path.join(dir, "outside");
    await symlink("/etc/passwd", outside);
    await assert.rejects(() => inspectKubeconfig(outside), /outside its directory|broken symlink/);
    const broken = path.join(dir, "broken");
    await symlink(path.join(dir, "missing"), broken);
    await assert.rejects(() => inspectKubeconfig(broken), /broken symlink|does not exist/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("default outbox, memory, and state stay inside the sandbox workdir", () => {
  const env = { KAFKA_SRE_SANDBOX_WORKDIR: "/tmp/sandbox-root", KAFKA_SRE_MEMORY: "/real/memory" };
  assert.equal(resolveDefaultPath("outbox", "outbox", env), path.resolve("/tmp/sandbox-root/outbox"));
  assert.equal(resolveDefaultPath("memory", "/real/memory", env), path.resolve("/tmp/sandbox-root/memory"));
  assert.equal(resolveDefaultPath("state", ".state/schedules.json", env), path.resolve("/tmp/sandbox-root/.state/schedules.json"));
  assert.equal(resolveDefaultPath("lock", ".state/loop.lock", env), path.resolve("/tmp/sandbox-root/.state/loop.lock"));
  assert.equal(resolveDefaultPath("outbox", "/explicit/outbox", {}), path.resolve("/explicit/outbox"));
});

test("KAFKA_SRE_NO_DELIVERY refuses slack, teams, and email before any fetch", async () => {
  const env = { KAFKA_SRE_NO_DELIVERY: "1", SLACK_WEBHOOK_URL: "https://example.invalid/hook" };
  let called = false;
  await assert.rejects(() => deliver({
    at: "2026-01-01T00:00:00.000Z",
    cluster: "demo",
    playbook: "strimzi-health",
    markdown: "report",
  }, {
    targets: ["local", "slack", "teams", "email"],
    outbox: "/tmp/does-not-need-to-exist",
    env,
    fetchImpl: async () => {
      called = true;
      return { ok: true };
    },
  }), /KAFKA_SRE_NO_DELIVERY=1 refuses slack, teams, email/);
  assert.equal(called, false);
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-local-"));
  try {
    const results = await deliver({
      at: "2026-01-01T00:00:00.000Z",
      cluster: "demo",
      playbook: "strimzi-health",
      markdown: "local only",
    }, { targets: ["local"], outbox: dir, env });
    assert.equal(results[0].status, "written");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

function runCli(args, env) {
  const child = spawn(process.execPath, ["src/cli.mjs", ...args], { cwd: root, env });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout\n${stdout}\n${stderr}`));
    }, 30000);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

test("the CLI refuses outbound delivery and keeps writes in the sandbox workdir", async () => {
  const locked = await runCli([
    "triage", "--file", "incidents/example-lag.json", "--config", "config/clusters.example.json",
    "--no-llm", "--deliver", "slack,email",
  ], { ...process.env, KAFKA_SRE_NO_DELIVERY: "1", SLACK_WEBHOOK_URL: "https://example.invalid/hook" });
  assert.equal(locked.code, 1, locked.stderr);
  assert.match(locked.stderr, /KAFKA_SRE_NO_DELIVERY=1/);
  const work = await mkdtemp(path.join(tmpdir(), "kafka-sre-work-"));
  const marker = "sandbox-workdir-marker-55";
  try {
    const noted = await runCli(["memory", "agent", "--add", marker], {
      ...process.env,
      KAFKA_SRE_SANDBOX_WORKDIR: work,
      KAFKA_SRE_MEMORY: path.join(work, "should-not-use"),
    });
    assert.equal(noted.code, 0, noted.stderr);
    const agent = await readFile(path.join(work, "memory", "agent.md"), "utf8");
    assert.match(agent, new RegExp(marker));
    let repoAgent = "";
    try {
      repoAgent = await readFile(path.join(root, "memory", "agent.md"), "utf8");
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    assert.equal(repoAgent.includes(marker), false);
  } finally {
    await rm(work, { recursive: true, force: true });
  }
});

test("the sandbox Dockerfile is the non-root bookworm image and does not fetch a script", async () => {
  const text = await readFile(path.join(root, "sandbox", "Dockerfile"), "utf8");
  assert.match(text, /^FROM node:22-bookworm-slim\b/m);
  assert.match(text, /^USER sandbox\b/m);
  assert.doesNotMatch(text, /\bcurl\b|\bwget\b|\bADD\b|privileged|pipe/);
});

test("live seatbelt containment", async () => {
  if (process.platform !== "darwin") {
    assert.notEqual(autoOrder(process.platform)[0], "seatbelt");
    return;
  }
  try {
    await accessFile("/usr/bin/sandbox-exec", constants.X_OK);
  } catch {
    assert.equal(autoOrder("darwin").includes("seatbelt"), true);
    return;
  }
  const work = await mkdtemp(path.join(tmpdir(), "kafka-sre-seatbelt-"));
  const outsideDir = await mkdtemp(path.join(tmpdir(), "kafka-sre-outside-"));
  const outside = path.join(outsideDir, "canary.txt");
  const repoCanary = path.join(root, ".sandbox-canary-refused");
  const script = path.join(work, "canary.mjs");
  await writeFile(outside, "outside-canary");
  await writeFile(script, [
    "import { readFileSync, writeFileSync } from 'node:fs';",
    "const [workdir, outsideFile, repoFile] = process.argv.slice(2);",
    "writeFileSync(workdir + '/inside-ok', 'ok');",
    "try { readFileSync(outsideFile); process.exit(2); } catch { /* refused */ }",
    "try { writeFileSync(repoFile, 'no'); process.exit(3); } catch { /* refused */ }",
    "process.stdout.write('contained\\n');",
    "",
  ].join("\n"));
  try {
    const result = await containForTest({
      backend: "seatbelt",
      network: "none",
      command: [process.execPath, script, work, outside, repoCanary],
      workdir: work,
      repo: root,
      roBind: [],
      cwd: root,
    });
    assert.equal(result.code, 0, `${result.stdout}\n${result.stderr}`);
    assert.match(result.stdout, /contained/);
    assert.equal(await readFile(path.join(work, "inside-ok"), "utf8"), "ok");
    await assert.rejects(() => readFile(repoCanary, "utf8"), (error) => error.code === "ENOENT");
  } finally {
    await rm(repoCanary, { force: true });
    await rm(work, { recursive: true, force: true });
    await rm(outsideDir, { recursive: true, force: true });
  }
});

test("a seatbelt loopback profile is accepted by sandbox-exec", async () => {
  if (process.platform !== "darwin") {
    assert.notEqual(autoOrder(process.platform)[0], "seatbelt");
    return;
  }
  try {
    await accessFile("/usr/bin/sandbox-exec", constants.X_OK);
  } catch {
    assert.equal(autoOrder("darwin").includes("seatbelt"), true);
    return;
  }
  const work = await mkdtemp(path.join(tmpdir(), "kafka-sre-loop-"));
  await mkdir(path.join(work, "tmp"), { recursive: true });
  try {
    const result = await containForTest({
      backend: "seatbelt",
      network: "loopback",
      command: [process.execPath, "-e", "process.exit(0)"],
      workdir: work,
      repo: root,
      roBind: [],
      cwd: root,
    });
    assert.equal(result.code, 0, result.stderr);
  } finally {
    await rm(work, { recursive: true, force: true });
  }
});

const hostBackends = {
  platform: "darwin",
  available: { seatbelt: true, bwrap: false, docker: false, podman: false },
};

function containerSpec(extra = {}) {
  return {
    backend: "docker",
    network: "none",
    repo,
    workdir,
    home,
    command: ["node", "src/cli.mjs", "gate"],
    env: {},
    image: "kafka-sre-sandbox:local",
    uid: 1000,
    gid: 1000,
    ...extra,
  };
}

async function captureSandbox(invocation, hooks) {
  let stdout = "";
  let stderr = "";
  const out = process.stdout.write.bind(process.stdout);
  const err = process.stderr.write.bind(process.stderr);
  process.stdout.write = (chunk) => { stdout += chunk; return true; };
  process.stderr.write = (chunk) => { stderr += chunk; return true; };
  try {
    const code = await performSandbox(invocation, hooks);
    return { code, stdout, stderr };
  } finally {
    process.stdout.write = out;
    process.stderr.write = err;
  }
}

test("container argv drops the post-image --, maps repo paths, and clamps uid 0", () => {
  const classified = classifyCommand(["memory"], repo);
  assert.equal(classified.argv[1], path.join(repo, "src", "cli.mjs"));
  const argv = buildContainerArgv(containerSpec({ command: classified.argv }));
  const imageAt = argv.indexOf("kafka-sre-sandbox:local");
  assert.equal(argv.includes("--"), false);
  assert.deepEqual(argv.slice(imageAt), [
    "kafka-sre-sandbox:local", "node", "/workspace/src/cli.mjs", "memory",
  ]);
  const script = path.join(repo, "src", "cli.mjs");
  const absolute = classifyCommand(["node", script, "gate"], repo);
  const mapped = buildContainerArgv(containerSpec({ command: absolute.argv, uid: 0, gid: 0 }));
  assert.equal(mapped.includes("--"), false);
  assert.equal(mapped.includes(script), false);
  assert.equal(mapped.includes("/workspace/src/cli.mjs"), true);
  assert.equal(mapped[mapped.indexOf("--user") + 1], "10001:10001");
});

test("container --ro-bind refuses a reserved path", () => {
  for (const reserved of ["/", "/workspace", "/sandbox", "/tmp", "/etc", "/proc", "/dev", "/usr", "/bin", "/sbin", "/lib", "/lib64", "/tmp/scratch", "/usr/bin"]) {
    assert.throws(() => buildContainerArgv(containerSpec({ roBind: [reserved] })), /reserved path|Refusing to mount/);
  }
  assert.throws(() => buildContainerArgv(containerSpec({ roBind: ["/workspace"] })), /reserved path/);
  assert.doesNotThrow(() => buildContainerArgv(containerSpec({ roBind: ["/opt/data"] })));
});

test("ro-bind refuses an ancestor of home and .ssh on every backend", () => {
  const base = {
    network: "none",
    repo,
    workdir,
    home,
    command: ["true"],
    systemDirs: ["/usr"],
    nodePrefix: "/usr/local",
    roBind: [],
  };
  for (const extra of ["/home", path.join(home, ".ssh")]) {
    assert.throws(() => buildContainerArgv(containerSpec({ roBind: [extra] })), /ancestor|sensitive|home directory/);
    assert.throws(() => buildBwrapArgv({ ...base, roBind: [extra] }), /ancestor|sensitive|home directory/);
    assert.throws(() => buildSeatbeltProfile({ ...base, roBind: [extra] }), /ancestor|sensitive|home directory/);
  }
  assert.throws(() => buildContainerArgv(containerSpec({ roBind: ["/"] })), /Refusing to mount \/|reserved path/);
  assert.doesNotThrow(() => buildBwrapArgv({ ...base, roBind: ["/usr"] }));
});

test("boolean sandbox flags do not consume the next token", () => {
  assert.deepEqual([...BOOL_FLAGS].sort(), ["dry-run", "json", "keep-workdir", "offline"]);
  const before = parseSandboxInvocation(["--offline", "run", "--", "memory"]);
  assert.equal(before.sub, "run");
  assert.equal(before.flags.offline, true);
  assert.deepEqual(before.command, ["memory"]);
  const command = parseSandboxInvocation(["run", "--dry-run", "memory"]);
  assert.equal(command.sub, "run");
  assert.equal(command.flags["dry-run"], true);
  assert.deepEqual(command.command, ["memory"]);
  const kept = parseSandboxInvocation(["run", "--keep-workdir", "--json", "gate"]);
  assert.equal(kept.flags["keep-workdir"], true);
  assert.equal(kept.flags.json, true);
  assert.deepEqual(kept.command, ["gate"]);
  const valued = parseSandboxInvocation(["--backend", "docker", "--network", "none", "check"]);
  assert.equal(valued.flags.backend, "docker");
  assert.equal(valued.flags.network, "none");
  assert.equal(valued.sub, "check");
});

test("the sandbox CLI shares that parser", async () => {
  const before = await runCli([
    "sandbox", "--offline", "run", "--dry-run", "--config", "config/clusters.example.json", "--", "memory",
  ]);
  const text = `${before.stdout}\n${before.stderr}`;
  assert.doesNotMatch(text, /takes check, run, or build|needs a command|Unknown command/);
  assert.match(text, /dry-run|not available|Refusing/);
  const inline = await runCli([
    "sandbox", "run", "--dry-run", "--offline", "--config", "config/clusters.example.json", "memory",
  ]);
  const inlineText = `${inline.stdout}\n${inline.stderr}`;
  assert.doesNotMatch(inlineText, /needs a command|takes check, run, or build|Unknown command/);
  assert.match(inlineText, /dry-run|not available|Refusing/);
  const child = spawn(process.execPath, [
    "scripts/sandbox-run.mjs", "--dry-run", "--offline", "--config", "config/clusters.example.json", "memory",
  ], { cwd: root, env: process.env });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  const result = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout\n${stdout}\n${stderr}`));
    }, 30000);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
  const scriptText = `${result.stdout}\n${result.stderr}`;
  assert.doesNotMatch(scriptText, /needs a command|takes check, run, or build/);
  assert.match(scriptText, /dry-run|not available|Refusing/);
});

test("--workdir that overlaps the repository is refused", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-over-"));
  const repoDir = path.join(dir, "repo");
  const inside = path.join(repoDir, "nested");
  await mkdir(inside, { recursive: true });
  await writeFile(path.join(inside, "keep.txt"), "keep");
  const link = path.join(dir, "repo-link");
  await symlink(repoDir, link);
  const hooks = { ...hostBackends, root: repoDir };
  const run = (workdir) => performSandbox({
    sub: "run",
    flags: { "dry-run": true, offline: true, backend: "seatbelt", network: "none", workdir },
    command: ["memory"],
  }, hooks);
  try {
    await assert.rejects(() => run(repoDir), /--workdir/);
    await assert.rejects(() => run(inside), /--workdir/);
    await assert.rejects(() => run(dir), /--workdir/);
    await assert.rejects(() => run(link), /--workdir/);
    assert.deepEqual(await readdir(inside), ["keep.txt"]);
    assert.equal((await readdir(repoDir)).includes("tmp"), false);
    assert.equal((await readdir(repoDir)).includes("config"), false);
    const parentNames = await readdir(dir);
    assert.equal(parentNames.includes("tmp"), false);
    assert.equal(parentNames.includes("outbox"), false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("a symlinked home denies its real sensitive paths, and a symlinked --ro-bind is refused", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-link-"));
  const realHome = path.join(dir, "real");
  const linkHome = path.join(dir, "link");
  const outside = path.join(dir, "outside");
  await mkdir(path.join(realHome, ".ssh"), { recursive: true });
  await mkdir(outside);
  await symlink(realHome, linkHome);
  const sshLink = path.join(outside, "keys");
  const upLink = path.join(outside, "up");
  await symlink(path.join(realHome, ".ssh"), sshLink);
  await symlink(dir, upLink);
  const repoDir = path.join(outside, "repo");
  const work = path.join(outside, "work");
  await mkdir(repoDir);
  await mkdir(work);
  try {
    const text = await seatbeltProfileFor({
      network: "none",
      repo,
      workdir,
      home: linkHome,
      nodePrefix: "/usr/local",
      roBind: [],
    });
    const real = await realpath(linkHome);
    assert.notEqual(real, path.resolve(linkHome));
    for (const dirPath of [...sensitivePaths(linkHome), ...sensitivePaths(real)]) {
      assert.equal(text.includes(`(deny file-read* (subpath "${dirPath}"))`), true, dirPath);
    }
    const hooks = { ...hostBackends, root: repoDir, home: linkHome };
    const flags = { "dry-run": true, offline: true, backend: "seatbelt", network: "none", workdir: work };
    await assert.rejects(() => performSandbox({
      sub: "run",
      flags: { ...flags, "ro-bind": sshLink },
      command: ["memory"],
    }, hooks), /sensitive/);
    await assert.rejects(() => performSandbox({
      sub: "run",
      flags: { ...flags, "ro-bind": upLink },
      command: ["memory"],
    }, hooks), /ancestor/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("--dry-run leaves an explicit --workdir untouched", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-dry-"));
  const repoDir = path.join(dir, "repo");
  const work = path.join(dir, "work");
  await mkdir(repoDir);
  await mkdir(work);
  await writeFile(path.join(work, "marker"), "keep");
  const config = path.join(dir, "clusters.json");
  const hooks = { ...hostBackends, root: repoDir };
  const invocation = {
    sub: "run",
    flags: { "dry-run": true, offline: true, backend: "seatbelt", network: "none", workdir: work, config },
    command: ["memory"],
  };
  try {
    await writeFile(config, JSON.stringify({ environments: [{ name: "lab", trust: "allow-all" }] }));
    const ok = await captureSandbox(invocation, hooks);
    assert.equal(ok.code, 0, `${ok.stderr}\n${ok.stdout}`);
    assert.match(ok.stdout, /dry-run/);
    assert.deepEqual(await readdir(work), ["marker"]);
    await writeFile(config, "{\"environments\":");
    await assert.rejects(() => captureSandbox(invocation, hooks), /not JSON/);
    assert.deepEqual(await readdir(work), ["marker"]);
    await writeFile(config, JSON.stringify({ environments: "nope" }));
    await assert.rejects(() => captureSandbox(invocation, hooks), /must be a list/);
    assert.deepEqual(await readdir(work), ["marker"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("the sandbox launch record keeps no bare token", async () => {
  // Synthetic values, put together at run time so no file holds one whole.
  const bare = [
    ...["p", "o", "u", "s", "r"].map((kind, i) => `${"gh"}${kind}_${"ABCDE"[i].repeat(36)}`),
    `${"github"}${"_pat"}_${"F".repeat(22)}_${"g".repeat(40)}`,
    `${"AK"}${"IA"}${"2".repeat(16)}`,
    `${"AS"}${"IA"}${"7".repeat(16)}`,
    `${"sk"}-${"ant"}-api03-${"h".repeat(28)}`,
    `${"sk"}-${"proj"}-${"J".repeat(28)}`,
    `${"sk"}-${"K".repeat(24)}`,
  ];
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-bare-"));
  const repoDir = path.join(dir, "repo");
  const work = path.join(dir, "work");
  await mkdir(repoDir);
  await mkdir(work);
  const config = path.join(dir, "clusters.json");
  await writeFile(config, JSON.stringify({ environments: [{ name: "lab", trust: "allow-all" }] }));
  const spawned = [];
  const hooks = {
    ...hostBackends,
    root: repoDir,
    spawnImpl: (file, args) => {
      spawned.push([file, ...args]);
      return { on(event, listener) { if (event === "close") setImmediate(() => listener(0, null)); } };
    },
  };
  try {
    const result = await captureSandbox({
      sub: "run",
      flags: { offline: true, backend: "seatbelt", network: "none", workdir: work, config },
      command: ["memory", "agent", "--add", `pushed with ${bare.join(" and ")} to origin`, "demo-kafka-0", ...bare],
    }, hooks);
    assert.equal(result.code, 0, `${result.stderr}\n${result.stdout}`);
    assert.equal(spawned.length, 1, "the fake spawn ran once");
    const text = await readFile(path.join(work, "outbox", "audit", "sandbox.jsonl"), "utf8");
    const records = text.trim().split("\n").map((line) => JSON.parse(line));
    assert.equal(records.length, 1);
    const [record] = records;
    assert.equal(record.event, "sandbox-launch");
    assert.equal(record.backend, "seatbelt");
    const kept = [
      "memory", "agent", "--add",
      `pushed with ${bare.map(() => "[redacted]").join(" and ")} to origin`,
      "demo-kafka-0",
      ...bare.map(() => "[redacted]"),
    ];
    const at = record.command.indexOf("memory");
    assert.deepEqual(record.command.slice(at, at + kept.length), kept);
    // The process itself still gets the command as it was typed.
    for (const value of bare) assert.equal(spawned[0].includes(value), true);
    for (const value of bare) assert.equal(text.includes(value), false, "a bare token was kept");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("docker dry-run maps a bare harness command onto /workspace/src/cli.mjs", async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-map-"));
  const work = path.join(dir, "work");
  await mkdir(work);
  await writeFile(path.join(work, "marker"), "keep");
  try {
    const result = await captureSandbox({
      sub: "run",
      flags: {
        "dry-run": true,
        offline: true,
        backend: "docker",
        network: "none",
        workdir: work,
        config: path.join(root, "config", "clusters.example.json"),
      },
      command: ["memory"],
    }, {
      platform: "linux",
      available: { seatbelt: false, bwrap: false, docker: true, podman: false },
      root,
    });
    assert.equal(result.code, 0, `${result.stderr}\n${result.stdout}`);
    assert.match(result.stdout, /\/workspace\/src\/cli\.mjs/);
    assert.equal(result.stdout.includes(path.join(root, "src", "cli.mjs")), false);
    assert.equal(result.stdout.includes(" -- "), false);
    assert.deepEqual(await readdir(work), ["marker"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("sandbox run takes diagnose as a harness command, in each of its three spellings", async () => {
  const selectors = ["--cluster", "demo", "--runbook", "broker-pod-not-ready", "--dry-run", "--json"];
  const bare = classifyCommand(["diagnose", ...selectors], root);
  assert.deepEqual([bare.kind, bare.name], ["harness", "diagnose"]);
  assert.deepEqual(bare.argv.slice(1), [path.join(root, "src", "cli.mjs"), "diagnose", ...selectors]);
  assert.equal(classifyCommand(["node", "src/cli.mjs", "diagnose", ...selectors], root).name, "diagnose");
  assert.equal(classifyCommand(["kafka-sre", "diagnose", ...selectors], root).name, "diagnose");
  assert.throws(() => classifyCommand(["diagnos", ...selectors], root), /sandbox run refuses "diagnos"\. Allowed commands: .*\bdiagnose\b/);

  // The words after -- stay the command's own: its --dry-run and --json are not the sandbox's.
  const parsed = parseSandboxInvocation(["run", "--offline", "--", "diagnose", ...selectors]);
  assert.deepEqual(parsed.command, ["diagnose", ...selectors]);
  assert.equal(parsed.flags["dry-run"], undefined);
  assert.equal(parsed.flags.json, undefined);

  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-diagnose-box-"));
  const work = path.join(dir, "work");
  await mkdir(work);
  await writeFile(path.join(work, "marker"), "keep");
  try {
    const result = await captureSandbox({
      sub: "run",
      flags: {
        "dry-run": true,
        offline: true,
        backend: "docker",
        network: "none",
        workdir: work,
        config: path.join(root, "config", "clusters.example.json"),
      },
      command: ["diagnose", ...selectors],
    }, {
      platform: "linux",
      available: { seatbelt: false, bwrap: false, docker: true, podman: false },
      root,
    });
    assert.equal(result.code, 0, `${result.stderr}\n${result.stdout}`);
    assert.match(result.stdout, /dry-run/);
    assert.match(result.stdout, /\/workspace\/src\/cli\.mjs/);
    assert.match(result.stdout, /\bdiagnose\b/);
    assert.match(result.stdout, /broker-pod-not-ready/);
    assert.deepEqual(await readdir(work), ["marker"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }

  const cli = await runCli([
    "sandbox", "run", "--dry-run", "--offline", "--config", "config/clusters.example.json", "--", "diagnose", ...selectors,
  ]);
  const text = `${cli.stdout}\n${cli.stderr}`;
  assert.doesNotMatch(text, /sandbox run refuses|needs a command|Unknown command/);
  assert.match(text, /dry-run|not available|Refusing/);
});

test("delivery is refused before the cluster file is read", async () => {
  const work = await mkdtemp(path.join(tmpdir(), "kafka-sre-deliver-"));
  try {
    const result = await runCli([
      "triage",
      "--file", "incidents/example-lag.json",
      "--config", path.join(work, "missing.json"),
      "--no-llm",
      "--deliver", "slack",
      "--lock", path.join(work, "loop.lock"),
      "--outbox", path.join(work, "outbox"),
      "--memory", path.join(work, "memory"),
      "--state", path.join(work, "state.json"),
    ], { ...process.env, KAFKA_SRE_NO_DELIVERY: "1" });
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /KAFKA_SRE_NO_DELIVERY=1 refuses slack/);
    assert.doesNotMatch(result.stderr, /ENOENT|missing\.json/);
  } finally {
    await rm(work, { recursive: true, force: true });
  }
});

test("live seatbelt network: none denies 127.0.0.1, loopback allows it and denies other addresses", async () => {
  if (process.platform !== "darwin") return;
  try {
    await accessFile("/usr/bin/sandbox-exec", constants.X_OK);
  } catch {
    return;
  }
  const server = createServer((socket) => {
    socket.on("error", () => {});
    socket.end("ok");
  });
  server.on("error", () => {});
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const { port } = server.address();
  const work = await mkdtemp(path.join(tmpdir(), "kafka-sre-net-"));
  const script = path.join(work, "probe.mjs");
  await writeFile(script, [
    "import net from 'node:net';",
    "function probe(host, port) {",
    "  return new Promise((resolve) => {",
    "    const socket = net.connect({ host, port, timeout: 1500 });",
    "    let settled = false;",
    "    const finish = (value) => { if (settled) return; settled = true; resolve(value); };",
    "    socket.on('connect', () => { socket.end(); finish('allow'); });",
    "    socket.on('timeout', () => { socket.destroy(); finish('timeout'); });",
    "    socket.on('error', (error) => { socket.destroy(); finish('deny:' + (error.code || 'error')); });",
    "  });",
    "}",
    "const port = Number(process.argv[2]);",
    "const loop = await probe('127.0.0.1', port);",
    "const remote = await probe('192.0.2.1', 9);",
    "process.stdout.write(JSON.stringify({ loop, remote }));",
    "",
  ].join("\n"));
  try {
    const none = await containForTest({
      backend: "seatbelt",
      network: "none",
      command: [process.execPath, script, String(port)],
      workdir: work,
      repo: root,
      roBind: [],
      cwd: root,
    });
    assert.equal(none.code, 0, `${none.stdout}\n${none.stderr}`);
    const noneBody = JSON.parse(none.stdout);
    assert.match(noneBody.loop, /^deny:(EPERM|EACCES)$/);
    const loop = await containForTest({
      backend: "seatbelt",
      network: "loopback",
      command: [process.execPath, script, String(port)],
      workdir: work,
      repo: root,
      roBind: [],
      cwd: root,
    });
    assert.equal(loop.code, 0, `${loop.stdout}\n${loop.stderr}`);
    const loopBody = JSON.parse(loop.stdout);
    assert.equal(loopBody.loop, "allow");
    assert.match(loopBody.remote, /^deny:(EPERM|EACCES)$/);
  } finally {
    server.close();
    await rm(work, { recursive: true, force: true });
  }
});
