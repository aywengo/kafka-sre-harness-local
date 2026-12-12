import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, constants } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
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
  containForTest,
  inspectKubeconfig,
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
  assert.equal(docker.includes("PATH=/secret"), false);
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
