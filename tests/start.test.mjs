import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmod, copyFile, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const script = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "scripts", "start.sh");

// A throwaway repo whose PATH holds only stubs, so the script can be checked
// without installing Node or Pi and without opening a port.
async function fakeRepo() {
  const root = await mkdtemp(path.join(tmpdir(), "kafka-sre-start-"));
  const bin = path.join(root, "bin");
  await mkdir(path.join(root, "scripts"), { recursive: true });
  await mkdir(bin, { recursive: true });
  await copyFile(script, path.join(root, "scripts", "start.sh"));
  await chmod(path.join(root, "scripts", "start.sh"), 0o755);
  await writeFile(path.join(root, "calls.txt"), "", "utf8");
  await writeFile(path.join(bin, "curl"), `#!/bin/sh
echo "curl $*" >> "$CALLS"
url=""
for arg in "$@"; do url=$arg; done
case "$url" in
  *4173*) [ -f "$UP_DASH" ] && exit 0; exit 1 ;;
  *7690*) [ -f "$UP_PI" ] && exit 0; exit 1 ;;
esac
exit 1
`, "utf8");
  await writeFile(path.join(bin, "node"), `#!/bin/sh
if [ "$1" = "-p" ]; then echo "$NODE_REPORT"; exit 0; fi
echo "node $*" >> "$CALLS"
case "$1" in
  scripts/pi-web.mjs) touch "$UP_PI" ;;
  *) touch "$UP_DASH" ;;
esac
sleep 30
`, "utf8");
  await writeFile(path.join(bin, "pi"), `#!/bin/sh
if [ "$1" = "--version" ] || [ "$1" = "-v" ]; then echo "1.6.1"; exit 0; fi
if [ "$1" = "list" ]; then printf '%s\n' "$PI_LIST"; exit 0; fi
if [ "$1" = "install" ]; then echo "pi $*" >> "$CALLS"; exit 0; fi
echo "pi $*" >> "$CALLS"
touch "$UP_PI"
sleep 30
`, "utf8");
  await writeFile(path.join(bin, "npm"), `#!/bin/sh
if [ "$1" = "prefix" ]; then echo "$PREFIX"; exit 0; fi
echo "npm $*" >> "$CALLS"
mkdir -p "$PREFIX/bin"
cp "$BIN/pi" "$PREFIX/bin/pi"
chmod +x "$PREFIX/bin/pi"
exit 0
`, "utf8");
  await writeFile(path.join(bin, "brew"), `#!/bin/sh
echo "brew $*" >> "$CALLS"
if [ "$1" = "--prefix" ]; then echo "$PREFIX"; exit 0; fi
mkdir -p "$PREFIX/bin"
cp "$BIN/node" "$PREFIX/bin/node"
chmod +x "$PREFIX/bin/node"
exit 0
`, "utf8");
  for (const name of ["curl", "node", "pi", "npm", "brew"]) {
    await chmod(path.join(bin, name), 0o755);
  }
  return { root, bin };
}

function run(root, bin, { pathBins = [bin], env = {} } = {}) {
  return spawnSync("/bin/bash", [path.join(root, "scripts", "start.sh")], {
    cwd: root,
    env: {
      HOME: root,
      PATH: [...pathBins, "/usr/bin", "/bin"].join(":"),
      CALLS: path.join(root, "calls.txt"),
      BIN: bin,
      PREFIX: path.join(root, "prefix"),
      UP_DASH: path.join(root, "up-dash"),
      UP_PI: path.join(root, "up-pi"),
      NODE_REPORT: "ok 22.19.0",
      PI_LIST: "pi-rpc-web",
      KAFKA_SRE_NO_WAIT: "1",
      KAFKA_SRE_WAIT_SECONDS: "2",
      KAFKA_SRE_PI_WEB_WAIT_SECONDS: "2",
      ...env,
    },
    encoding: "utf8",
  });
}

async function calls(root) {
  return readFile(path.join(root, "calls.txt"), "utf8");
}

test("a page that is already up is left running", async () => {
  const { root, bin } = await fakeRepo();
  await writeFile(path.join(root, "up-dash"), "", "utf8");
  await writeFile(path.join(root, "up-pi"), "", "utf8");
  const result = run(root, bin);
  assert.equal(result.status, 0, result.stderr + result.stdout);
  const log = await calls(root);
  assert.equal(log.includes("node src/cli.mjs"), false);
  assert.equal(log.includes("scripts/pi-web.mjs"), false);
  assert.equal(log.includes("npm "), false);
  assert.match(result.stdout, /dashboard already/);
  assert.match(result.stdout, /Pi web already/);
});

test("starts the dashboard, and Pi web through the project's launcher, never stock pi-rpc-web on its own", async () => {
  const { root, bin } = await fakeRepo();
  const result = run(root, bin, { env: { PI_LIST: "" } });
  assert.equal(result.status, 0, result.stderr + result.stdout);
  const log = await calls(root);
  assert.match(log, /node src\/cli\.mjs dashboard --port 4173/);
  assert.match(log, /node scripts\/pi-web\.mjs/);
  // The launcher loads pi-rpc-web itself, behind its own checks; nothing is installed into Pi's settings.
  assert.equal(log.includes("pi install"), false);
  assert.equal(log.includes("--rpc-web"), false);
  assert.match(result.stdout, /http:\/\/127\.0\.0\.1:4173\//);
  assert.match(result.stdout, /http:\/\/127\.0\.0\.1:7690\//);
});

// Pi web's first start can stay on 503 while it fetches pi-rpc-web. The dashboard
// wait is shorter; this case is ready only after that budget would have expired.
test("waits longer for Pi web than for the dashboard while the launcher starts", async () => {
  const { root, bin } = await fakeRepo();
  await writeFile(path.join(root, "up-dash"), "", "utf8");
  await writeFile(path.join(bin, "node"), `#!/bin/sh
if [ "$1" = "-p" ]; then echo "$NODE_REPORT"; exit 0; fi
echo "node $*" >> "$CALLS"
case "$1" in
  scripts/pi-web.mjs)
    sleep 3
    touch "$UP_PI"
    ;;
  *)
    touch "$UP_DASH"
    ;;
esac
sleep 30
`, "utf8");
  await chmod(path.join(bin, "node"), 0o755);
  const result = run(root, bin, {
    env: { KAFKA_SRE_WAIT_SECONDS: "1", KAFKA_SRE_PI_WEB_WAIT_SECONDS: "5" },
  });
  assert.equal(result.status, 0, result.stderr + result.stdout);
  assert.match(await calls(root), /node scripts\/pi-web\.mjs/);
  assert.match(result.stdout, /http:\/\/127\.0\.0\.1:7690\//);
});

test("uses the patched launcher when it is installed", async () => {
  const { root, bin } = await fakeRepo();
  const launcher = path.join(root, ".local", "share", "kafka-sre", "pi-web");
  await mkdir(path.dirname(launcher), { recursive: true });
  await writeFile(launcher, `#!/bin/sh
echo "launcher" >> "$CALLS"
touch "$UP_PI"
sleep 30
`, "utf8");
  await chmod(launcher, 0o755);
  const result = run(root, bin);
  assert.equal(result.status, 0, result.stderr + result.stdout);
  const log = await calls(root);
  assert.match(log, /launcher/);
  assert.equal(log.includes("scripts/pi-web.mjs"), false);
  assert.equal(log.includes("pi install"), false);
});

test("installs Pi with npm when the pi command is missing", async () => {
  const { root, bin } = await fakeRepo();
  await writeFile(path.join(root, "up-dash"), "", "utf8");
  await writeFile(path.join(root, "up-pi"), "", "utf8");
  const hidden = path.join(root, "no-pi");
  await mkdir(hidden, { recursive: true });
  for (const name of ["curl", "node", "npm"]) {
    await writeFile(path.join(hidden, name), await readFile(path.join(bin, name), "utf8"), "utf8");
    await chmod(path.join(hidden, name), 0o755);
  }
  const result = run(root, bin, { pathBins: [hidden] });
  assert.equal(result.status, 0, result.stderr + result.stdout);
  assert.match(await calls(root), /npm install -g --ignore-scripts @earendil-works\/pi-coding-agent/);
});

test("installs Node.js with Homebrew when node is missing", async () => {
  const { root, bin } = await fakeRepo();
  await writeFile(path.join(root, "up-dash"), "", "utf8");
  await writeFile(path.join(root, "up-pi"), "", "utf8");
  const hidden = path.join(root, "no-node");
  await mkdir(hidden, { recursive: true });
  for (const name of ["curl", "pi", "npm", "brew"]) {
    await writeFile(path.join(hidden, name), await readFile(path.join(bin, name), "utf8"), "utf8");
    await chmod(path.join(hidden, name), 0o755);
  }
  const result = run(root, bin, { pathBins: [hidden] });
  assert.equal(result.status, 0, result.stderr + result.stdout);
  assert.match(await calls(root), /brew install node/);
});

test("stops when Node.js is missing and Homebrew is not there to install it", async () => {
  const { root, bin } = await fakeRepo();
  const hidden = path.join(root, "no-node-no-brew");
  await mkdir(hidden, { recursive: true });
  for (const name of ["curl", "pi", "npm"]) {
    await writeFile(path.join(hidden, name), await readFile(path.join(bin, name), "utf8"), "utf8");
    await chmod(path.join(hidden, name), 0o755);
  }
  const result = run(root, bin, { pathBins: [hidden] });
  assert.equal(result.status, 1, result.stdout);
  assert.match(result.stderr, /Node\.js 22\.19/);
  assert.equal((await calls(root)).includes("npm "), false);
});

test("stops when Node.js is too old to run Pi and Homebrew is not there", async () => {
  const { root, bin } = await fakeRepo();
  const hidden = path.join(root, "old-node");
  await mkdir(hidden, { recursive: true });
  for (const name of ["curl", "node", "pi", "npm"]) {
    await writeFile(path.join(hidden, name), await readFile(path.join(bin, name), "utf8"), "utf8");
    await chmod(path.join(hidden, name), 0o755);
  }
  const result = run(root, bin, { pathBins: [hidden], env: { NODE_REPORT: "old 18.0.0" } });
  assert.equal(result.status, 1, result.stdout);
  assert.match(result.stderr, /22\.19/);
  assert.equal((await calls(root)).includes("brew "), false);
});
