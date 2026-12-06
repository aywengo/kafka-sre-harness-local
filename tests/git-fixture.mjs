// Helpers for tests that need a real Git on a temporary repository. A helper,
// not a test. Git is told to read no configuration of this machine, so signing,
// line-ending and whitespace settings of the person running the suite change
// nothing, and the identity is a fixed generic one (CI has none of its own).

import { execFile } from "node:child_process";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

// A folder that holds the empty global configuration, and the environment that points Git at it.
export async function makeGitHome(label = "git") {
  const home = await mkdtemp(path.join(tmpdir(), `kafka-sre-${label}-home-`));
  await writeFile(path.join(home, "gitconfig"), "", "utf8");
  return home;
}

export function gitEnv(home) {
  return {
    PATH: process.env.PATH,
    HOME: home,
    GIT_CONFIG_GLOBAL: path.join(home, "gitconfig"),
    GIT_CONFIG_NOSYSTEM: "1",
    GIT_TERMINAL_PROMPT: "0",
    GIT_AUTHOR_NAME: "Demo Author",
    GIT_AUTHOR_EMAIL: "author@example.com",
    GIT_COMMITTER_NAME: "Demo Committer",
    GIT_COMMITTER_EMAIL: "committer@example.com",
  };
}

// Runs git in dir. Output is a Buffer pair, so bytes are never decoded. Rejects on a non-zero exit.
export function git(dir, args, { env, input } = {}) {
  const pending = execFileAsync("git", ["-C", dir, ...args], { env, encoding: "buffer", maxBuffer: 64 * 1024 * 1024 });
  if (input !== undefined) pending.child.stdin.end(input);
  return pending;
}

export async function gitText(dir, args, options) {
  return (await git(dir, args, options)).stdout.toString("utf8");
}

// A repository with one commit holding files (a map from path to text), on a branch called main.
export async function makeRepo(env, files = { "README.md": "demo\n" }) {
  const dir = await mkdtemp(path.join(tmpdir(), "kafka-sre-git-repo-"));
  await git(dir, ["init", "-q", "-b", "main"], { env });
  for (const [name, content] of Object.entries(files)) {
    await mkdir(path.dirname(path.join(dir, name)), { recursive: true });
    await writeFile(path.join(dir, name), content);
  }
  await git(dir, ["add", "-A"], { env });
  await git(dir, ["commit", "-q", "-m", "first"], { env });
  return dir;
}
