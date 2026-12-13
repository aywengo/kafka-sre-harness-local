# Sandbox

A rehearsal runs in two layers. The first is an ephemeral directory: outbox, memory, state, and the audit of the launch stay there, delivery is refused, and every environment is read-only. The second is a real boundary: Seatbelt on macOS, bwrap on Linux, or a docker or podman container. If the boundary you asked for is not there, the command does not run.

`node scripts/sandbox-run.mjs` is the same as `kafka-sre sandbox run`.

## Commands

```bash
node src/cli.mjs sandbox check [--backend auto|seatbelt|bwrap|docker|podman] [--network none|loopback|host] [--kubeconfig <file>] [--context <name>] [--json]
node src/cli.mjs sandbox run  [same options] [--offline] [--config <file>] [--workdir <dir>] [--keep-workdir] [--image <name>] [--memory-limit <size>] [--pids-limit <n>] [--ro-bind <path>] [--dry-run] -- <command>
node src/cli.mjs sandbox build [--backend docker|podman] [--image <name>] [--dry-run]
```

`check` prints the backend it would use and the guarantees that backend actually gives, and exits 1 when it cannot. `run` starts the command. `build` builds `sandbox/Dockerfile` into `kafka-sre-sandbox:local` (or `--image`). The build context is the `sandbox/` directory, which holds the Dockerfile and nothing else.

The command after `--` is one of `triage`, `health`, `dig`, `propose`, `gate`, `memory`, `loops`, `runbooks`, `journal`, `diagnose` (as `node src/cli.mjs <command>`, as `kafka-sre <command>`, or as the bare word), or an interactive session: `pi`, `claude`, or `opencode-safe` (`node scripts/opencode-safe.mjs`). Anything else is refused.

## What the workdir changes

The directory comes from `os.tmpdir()` and is removed on exit, unless you pass `--keep-workdir` or your own `--workdir`. A `--workdir` that is the repository, sits inside it, or contains it is refused. The check uses `realpath`, so a symlink does not get around it. `--dry-run` validates the launch and clamps cluster trust in memory. It does not create that directory and it does not write `config/clusters.json` into an explicit `--workdir`. The process inside gets:

| Variable | Value |
| --- | --- |
| `KAFKA_SRE_SANDBOX` | `1` |
| `KAFKA_SRE_SANDBOX_BACKEND` | the backend that actually started |
| `KAFKA_SRE_SANDBOX_WORKDIR` | the workdir (or `/sandbox` in a container) |
| `KAFKA_SRE_NO_DELIVERY` | `1` |

When `KAFKA_SRE_SANDBOX_WORKDIR` is set, a CLI that was not given `--outbox`, `--memory`, or `--state` uses `<workdir>/outbox`, `<workdir>/memory`, and `<workdir>/.state/...`. That wins over `KAFKA_SRE_MEMORY`. Passing `--outbox`, `--memory`, `--state`, `--audit`, `--loop-state`, `--journal-state`, `--lock`, `--correlation-id`, or `--incident-id` on the `sandbox` command itself does not move those directories or change the launch: the workdir still owns the files, and the CLI's correlation id is recorded only by the commands that already keep one. A launch writes one JSON line to `<workdir>/outbox/audit/sandbox.jsonl`. An ephemeral directory takes that line with it when it is removed.

`KAFKA_SRE_NO_DELIVERY=1` makes `src/channels.mjs` and the CLI refuse Slack, Teams, and email before any webhook is called and before an `.eml` is written. A report whose targets are only `local` is still written.

If you pass `--config`, or `KAFKA_SRE_CONFIG` is already set, or `config/clusters.json` exists, the sandbox writes a copy under the workdir with every environment's `trust` set to `read-only`. `KAFKA_SRE_CONFIG` and `KAFKA_SRE_SANDBOX_CONFIG` point at that copy, and a harness command's `--config` is rewritten to it. The CLI clamps again when `KAFKA_SRE_SANDBOX=1`, so a command that still opens the original file does not keep `ask` or `allow-all`.

The child environment is a short allowlist (`PATH`, locale, `TZ`, `TERM`) plus the variables above. These are omitted: `AWS_*`, `GCP_*`, `GOOGLE_APPLICATION_CREDENTIALS`, `GITHUB_TOKEN`, `GH_TOKEN`, `SLACK_*`, `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `SSH_AUTH_SOCK`, `OPENCODE_CONFIG*`, and `KUBECONFIG`. `OMLX_URL`, `VERIFIER_URL`, and `KAFKA_SRE_VERIFIER_URL` are passed only when the URL is `http` or `https` on `127.0.0.1`, `::1`, or `localhost`, with no user or password. Any other value refuses the launch.

`--offline` sets `KUBECONFIG=/dev/null` and refuses `--kubeconfig`. `--kubeconfig` mounts that one file read-only. A missing file, a broken symlink, or a symlink that resolves outside the directory you named is refused. `--context` reads `current-context`, ignores a trailing `#` comment, and refuses when the value differs. No other kubeconfig is exposed.

## Backends

`auto` tries, in order:

| Host | Order |
| --- | --- |
| macOS | seatbelt, docker, podman |
| Linux | bwrap, podman, docker |
| anything else | docker, podman |

The first one that exists is the one that runs. `--backend seatbelt` on a machine without `/usr/bin/sandbox-exec` exits 1. It does not switch to docker.

### Seatbelt

`/usr/bin/sandbox-exec` gets a generated profile: `(version 1)` and `(deny default)`. Read-only rules cover the system runtime, the Node install that will run the command, the harness repository, the optional kubeconfig file, and each `--ro-bind`. Read-write is the workdir, plus `/dev/tty` when the session is a terminal. The profile then denies reads of `~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config/gh`, `~/.kube`, `~/.netrc`, `~/.npmrc`, `~/.docker`, and `~/Library/Keychains`. When home is a symlink, those paths are denied on the real home as well. The opted-in kubeconfig file is allowed after the `~/.kube` deny, because the last matching rule wins.

A path that contains a quote, a backslash, a parenthesis, or a control character is refused before the profile is written.

Mach lookup, shared memory, and file ioctl are allowed so Node can start. Those are not a grant to read a file, and not a network grant. The profile also allows reading the root directory inode itself, which does not allow reading the files inside it.

| `--network` | What Seatbelt does |
| --- | --- |
| `none` (default) | `(deny network*)` |
| `loopback` | Seatbelt's `localhost` token, which allows `127.0.0.1` and `::1` and denies other addresses, plus unix sockets under the workdir. A numeric host in the profile is rejected by `sandbox-exec`, so the token is the rule that enforces it. |
| `host` | `(allow network*)`, only when you pass it |

### bwrap

The argv is `--die-with-parent`, `--new-session`, `--unshare-all`, and `--unshare-net`. `--share-net` is added only for `--network host`, and `--unshare-net` is left off in that case. System directories and the repository are `--ro-bind`. The host home directory is not mounted. The workdir is `--bind`, with `HOME` and `TMPDIR` pointed at it. `/proc`, `/dev`, and a fresh `/tmp` tmpfs are mounted.

`--network loopback` is refused. bwrap cannot keep a process on the host's loopback without sharing the host network namespace, and sharing it is not loopback-only. Use `--network none`, or `--network host` if you mean the host network.

`--memory-limit` and `--pids-limit` are refused on Seatbelt and bwrap. Those limits are container flags. Passing them and ignoring them would claim a limit the backend does not enforce.

### docker and podman

`sandbox/Dockerfile` starts from `node:22-bookworm-slim`, adds a `sandbox` user, and installs nothing. The run is:

`--rm`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit=256`, `--memory=2g`, `--tmpfs /tmp:rw,noexec,nosuid,size=256m`, `--user` set to your uid and gid, `--network=none`. Uid 0 is clamped to `10001:10001`, so the container does not run as root. Podman also gets `--userns=keep-id`. The repository is `/workspace` read-only. The workdir is `/sandbox` read-write. The working directory is `/workspace`. The image command is the program itself, with no extra `--` after the image name. A bare harness command, and any absolute path inside the repository, is rewritten to `/workspace/...` (the harness CLI becomes `/workspace/src/cli.mjs`).

The host home directory is not mounted. The docker or podman socket is not mounted. `--privileged` is not used. A `--ro-bind` path that contains `:` or `,` is refused, because that would change the mount syntax. On every backend, `--ro-bind` is also refused for `/`, your home directory, an ancestor of your home, and the sensitive paths above, including those paths under home when home is a symlink. A container refuses a `--ro-bind` that collides with `/`, `/workspace`, `/sandbox`, `/tmp`, `/etc`, `/proc`, `/dev`, `/usr`, `/bin`, `/sbin`, `/lib`, or `/lib64`.

`--network loopback` is refused. A container's loopback is its own, not the host's. Use `--network none`, or `--network host` when you need a service on the host's loopback. `check` reports the image as absent until `sandbox build` has produced it, and `run` refuses to start without that image. `sandbox run --backend docker --dry-run`, or the same with `podman`, does not need the image. It validates the flags and prints the planned argv before `sandbox build` has run. It starts nothing.

The docker or podman client itself runs on the host so it can talk to the daemon. The command you named runs in the container, with the allowlisted environment, not with the host's.

## What a green check is

`sandbox check` exits 0 when the backend exists, the network mode is one that backend can enforce, and (for docker or podman) the image is present. The lines it prints are the guarantees above. It does not say the network is isolated when the backend cannot make it so.
