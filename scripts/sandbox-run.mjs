#!/usr/bin/env node
// `node scripts/sandbox-run.mjs` is `kafka-sre sandbox run` without the
// subcommand word. The same function serves both, so the flags cannot drift.
import { parseSandboxInvocation, performSandbox } from "../src/sandbox.mjs";

const invocation = parseSandboxInvocation(process.argv.slice(2), { defaultSub: "run" });
process.exitCode = await performSandbox(invocation);
