#!/bin/sh
# Run one `tick` for cron. Reports go to outbox/ as usual; this script keeps
# only tick's own messages in .state/tick.log, and only when there is
# something to say, so a quiet run leaves nothing behind.
#
# It deliberately does NOT read .env as a whole. A cron job has no business
# holding SLACK_WEBHOOK_URL or SLACK_TOKEN, so nothing run from here can post to
# Slack, whatever a schedule's "deliver" says: a channel with no webhook in
# the environment is skipped. The one exception is the model: a schedule with
# "llm": true restates its report with it, so --llm-env hands tick the model's
# own variables from .env (LOCAL_LLM_*, and the key variables config/llm.json
# names) and nothing else in the file. A schedule without "llm": true never calls
# the model. A slow model cannot stack up runs: ticks share one lock, and a tick
# that finds another running skips quietly. Set "timeoutSeconds" on the model in
# config/llm.json to bound each call (30 seconds when it is not set).
#
# To post from cron on purpose, add "slack" to that schedule's deliver list
# AND export SLACK_WEBHOOK_URL here. Doing only one still posts nothing.
#
# Fire this as often as your shortest schedule: every 15 minutes for the
# default 15m cadence. A schedule counts as due up to a minute early (see
# dueSlackMs in src/time.mjs), so cron jitter cannot push a 15-minute schedule
# to 30. Fire more often only for a shorter cadence (healthEvery of 5m needs
# cron every 5) or to retry a failed schedule sooner than the next firing.

cd "$(dirname "$0")/.." || exit 1
mkdir -p .state
log=.state/tick.log

# Keep the log bounded: one rotation at 1 MB.
if [ -f "$log" ] && [ "$(wc -c < "$log")" -gt 1048576 ]; then
  mv "$log" "$log.1"
fi

# stdout is the full report (already in outbox/), so drop it. stderr is tick's
# own status, which is what belongs in the log.
llm_env=""
if [ -f .env ]; then llm_env="--llm-env .env"; fi
messages=$(node src/cli.mjs tick $llm_env 2>&1 >/dev/null)
code=$?

# Nothing was due and nothing failed: leave no trace.
if [ "$code" -eq 0 ] && [ "$messages" = "No schedule was due." ]; then
  exit 0
fi

printf '%s exit=%s\n%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$code" "$messages" >> "$log"
exit "$code"
