#!/bin/sh
# Run one `tick` for cron. Reports go to outbox/ as usual; this script keeps
# only tick's own messages in .state/tick.log, and only when there is
# something to say, so a quiet run leaves nothing behind.
#
# It deliberately does NOT read .env. A cron job has no business holding
# SLACK_WEBHOOK_URL or SLACK_TOKEN, so nothing run from here can post to
# Slack, whatever a schedule's "deliver" says: a channel with no webhook in
# the environment is skipped. It also runs with --no-llm, so a slow local
# model cannot stack up runs every few minutes.
#
# To post from cron on purpose, add "slack" to that schedule's deliver list
# AND export SLACK_WEBHOOK_URL here. Doing only one still posts nothing.
#
# Fire this every 5 minutes, not every 15. A schedule is due when its last
# run is 15 minutes old, and the last run is stamped with the previous tick's
# start time, so a 15-minute cron lands a few milliseconds early and quietly
# runs every 30. tick only runs what is due, so more frequent is harmless.

cd "$(dirname "$0")/.." || exit 1
mkdir -p .state
log=.state/tick.log

# Keep the log bounded: one rotation at 1 MB.
if [ -f "$log" ] && [ "$(wc -c < "$log")" -gt 1048576 ]; then
  mv "$log" "$log.1"
fi

# stdout is the full report (already in outbox/), so drop it. stderr is tick's
# own status, which is what belongs in the log.
messages=$(node src/cli.mjs tick --no-llm 2>&1 >/dev/null)
code=$?

# Nothing was due and nothing failed: leave no trace.
if [ "$code" -eq 0 ] && [ "$messages" = "No schedule was due." ]; then
  exit 0
fi

printf '%s exit=%s\n%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$code" "$messages" >> "$log"
exit "$code"
