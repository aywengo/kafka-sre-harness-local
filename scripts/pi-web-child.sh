#!/bin/sh
# One Pi web chat. pi-rpc-web starts this program (scripts/pi-web.mjs sets
# PI_BIN to it) once per chat, in the folder and with the flags the page asked
# for. Whatever those were, the chat runs here, in this project:
#
# - --approve loads the project's write gate and skills. A `pi --mode rpc`
#   cannot ask whether to trust the project, so without it they are skipped.
# - --no-session: the chat is not saved.
#
# The arguments pi-rpc-web passes (a session, a model, extra flags) are ignored
# on purpose. The page still picks the model, through the chat's own commands.
set -eu
cd "$(dirname "$0")/.."
exec pi --approve --no-session --mode rpc
