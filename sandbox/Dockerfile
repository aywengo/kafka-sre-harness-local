# Node runtime for `kafka-sre sandbox run`. The harness is mounted at
# /workspace when a container starts. This image installs nothing, copies
# nothing, and holds no secret. The base tag is the one the sandbox command
# builds; the run flags, not this file, drop the network and the capabilities.
FROM node:22-bookworm-slim

RUN groupadd --system --gid 10001 sandbox \
    && useradd --system --uid 10001 --gid sandbox --home-dir /sandbox --shell /usr/sbin/nologin sandbox \
    && mkdir -p /workspace /sandbox \
    && chown sandbox:sandbox /sandbox

USER sandbox
WORKDIR /workspace
