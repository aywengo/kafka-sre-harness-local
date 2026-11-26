# Where this skill comes from

`SKILL.md` and `eval.md` are verbatim copies from <https://github.com/petergyang/no-ai-slop> (MIT, copyright Peter Yang; see `LICENSE`), commit `000650b156983f5159695b441477f4e63b25dc85`, path `skills/no-ai-slop/`.

Left out on purpose: the plugin packaging for other tools (`.codex-plugin/`, `agents/openai.yaml`, `scripts/`, `assets/`). This repository supports Pi, Claude Code and OpenCode, which read `SKILL.md` as it is.

To update, copy the two files again from a newer commit and change the commit above. Do not edit them here: the dashboard's friendlier answers use a short version of its rules (`src/style.mjs`), and a test checks that its word list still matches this file.
