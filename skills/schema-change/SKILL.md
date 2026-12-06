---
name: schema-change
description: Check Schema Registry subjects in the viewer edition before any registration. Use when a subject, compatibility, or schema evolution comes up.
---

# Schema change

Use the `schema-registry` MCP server in the viewer edition. Prefer `list_`, `get_`, `export_`, `compare_`, and `check_` tools.

Do not call `register_schema` or a delete tool unless the operator asked for that change and the write gate confirmed it. VIEWONLY on a production registry stays on.

A subject, a version or a compatibility result is Observed only when a viewer tool returned it in this session. A Cited record never stands in for it, a guess is a Hypothesis (unverified until a read-only collector runs), and an unread subject goes under Not checked as `Insufficient live evidence — run <read-only check> first`.

If the MCP server is disabled, say so. Do not guess compatibility from memory.
