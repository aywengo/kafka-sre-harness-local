---
name: schema-change
description: Check Schema Registry subjects in the viewer edition before any registration. Use when a subject, compatibility, or schema evolution comes up.
---

# Schema change

Use the `schema-registry` MCP server in the viewer edition. Prefer `list_`, `get_`, `export_`, `compare_`, and `check_` tools.

Do not call `register_schema` or a delete tool unless the operator asked for that change and the write gate confirmed it. VIEWONLY on a production registry stays on.

If the MCP server is disabled, say so. Do not guess compatibility from memory.
