# Codex Data Suite Execution Notes

This directory is for JSON handoff requests only. Markdown notes in this directory are not executable handoff tasks.

For access onboarding requests that include a raw Hive table:

1. In a Codex desktop/app session, first try the Chrome Codex extension against the user's currently logged-in Chrome session.
   - If no direct Chrome tool or existing `browser` object is visible but `mcp__node_repl__js` is available, bootstrap the extension client from `/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs` before deciding the extension is unavailable.
2. Do not use Chrome DevTools MCP or the Codex built-in browser to operate Data Suite.
3. Do not treat existing files in `.agent_handoff/requests/approved/` as proof that the Chrome Codex extension is unavailable.
4. Use handoff JSON only when async handoff is needed or the Chrome Codex extension actually cannot be used.
5. Execute only read-only SQL such as `DESCRIBE`, `SHOW CREATE TABLE`, and `SELECT ... LIMIT`.
