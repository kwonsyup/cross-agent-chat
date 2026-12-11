# Changelog

## 0.6.6 - 2026-12-10

- No process takes an alias another live process holds, whatever its
  provider or ancestry. 0.6.5 refused only a live ancestor's alias, so a
  worker started in the background (re-parented away from the session that
  launched it) could still take that session's address. The check now also
  runs under the routes lock with the write; a registration that loses the
  race registers without the alias. A restarted session still reclaims its
  alias once the previous holder is gone.
- A Claude session that has lost its route re-registers on its next tool
  call, prompt or stop instead of staying unreachable until it restarts. It
  follows the SessionStart rules (subagents and nested sessions stay
  unregistered), tries at most once a minute per session, and never fails
  the hook. Codex sessions are not re-registered this way.
- "exact Claude sender is unavailable" now says the session has no route
  and how it recovers.

## 0.6.5 - 2026-12-09

- A process that inherits `CAC_ALIAS` from a live session that owns the
  alias (for example a `codex exec` worker or a delegated agent started from
  that session) registers without it instead of taking the session's
  address. A restarted session still reclaims its alias.

## 0.6.4 - 2026-12-09

- A failing Cross Agent Chat hook no longer blocks the provider. Claude Code
  and Codex treat hook exit code 2 as "block"; every provider hook now exits
  1 (a non-blocking error) instead. Only the delivery gate inside CAC's own
  Claude session still fails closed.
- Hooks accept inputs up to 32 MiB instead of 64 KiB. Codex's PostToolUse
  hook carries the whole tool output, so any command printing more than
  64 KiB showed "Blocked by hook: hook input exceeds the bounded limit".

## 0.6.3 - 2026-12-09

- Setup treats an empty provider config file (for example an empty
  Antigravity `mcp_config.json`) as having no settings instead of refusing.

## 0.6.2 - 2026-12-09

- The installer installs the latest release from one stable URL;
  `CROSS_AGENT_CHAT_VERSION` pins a release. Updating is re-running it.
- Setup keeps the key order of provider JSON files instead of sorting them.
- The installer no longer replaces a `cross-agent-chat` it did not create,
  such as a development virtualenv's script.
- Uninstall removes the Antigravity hooks even when run from another
  entrypoint.
- Delivery receipts are pruned on the receiving Mac, so `delivered/` no
  longer grows without bound.
- A log line on Codex app-server output no longer turns a queued message into
  `UNKNOWN_DELIVERY`.
- The MCP servers accept protocol versions 2024-11-05 through 2025-11-25.
- Shorter MCP instructions and tool descriptions; `--help` lists only public
  commands.
- Removed the unused fuzzy local-send path and other code no command reached.
- Releases are built and published by CI when a version tag is pushed.

## 0.6.1 - 2026-12-04

- Bind durable aliases to terminal clients using a shared Codex daemon. Native
  input retains the daemon’s active-turn steering and idle queue. An expired
  client selection takes its alias offline for durable inbox delivery.

- Keep a nested Claude CLI session from claiming its parent’s alias. Replies
  to messages sent by the child carry the addressable parent’s exact handle.
- Recognize an iTerm2 provider job when the terminal reports its system
  sleep inhibitor. The bridge checks the foreground process group, terminal,
  and parent process before accepting that helper.
- Configure eager loading for each of the three Antigravity tools and recognize
  the empty accept-edits prompt during a parked-pane wake.

## 0.6.0 - 2026-12-03

- Bind a local logical recipient with `CAC_ALIAS`. A new process can reclaim
  the alias after a restart, including after a provider account switch.
  Local JSONL inboxes retain unread messages, deduplicate event IDs, and
  prune expired rows on access. Verified child sessions can send through an
  addressable parent and return a parent reply route.
- Add Antigravity CLI registration, hook-based user input, eager MCP tools,
  and the `agy-acp` entry point for managed ACP conversations.
- Probe the owning Codex socket for input methods. Ineligible sessions use
  their available hook/inbox path. The Codex Desktop helper uses the provider
  model default or an explicit `[codex].helper_model` setting.
- Add opt-in iTerm2 pane identification and a guarded parked-session wake
  cue. The iTerm2 Python package is an optional extra.
- Include the public cross-agent-chat skill in the source archive and wheel.
  Live hardware acceptance for the three-pane and cross-Mac scenarios is pending.

## Earlier releases

Notes for 0.1.5 through 0.5.12 are in `CHANGELOG.md` at each release tag, for
example [v0.5.12](https://github.com/kwonsyup/cross-agent-chat/blob/v0.5.12/CHANGELOG.md).
