# Changelog

## 0.9.1 - 2026-12-25

- A session stays reachable when its courier, the small process that takes its
  messages, dies: the broker starts it again within ten seconds. Until now only
  restarting the session helped. `doctor` names sessions that are cut off.

## 0.9.0 - 2026-12-21

- Idle Antigravity, Devin and Grok sessions wake in any terminal when they run in
  the tool's shared background service; see "Waking idle sessions" in the guide.
- Sessions that share one such service are told apart when they send.
- **Security:** the iTerm2 wake no longer imports Python files from the folder the
  session works in, where a project could have placed code of its own.
- An Antigravity session keeps working with Cross Agent Chat after Antigravity
  updates itself.

## 0.8.0 - 2026-12-21

- Grok CLI sessions can send and receive. Verified with Grok 1.0.116.
- From this version on, an update reaches sessions that are already open.
- `doctor` and the installer say when a supported tool is not connected yet and
  print the command. `setup --provider NAME` now adds to the connected tools.
- Grok reads Claude's hooks, so an open Grok session used to be listed as a
  Claude session that never answers, which blocked sending by name.
- The iTerm2 wake works again with current Devin versions.

## 0.7.2 - 2026-12-21

- A session's address survives a restart or resume. Replying to a session that
  had been restarted was refused until the sender listed the peers again.

## 0.7.1 - 2026-12-21

- On one Mac without Tailscale, or with only phones on it, discovery is now
  complete, so sending to a session by its title works. It was always refused.
- When Tailscale is stopped, `unanswered` says so.

## 0.7.0 - 2026-12-21

- One install command: it shows the plan, asks, and installs. It downloads the
  built release and checks its SHA-256, so Git is no longer needed.
- Listing peers takes one request per Mac. Macs on 0.6.x work with it in both
  directions; anything older must be updated.
- A session whose startup was interrupted becomes reachable by itself. It
  used to answer "unavailable" for as long as its provider ran, which also kept
  discovery incomplete.
- `peers` includes external endpoints and always says how each peer receives.
- Messages tell the recipient which reply instruction counts.
- `runtime.py` (7,285 lines) and `install.py` (3,896) are split into modules by
  job. The tests run in 25 seconds instead of 130.

## 0.6.8 - 2026-12-21

- A Claude session stays reachable after `/resume`. Claude runs the start hook
  before its own listing shows the resumed session, and the hook took that for
  a hidden child, so the session lost its address until it was restarted.
- Child sessions can send through their parent whichever way Claude Code was
  installed; before, only the native installer was recognised.
- Listing peers no longer waits on tailnet devices that are not Macs, and a Mac
  that never ran Cross Agent Chat no longer makes discovery incomplete.
- When discovery is incomplete, `unanswered` names the Macs and sessions that
  did not answer.
- Peers that use `CAC_ALIAS` show their Claude session name as `title`, and so
  do the messages they send.
- Updating removes old releases that no running session uses, and the lock
  files that accumulated one per session.
- `chat_status` says `expired` for a message nobody read within seven days,
  instead of calling it handed off.
- `doctor` and setup give one short next step.

## 0.6.7 - 2026-12-16

- Retry a failed read-only courier health check once within its deadline.
- When a remote selection expires, show fresh peers from that Mac in the native MCP error. The sender must select the intended recipient again.
- After a confirmed Claude discovery failure or pre-delivery refusal, use the prepared hook inbox. Exact-handle mail stays with its original session. Status checks distinguish queued mail from provider handoff.

## 0.6.6 - 2026-12-10

- No process takes an alias another live process holds, whatever its
  provider or ancestry. 0.6.5 refused only a live ancestor's alias, so a
  worker started in the background (re-parented away from the session that
  launched it) could still take that session's address. Every route write
  now checks this under the routes lock; a registration that loses the race
  registers without the alias. A restarted session still reclaims its alias
  once the previous holder is gone.
- A holder is live only while its own process runs: a zombie, or a recycled
  pid with a different start time, no longer keeps an alias reserved. Routes
  registered before 0.6.6 have no start time; for them only the zombie check
  is new.
- "exact Claude sender is unavailable" now says the session has no route
  and to restart it with `claude --resume`.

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
