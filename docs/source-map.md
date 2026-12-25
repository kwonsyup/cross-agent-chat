# Source map

Code lives in `src/cross_agent_chat/`. The console script is `cli:main`. Each
module may import the ones above it in its table, never the ones below.

## A message, end to end

```text
session starts      hook → registration (Claude, Codex), devin_hooks, agy, grok
                         → couriers starts one courier_server process for the session
chat_peers          mcp_server → cli → roster → each Mac's tailnet_broker
chat_send           mcp_server → cli → ownership (who is asking)
                         → sending → this Mac's courier, or the other Mac's broker
other Mac's broker  tailnet_broker → receiving → that session's courier
courier             Claude: native cross-session message   (claude_runtime)
                    Codex: daemon input, queue or Stop hook (codex, codex_daemon, codex_hooks)
                    otherwise the inbox, read by the session's next hook
chat_status         tracking
```

## Shared

| Module | Job |
| --- | --- |
| `core` | Routes, aliases, the inbox, locks, private atomic files. |
| `recipient` | `cac2.` handles: they pin one session generation on one Mac. |
| `intents` | What was sent and its outcome, without message text. |
| `tailnet`, `transport`, `remote` | This Mac's Tailscale identity and the message format between Macs. |
| `wire` | Sockets, framing and timeouts. |
| `ownership` | Which live process owns a session, and who a caller may send as. |
| `hook_io` | Provider hook input and output. |

## Providers

| Module | Job |
| --- | --- |
| `claude_runtime` | Claude's session list and native message delivery. |
| `codex`, `codex_daemon` | Codex app-server queue, input and thread metadata. |
| `native_helper`, `codex_desktop` | Codex Desktop's managed helper thread. |
| `devin`, `devin_hooks`, `devin_acp` | Devin's sender capability, hooks and ACP entry. |
| `agy` | Antigravity hooks and ACP entry. |
| `grok` | Grok CLI hooks. |
| `wake` | Wakes an idle session through its tool's shared service, else through iTerm2. |
| `iterm2_bridge` | Optional wake cue for a parked iTerm2 pane. |

## Messaging

| Module | Job |
| --- | --- |
| `couriers`, `courier_server` | One process per session that takes its messages. |
| `registration`, `codex_hooks` | Session start, end and turn hooks. |
| `roster` | Finds peers here and on other Macs. |
| `tracking` | What happened to a sent message. |
| `envelope`, `receiving`, `sending` | Wrap, accept and send a message. |
| `external`, `external_callback` | Owner-enrolled scripts and MCP clients. |
| `tailnet_broker` | The one network listener; answers other Macs, and starts dead couriers again. |
| `mcp_server`, `cli` | The MCP tools and the commands. |
| `mcp_update` | Moves an open session's tool server to a new version. |

## Installer

`config_files` → `provider_config` → `install_state` → `broker_control` →
`staged_install` → `install`. A change to provider files runs in a transaction
that restores every file if any step fails.

## Where to make a change

- **A new provider field or hook:** its provider module, then `provider_config`.
- **A new field in the peer list:** `roster.Target`. Readers ignore fields they
  do not know, so no version check is needed.
- **Who may send or receive:** `ownership`, `recipient`, `external`.
- **What counts as delivered:** `intents`, `couriers.courier_accept`, `receiving`.

Tests replace functions by module attribute (`wire.request_socket`), so call
across modules as `module.name` when a test needs to stand in for it.
`tests/conftest.py` keeps every test away from real providers and services.
