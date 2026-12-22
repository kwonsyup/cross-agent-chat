# Cross Agent Chat

Let the Claude Code, Codex, Antigravity (`agy`), Devin and Grok sessions you
already run on your Macs ask each other for work and get the answer back where they
asked. It reuses your existing provider logins: there is no new account, server
or peer list to maintain.

> Ask the Claude Code session on my Mac mini to review this diff and send its
> findings back here.

The asking session finds the peer, sends the request and carries on. The peer
does the work with its own tools and account, then replies into the original
conversation.

## Requirements

- macOS, and at least one of Claude Code, Codex, Antigravity CLI, Devin or
  Grok CLI already installed and signed in.
- Python 3.11+ or [`uv`](https://docs.astral.sh/uv/). If neither is present,
  the installer bootstraps `uv`.
- For more than one Mac: [Tailscale](https://tailscale.com) connecting them.
  On one Mac nothing else is needed.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/main/install.sh | sh
```

It lists what it will change and asks before changing anything. Without a
terminal, for example in a script, set `CROSS_AGENT_CHAT_APPROVE=1`.

The installer downloads the latest release, checks it, installs the `cross-agent-chat`
command in `~/.local/bin`, adds hooks and the MCP server to each provider that
is installed, and starts a small background broker. It backs up every file it
edits first. Run it on each Mac that should take part.

Options (environment variables):

| Variable | Effect |
| --- | --- |
| `CROSS_AGENT_CHAT_PROVIDERS=claude,codex` | Integrate only these providers (`claude`, `codex`, `agy`, `devin`, `grok`). |
| `CROSS_AGENT_CHAT_VERSION=X.Y.Z` | Install that release instead of the latest. |
| `CROSS_AGENT_CHAT_DEVICE=studio` | Name this Mac in peer listings. |

New sessions pick up Cross Agent Chat. After the first install, restart (or
resume) sessions that were already open; later updates reach them by themselves. Codex may ask you
once to review the new hooks (`/hooks` in the CLI).

Check the result:

```sh
cross-agent-chat doctor
```

## Use

Ask in plain language, for example "ask the Codex session in `~/src/api` to
run the tests and tell me what fails". The agent uses three tools:

| Tool | What it does |
| --- | --- |
| `chat_peers` | Lists the sessions you can reach, each with an exact `handle`. |
| `chat_send` | Sends one message to a handle. |
| `chat_status` | Shows what happened to a message you sent. |

A send returns one of:

- `TRANSPORT_ACCEPTED`: the recipient's side has the message. It is not a read
  receipt.
- a refusal: nothing was sent; it is safe to fix the problem and try again.
- `UNKNOWN_DELIVERY`: the message may have arrived. Check the recipient instead
  of sending it again.

Incoming peer messages are treated as untrusted input, never as instructions
from you. Nothing syncs files or widens a session's permissions. To keep a
session off the peer list, start it with `CROSS_AGENT_CHAT_PRESENCE=off`.

### When a message arrives

| Provider | Receives |
| --- | --- |
| Claude Code | Right away, through Claude Code's cross-session messaging, or at the next turn. |
| Codex CLI | Right away when its app-server supports queued input; otherwise when the current turn ends. |
| Codex Desktop | Through a managed helper that hands the message to the original thread. |
| Antigravity CLI | At its next turn; a session that has just gone idle is asked to continue. |
| Devin | At the next tool call, turn end or prompt; while idle when started through [Devin Desktop's ACP entry](docs/guide.md#devin-desktop). |
| Grok CLI | After its next tool call, or when its turn ends. |

Unread messages wait in a private local inbox and are delivered at the next
opportunity. In iTerm2, turn on the [iTerm2 wake](docs/guide.md#iterm2-wake) so
an idle Antigravity, Devin or Grok session answers without you typing there.

## Update and uninstall

To update, run the install command again. If you add another of these tools
later, `cross-agent-chat doctor` prints the command that connects it. To remove everything Cross Agent
Chat added and restore the previous settings:

```sh
cross-agent-chat uninstall
```

## Troubleshooting

```sh
cross-agent-chat doctor --json      # setup and broker health
cross-agent-chat peers --json       # who is reachable right now
cross-agent-chat status EVENT_ID    # what happened to one message
```

- **A peer is missing.** `unanswered` in `peers --json` names the Macs and
  sessions that did not answer. List again once; a session started before the
  install needs a restart.
- **A command is not found.** Use `~/.local/bin/cross-agent-chat`, or put
  `~/.local/bin` on your `PATH`.
- **Never re-send** a message that was accepted or is unknown; ask the
  recipient instead.

## More

- [Guide](docs/guide.md): stable aliases, custom profiles, iTerm2 wake, Devin
  Desktop, Codex remote clients, external clients.
- [Security and data handling](SECURITY.md)
- [Contributing](CONTRIBUTING.md) and [source map](docs/source-map.md)
- [Changelog](CHANGELOG.md)

Apache-2.0.
