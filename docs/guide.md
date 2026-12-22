# Guide

Optional setups. None of them is needed for ordinary use.

## Stable aliases

A handle from `chat_peers` names one conversation. To give a logical recipient
an address that also survives starting a new conversation or switching the
provider account, launch the provider with a distinct alias:

```sh
CAC_ALIAS=reviewer claude
```

Peers on the same Mac can send to `reviewer`; a restarted process with the same
alias takes over its unread mail. An exact `cac2.` handle follows its
conversation through a restart or resume, but never leads to a different one.
While the alias's holder is alive, no other process takes it: workers the
session starts inherit `CAC_ALIAS` but register without it.

## Custom provider profiles

Setup uses `CLAUDE_CONFIG_DIR`, `CODEX_HOME` and `GROK_HOME` when they are set:

```sh
CODEX_HOME=~/.codex-work CLAUDE_CONFIG_DIR=~/.claude-work cross-agent-chat setup --yes
```

`--provider NAME` (repeatable) limits setup to the named providers. Providers
recorded by an earlier install are kept.

## Waking idle sessions

Claude Code and Codex wake by themselves. Antigravity, Devin and Grok do when
their sessions run in the tool's own shared background service: Cross Agent Chat
then joins the conversation as one more client and prompts it. This works in any
terminal and leaves a draft you are typing alone. Turn the service on in the
tool's settings; it applies to sessions you open afterwards:

| Tool | Setting |
| --- | --- |
| Antigravity | `"sharedServer": "auto-start"` in `~/.gemini/antigravity-cli/settings.json`, or **Shared Server** in `/config` |
| Devin | `"process_model": "daemon"` in `~/.config/devin/config.json` |
| Grok | `use_leader = true` under `[cli]` in `~/.grok/config.toml` |

A session can then outlive its window. In particular, stopping the `devin`
process no longer stops its work, and an Antigravity conversation stays listed,
and can be woken, until `agy server stop`.

### iTerm2 wake

For sessions outside a shared service, the bridge can type the cue `Check cross-agent-chat inbox` into that exact pane. It first
checks the pane, the provider process, the foreground job and that the prompt
is empty. Enable iTerm2's Python API, then:

```sh
curl -fsSL https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/main/install.sh | sh -s -- --enable-iterm2-bridge
```

`cross-agent-chat setup --disable-iterm2-bridge` turns it off.

## Devin Desktop

A Devin conversation can receive while idle when Devin Desktop starts it
through Cross Agent Chat's ACP entry, which runs the normal `devin acp` with
your existing login and settings:

```sh
cross-agent-chat devin-acp-registry add      # adds only its own entry to ~/.windsurf/acp/registry.json
```

In Devin Desktop open **Devin User Settings → Agents**, enable **Devin + Cross
Agent Chat**, run **Reload ACP Connections**, and start a conversation with that
agent. It appears as a peer after its first prompt. Peer messages arrive as
messages labelled as untrusted peer input, and tool permissions are asked as
usual. Closing the window ends idle receiving; unread mail stays in the inbox.
`cross-agent-chat devin-acp-registry remove` removes the entry.

An ACP host can start Antigravity the same way with `cross-agent-chat agy-acp`.

## Codex remote clients

A launcher that runs `codex --remote unix:///…` against a shared app-server can
bind the selected thread to its `CAC_ALIAS`:

```sh
cross-agent-chat codex-bind --thread-id UUID --client-pid PID
```

Run the command and the Codex client as children of the same launcher, with
the same `CAC_ALIAS` and `CODEX_HOME`. Before invoking it, atomically write the
selected thread UUID plus a newline to a `cac-selection` file next to the
launcher's Unix socket (directory mode `0700`, file mode `0600`), and remove
that file whenever the current thread is uncertain. Closing the client takes
the alias offline.

## External clients

An owner can enrol a local script or stdio MCP client (for example a Grok
routine) as an endpoint with its own credential file. The credential is passed
by file path, never by value.

```sh
DIR=~/.config/cross-agent-chat/external/grok
mkdir -p "$DIR" && chmod 700 "$DIR"

# Writes a new mode-0600 credential file and prints {"endpoint_id": ...}.
cross-agent-chat external enroll --device studio --name grok \
  --context "Grok routine" --credential-file "$DIR/credential"

# One JSON request on stdin per call:
echo '{"name":"chat_peers","arguments":{}}' |
  cross-agent-chat external-call --credential-file "$DIR/credential"

# Or serve the same tools to a stdio MCP client:
cross-agent-chat external-mcp --credential-file "$DIR/credential"
```

Each `chat_send` from an external client needs a fresh UUID `request_id`;
retrying the same request returns its recorded result instead of sending
again.

`--allow-recipient HANDLE` (repeatable) restricts the endpoint to exact peers;
`external configure-scope` replaces that list later. `external rotate` and
`external revoke` change or end the credential.

To have messages for the endpoint POSTed to it, write a private JSON file
`{"url": "...", "bearer": "..."}` (mode `0600`) and run:

```sh
cross-agent-chat external configure-callback ENDPOINT_ID --config-file "$DIR/callback.json"
```

The URL must be public HTTPS on port 443, or `http://127.0.0.1:PORT/path` on
the same Mac. Redirects are not followed and an uncertain POST is not retried.
A 2xx response only means the receiver accepted the message. Configuring a
callback rotates the endpoint generation, so peers need fresh handles.

See [SECURITY.md](../SECURITY.md#external-endpoints) for the trust model.

## Delivery details

- `chat_send` returns `reply_delivery` (`while_idle`, `next_turn` or `unknown`):
  how an answer can reach the sender. `destination_receiving` describes how the
  recipient can receive. Neither is a receipt.
- `chat_status EVENT_ID` reads the sender's record of one event and never
  sends. For a message to another Mac, pass `--recipient HANDLE` to ask that
  Mac what it observed.
- `cross-agent-chat resolve EVENT_ID` records that you accept an undecided
  event's uncertainty. It does not cancel or re-send anything.
- `chat_peers` reports discovery as `incomplete` when a session or Mac did not
  answer, and names it in `unanswered`. Sending by alias or title is refused
  until discovery is complete; an exact handle still works. A Mac that never
  ran Cross Agent Chat does not count.
- Detached `codex exec` sessions cannot receive; sends to them are refused
  before anything is delivered.
- Unread messages live in
  `~/.local/state/cross-agent-chat/inbox/<alias-or-session>.jsonl` (mode
  `0600`) and are pruned after seven days.

## Network

The broker listens on the Mac's Tailscale address, TCP port `47071`. Your
Tailscale ACL decides which Macs may reach it. Local broker health is
`127.0.0.1:47072`. See [SECURITY.md](../SECURITY.md).
