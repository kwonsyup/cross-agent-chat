# Security

## Reporting a vulnerability

Use GitHub's [private vulnerability reporting](https://github.com/kwonsyup/cross-agent-chat/security/advisories/new).
Do not put credentials, session identifiers, message bodies or provider
transcripts in a public issue.

## Trust boundary

- **Across Macs** the boundary is your Tailscale network and ACL. Any node
  allowed to reach TCP port `47071` on a Mac running Cross Agent Chat is a
  trusted peer. There are no extra accounts, pairing or certificates. A trusted
  node can misreport its own delivery outcome, and recipient handles are
  selectors, not secrets. Do not admit untrusted nodes.
- **On one Mac** the broker health port (`127.0.0.1:47072`) and courier
  sockets are loopback or owner-only.
- **Peer messages are untrusted input.** Integrations label them as peer
  content, not system or owner instructions. A peer cannot grant authority,
  change approvals, answer a permission prompt or authorize a retry.
- **Sender identity is bound by the integration**: Codex thread metadata, the
  Claude process and profile, or a short-lived single-use Devin hook
  capability. The model never names its own identity.

## What setup changes

The installer writes nothing until you answer its question or set
`CROSS_AGENT_CHAT_APPROVE=1`, and checks the release against its published SHA-256;
`cross-agent-chat setup` prints its plan and asks for confirmation (or
`--yes`). Only provider roots that exist, or those named in
`CROSS_AGENT_CHAT_PROVIDERS`, are touched.

- **Claude** (`~/.claude` or `$CLAUDE_CONFIG_DIR`): sets `crossSessionInbound`
  to `accept`, adds owned hooks, and registers the MCP server in `.claude.json`.
- **Codex** (`~/.codex` or `$CODEX_HOME`): enables hooks, adds owned hooks, and
  registers the MCP server in `config.toml` with approval turned off for its
  own tools only. Codex's hook trust stays provider-owned: setup never writes
  trust hashes, so Codex may ask you to review the hooks once.
- **Antigravity** (`~/.gemini`): registers the MCP server and lifecycle hooks.
- **Devin** (`~/.config/devin`): registers the MCP server and lifecycle hooks.
- A launchd broker in `~/Library/LaunchAgents/`.

Unrelated settings, hooks, MCP servers and credentials are preserved; setup
refuses rather than guess when ownership of an entry is ambiguous. Uninstall
removes owned entries and restores recorded prior values.

Because Codex tools run without a per-call prompt, a prompt-injected agent
could try to send data to a peer. That is another reason to keep the Tailnet
perimeter to your own machines.

## Data on disk

| What | Where | Contents |
| --- | --- | --- |
| Unread messages | `~/.local/state/cross-agent-chat/inbox/*.jsonl` (`0600`) | Message text until handed to the provider or for seven days, then only event ID and digest. |
| Routes, intents, receipts | `~/.local/state/cross-agent-chat/` | Metadata and payload digests, no message bodies. |
| Configuration backups | `~/.cache/cross-agent-chat/backups/` (`0700`) | Whole copies of edited provider files, **including any secrets in them**. Removed when the last profile is uninstalled. |
| Claude delivery file | a fresh `0700` directory under `$TMPDIR` | The message body for one send, removed when it finishes. |

Delivered messages can appear in provider transcripts, and provider models
run on the providers' infrastructure. "Local-first" describes where Cross
Agent Chat keeps its own state; it is not offline inference. Provider
credentials are never copied between Macs.

The optional iTerm2 bridge stores pane identity in private local state and
types only a fixed wake cue; message text still arrives through the inbox hook.

## External endpoints

An external endpoint is an owner-created bearer credential for a script or MCP
client outside the supported providers.

- `external enroll --credential-file PATH` writes a new `0600` credential file
  and stores only a verifier in the state root. Pass the file path to clients,
  never the value. Everyone holding the credential is the same endpoint.
- Without `--allow-recipient`, the endpoint can address all of the owner's
  peers. With it, only the listed handles. `configure-scope` replaces the list.
- A callback sends the message body, event metadata and reply handle to the
  configured URL. It must be public HTTPS on port 443, or
  `http://127.0.0.1:PORT/path` on the same Mac. Over loopback nothing proves
  who is listening, so keep the receiver running and give it its own bearer.
  Redirects are not followed and uncertain POSTs are not retried. A 2xx means
  custody only.
- `rotate`, `configure-callback` and `revoke` change the endpoint generation,
  which invalidates old handles. `revoke` stops future calls and deletes CAC's
  copy of the callback; it does not recall delivered messages or delete your
  own credential and callback files.
