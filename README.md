# Cross Agent Chat

Let your existing Claude Code, Codex, Antigravity (`agy`), and local Devin
sessions work together on one Mac or across Macs. Ask another session for a review or an investigation, and get the
answer back where you asked. No new account, no manual peer lists; keep your
current projects and provider logins.

## Install

Use a Mac where a supported coding tool is already installed and working —
its existing account is reused, and signing in again is not a normal
installation step. Git is required; an existing Python 3.11+ or `uv` is
reused, otherwise the installer bootstraps a runtime. Cross-Mac use needs
Tailscale already connecting the Macs and permitting the traffic — discovery
reads its existing status and never brings it up. Same-Mac use needs none.

The command below approves integration edits to the Claude Code, Codex, Antigravity,
and local Devin configuration roots that already exist on this Mac, a local
background broker, and private configuration backups. It does not migrate
credentials or touch your provider logins; its private local backups are
whole-file copies of the edited configuration files and can contain any
secrets those files hold (see [setup and data handling](SECURITY.md)).
Adding `CROSS_AGENT_CHAT_PROVIDERS=claude,codex` to the install command
limits the set.

The v0.6.0 installer below is a prerelease pending signed-in iTerm2 acceptance.

```sh
curl -fsSL https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/v0.6.0/install.sh | CROSS_AGENT_CHAT_APPROVE=1 sh
```

Running the same command without `CROSS_AGENT_CHAT_APPROVE=1` only prints the
planned effects and exits, so you can preview it first.

This builds the released `v0.6.0` tag and installs the command at
`~/.local/bin/cross-agent-chat` by default (an existing owner-local Cross
Agent Chat entrypoint is reused instead) — if a bare `cross-agent-chat` is
not found in your shell, use the full path the installer reports. Run it on
each participating Mac.

After upgrading, finish the current turn and never kill productive work for
adoption. Claude: relaunch, then use `--resume` to restore the conversation;
this starts a new process and reloads MCP configuration. Codex: `resume`
restores the thread, but an already-running app-server may retain its loaded
MCP runtime; a fresh provider/app-server process or explicit MCP reload is the
reliable boundary. Devin resume behavior is unproven: it may restore the
conversation, but verify CAC tools with a version or discovery check and do
not treat resume as a fresh process.

**Codex:** newly installed hooks may need a one-time review in the selected
profile through its normal hook-review flow (the CLI documents `/hooks`).
That review permits the hooks to run — not a login, and separate from
MCP-tool approval. Hooks changed by an upgrade may need review again; Desktop
builds vary, so use each build's supported path rather than bypassing trust.

An agent can do the installation after your approval:

> Install Cross Agent Chat (github.com/kwonsyup/cross-agent-chat) with its
> documented installer for the coding tools I already use on this Mac. Keep
> my current accounts and preserve my unrelated settings. Tell me only any
> remaining provider
> approval and which next session will load it; do not restart my active
> work.

## Use it normally

In a conversation with Cross Agent Chat loaded, ask your agent:

> Ask the Claude Code session on my Mac mini to review this change, send it
> the relevant diff or an accessible revision, and bring its findings back
> here.

The requester finds the recipient, sends the request, and continues any
independent work. The recipient works with its own tools and account, then
replies to the original conversation according to the requester's receiving
mode — no manual relaying. Messages carry peer requests, never owner
instructions, and nothing synchronizes files or widens permissions. Start a
short-lived session with `CROSS_AGENT_CHAT_PRESENCE=off` to keep it off the
peer list.

## Receiving messages

Run `cross-agent-chat doctor --json` after setup. Open the provider sessions,
then use `cross-agent-chat peers --json` to discover the available recipients.
The [cross-agent-chat skill](skills/cross-agent-chat/SKILL.md) covers peer
selection, requests, replies, and acknowledgement loops. Wheels also install
the skill under `share/cross-agent-chat/skills/cross-agent-chat/` in the
Python installation prefix.

| Provider | Delivery path |
| --- | --- |
| Claude Code | Native cross-session delivery and hook-based inbox delivery. A child with a verifiable addressable parent can send through the parent and receive replies there. |
| Codex CLI | CAC verifies the owning daemon, profile, thread, and working directory, then probes its socket for `turn/steer` and `thread/queue/add`. An eligible interactive session can use its hooks and inbox when the daemon path is unavailable. |
| Codex Desktop | The managed helper uses the provider default model. To select a model, set `helper_model` in the `[codex]` table of `~/.config/cross-agent-chat/config.toml`, then run setup again to refresh the hook. |
| Antigravity CLI | Setup makes the three CAC tools eager in the stdio MCP configuration and registers lifecycle hooks. SessionStart and PreInvocation can inject unread mail as user input. PostToolUse refreshes registration. A fully idle Stop can request a continuation for unread mail. An ACP host can launch `cross-agent-chat agy-acp` to start a managed conversation. |
| Devin | The ordinary CLI consumes mail at eligible root tool boundaries, Stop, or the next prompt. The ACP agent can submit a prompt to a managed idle conversation. |

### Keep a local address across restarts

Set a distinct `CAC_ALIAS` on each provider process that should have a durable
address. For example, launch `CAC_ALIAS=example-peer agy` and use the same
alias when restarting that conversation under a different account. A known
local alias can accept mail between processes. A fresh registration binds it
to the new generation. A `cac2.` handle stays bound to its original generation.

Source builds reporting `0.6.1rc1` include the shared-daemon binding command.
The launcher can bind its remote Codex TUI with
`cross-agent-chat codex-bind --thread-id UUID --client-pid PID` after matching
that client’s successful `thread/start`, `thread/resume`, or root `thread/fork` response.
Run the command and the native `codex --remote unix:///…` TUI as children of
the same launcher with the intended `CAC_ALIAS` and `CODEX_HOME`. Serialize
switches in request order and use only the selected thread's response. Before
forwarding that response or invoking CAC, atomically replace `cac-selection`
beside the launcher's Unix socket with the selected UUID and one newline.
Use a private per-client directory (0700) and selection file (0600). Remove
the selection if the current thread becomes uncertain. CAC reads the socket
path from the native client's argv and checks the selection before input. The
JSON receipt includes its exact handle and generation. Closing the TUI takes
the alias offline even when the shared daemon continues running. Finish or
close bound clients before running an older CAC version against the same state.

The local inbox stores unread envelopes under
`~/.local/state/cross-agent-chat/inbox/<alias-or-session-key>.jsonl`.
A successful hook handoff removes the body and retains the event ID for
deduplication. Access to the inbox prunes entries older than seven days.
`TRANSPORT_ACCEPTED` records custody. A reply or a check in the original
conversation shows what happened after handoff.

### Optional iTerm2 pane wake

Enable the Python API in iTerm2 settings. With the tagged installer, pass
`--enable-iterm2-bridge` to install the optional iTerm2 package and enable the
bridge in one step.

```sh
curl -fsSL https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/v0.6.0/install.sh | CROSS_AGENT_CHAT_APPROVE=1 sh -s -- --enable-iterm2-bridge
```

For a Python installation with the `iterm2` extra, use
`cross-agent-chat setup --enable-iterm2-bridge`. To switch it off, use
`cross-agent-chat setup --disable-iterm2-bridge`. Eligible local peers can
show the captured pane title and iTerm2 session ID. When unread mail has no
native wake path, the bridge checks the exact pane, current provider process,
foreground job, parked hook state, and empty provider prompt before submitting
the fixed cue `Check cross-agent-chat inbox`. If a check fails, the message
stays in the inbox for a later eligible hook.

Live hardware acceptance for the 0.6.0 three-pane workflow, account restart,
and cross-Mac delivery is pending.

### Devin idle receiving through Devin Desktop

A Devin conversation can receive peer requests while idle when Devin Desktop
starts it through Cross Agent Chat's ACP agent entry, which launches the
normal `devin acp` with your existing Devin login, models, permissions, and
hooks:

```bash
cross-agent-chat devin-acp-registry add   # adds only its own entry to ~/.windsurf/acp/registry.json
```

Then in Devin Desktop open **Devin User Settings → Agents**, enable
**Devin + Cross Agent Chat**, run **Reload ACP Connections** (restart Desktop
if the agent does not appear), and start a new conversation with that agent.
It joins the peer list after its first prompt, and peers see its mode as
`devin_acp_hosted`. Peer tasks appear in the conversation as messages framed
as untrusted peer input; tool permissions are asked exactly as for your own
prompts. Closing the conversation's Desktop window or quitting Desktop ends
that receiving path. The local inbox holds unread envelopes through
a restart. Use the event ID to inspect custody when the host stops during a
handoff.
`cross-agent-chat devin-acp-registry remove` removes only that entry.

Hosted receiving uses a private attestation renewed every 10 seconds for the
current open sessions. If renewal and removal both fail, its 45-second lease
expires and peers stop claiming hosted wake. Shutdown drains admitted frames,
then bounds termination and kill/reap waits; it confirms writer exit before
closing engine input. The configured teardown wait budget is about 29 seconds;
accepted or uncertain effects remain non-replayable after shutdown.

`destination_receiving` in a send result describes the destination's observed
route mode and mechanism — which of these capabilities apply — never a
receipt. `reply_delivery` describes the sender's own return path, and
`TRANSPORT_ACCEPTED` proves custody, not model consumption.
After requesting peer work, continue independent work within your task;
finish when none remains instead of holding a turn open to wait.

## Optional external clients

Owner-enrolled endpoints can expose CAC to a local-shell routine such as
Grokbot or to a stdio MCP client. Each client acts with its enrolled
credential and recipient scope. An optional HTTPS callback can deliver work
to an owner-managed endpoint.

Keep the optional setup in ~/.config/cross-agent-chat/external/grok/.
Store the CAC credential in credential and Grok's callback URL/key in
callback.json; keep both owner-private. Grok generates the webhook key in the
owned routine panel. Its routine update API does not return that key to the
Bot. During authorized setup, capture the key from the panel directly into
callback.json, then pass only the file path to configure-callback. Do not put
credential values in model chat, command arguments, or logs.

Enroll the endpoint and configure its callback with the existing CLI.
Connect the Grok local-shell routine to external-call, or configure a stdio
MCP client with external-mcp; pass the CAC credential file path, never its
value. The external MCP exposes chat_peers, chat_send, and chat_status.
Scope, request, callback, and revocation details are in the
[external-client contract](docs/source-map.md#external-client-contract).
The Mac's CAC broker must be reachable when Grok sends work.

```sh
GROK_DIR="$HOME/.config/cross-agent-chat/external/grok"
CAC="$HOME/.local/bin/cross-agent-chat"

# Enroll: writes a new mode-0600 credential file (it refuses to overwrite an
# existing path) and prints a JSON result containing the endpoint_id.
# --device is this Mac's CAC device name; it becomes part of the endpoint
# alias.
ENROLL=$("$CAC" external enroll --device thismac --name grok \
  --context "owner Grokbot routine" --credential-file "$GROK_DIR/credential")
ENDPOINT_ID=$(printf '%s' "$ENROLL" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["endpoint_id"])')

# Create the private callback source (exactly {"url","bearer"}) without
# placing the Grok-issued values on a command line or in logs; paste the
# webhook URL, then the key, at the hidden prompts. The file is created
# mode-0600 and is never overwritten.
mkdir -p "$GROK_DIR" && chmod 700 "$GROK_DIR"
python3 - "$GROK_DIR/callback.json" <<'PY'
import getpass, json, os, sys
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as stream:
    json.dump(
        {"url": getpass.getpass("callback URL: "),
         "bearer": getpass.getpass("callback key: ")},
        stream,
    )
PY

# Bind the callback from that private JSON file; this rotates the endpoint
# generation, so use the ENDPOINT_ID printed by enroll (or rotate).
"$CAC" external configure-callback "$ENDPOINT_ID" \
  --config-file "$GROK_DIR/callback.json"

# One-shot local-shell client: one JSON request object on standard input.
"$CAC" external-call --credential-file "$GROK_DIR/credential" <<'JSON'
{"name":"chat_peers","arguments":{}}
JSON

# Each callback POST carries the envelope's reply handle. The owner routine
# reads the incoming envelope, does the work, and answers with a separate
# send to that exact reply handle and a fresh request_id per event:
"$CAC" external-call --credential-file "$GROK_DIR/credential" <<'JSON'
{"name":"chat_send","arguments":{"to":"<reply handle from the received envelope>","message":"<the routine's answer>","request_id":"<fresh UUID>"}}
JSON

# Or serve a stdio MCP client with the same credential file path:
"$CAC" external-mcp --credential-file "$GROK_DIR/credential"
```

<details>
<summary>Custom profiles and installing with an agent</summary>

Setup uses the current `CLAUDE_CONFIG_DIR` and `CODEX_HOME` when set,
otherwise their normal defaults; local Devin uses its own local root:

```sh
CODEX_HOME="$HOME/.codex-work" CLAUDE_CONFIG_DIR="$HOME/.claude-work" \
  "$HOME/.local/bin/cross-agent-chat" setup --yes
```

Use the actual command path printed by installation if it differs. To select
providers explicitly, name the complete intended set — including providers
this installation already recorded, which cannot be dropped:

```sh
"$HOME/.local/bin/cross-agent-chat" setup --provider claude --provider codex
```

An installation agent should reuse your existing provider contexts, describe
the owned changes, use the canonical installer, verify with `doctor --json`
at the installed command path, and report only the remaining approval or
activation step
— never copying credentials, creating an account, writing hook-trust hashes,
disabling approvals, scanning unrelated profiles, or enabling experimental
modes to make a check green. A missing peer or timeout alone is not evidence
that a login is required.

</details>

<details>
<summary>Tools, delivery results, and recovery</summary>

Sessions load three tools: `chat_peers` finds recipients, `chat_send` sends
one message, `chat_status` reads sender-local custody. Plain language works
instead of invoking them. `chat_peers` accepts an optional `query` that
narrows the same listing by case-insensitive substring on alias and title —
a malformed value is refused before any probing — and its `sender` entry
identifies your authenticated session by alias and exact handle. `chat_send`
also resolves one peer's exact full alias or, for a Codex peer, its exact
provider title — or, for an owner-enrolled external endpoint, its exact
endpoint name — refusing when it matches zero or several, or when the
metadata is incomplete and cannot establish uniqueness. Peer rows may
show a descriptive title; a Devin row's is a stable opaque session label, not
a provider title or selector. A fresh exact handle is bound to one current
endpoint; alias and title selection must establish uniqueness.

A filtered peer query reports `title_metadata` completeness for the discovered
Codex and enrolled endpoint rows. Zero matches with incomplete metadata does
not establish that an original is absent. Use its exact known handle or full
alias; title and project text remain display hints. A message may include an
advisory peer title after the retained v2 header and an explicit `chat_send`
reply action. The provider may still display its own courier reminder; use
the CAC Reply route rather than the visible helper address.

`chat_peers` also reports `local_discovery` as
`complete` or `incomplete`. A missed health probe preserves healthy rows but
cannot establish a unique alias or title. The agent can use a fresh exact
handle from its own `chat_peers` result or the received Reply route; an
unavailable or stale endpoint still refuses.
Remote name selection also requires each node's negotiated coverage. A legacy
node's rows remain useful, but missing coverage cannot establish uniqueness;
use the available exact handle. Requested external endpoints are part of that
coverage. A new broker refuses an unnegotiated partial roster rather than
letting an old reader infer uniqueness.

`chat_send` reports `TRANSPORT_ACCEPTED` (custody, not a read receipt — do
not re-send), a pre-delivery refusal (nothing was handed over; correcting
that refused attempt is safe only if no earlier attempt of the same work was
accepted or uncertain), or `UNKNOWN_DELIVERY` (check the recipient directly;
do not re-send). Only an explicit decided no-effect refusal proves a refused
send delivered nothing — any other error can carry an uncertain effect, and
a new event id, recipient, or provider does not make equivalent uncertain
work safe to resend. Its `reply_delivery` — `while_idle`, `next_turn`, or
`unknown` — says how an answer can return, not whether the recipient is busy
or has received the task.

```sh
"$HOME/.local/bin/cross-agent-chat" doctor --json
"$HOME/.local/bin/cross-agent-chat" peers --json
"$HOME/.local/bin/cross-agent-chat" status EVENT_ID
# For a remote event, supply its exact matching receiver handle:
"$HOME/.local/bin/cross-agent-chat" status EVENT_ID --recipient "$RECEIVER_HANDLE"
"$HOME/.local/bin/cross-agent-chat" resolve EVENT_ID
```

`doctor` reports what it can check about setup and the broker — not whether a
model read a task. Its `codex_native_queue` value is the configured
experimental setting, not an observed receiving mode; `peers` shows each
session's actual mode and current blocker. `status` is read-only and
body-free: it reads the exact original courier or that original's bound Native
helper. It says whether the event is still pending at the receiver (with
count and oldest age), was handed to the observed provider boundary, or is
unknown. A helper handoff is not helper-to-original delivery; handed off never
means read. For a remote receiver, `chat_status` accepts an optional `recipient`
handle (CLI: `--recipient`) whose session and generation must match the event.
CAC checks only that handle's authenticated Tailnet node; it never fans out or
replays. Without a matching remote handle, check the intended original through its
normal provider transcript or next natural turn. Incoming remote events have
no sender-local intent record on the receiving Mac, so its owner `status`
command may report unavailable; that does not prove non-delivery.

A qualified `no_courier_queue` answer leaves
`UNKNOWN_DELIVERY` unknown and does not establish helper-to-original
forwarding. Check the intended original through its normal provider transcript
or next natural turn; do not replay the event.

Old couriers, unavailable helpers, and forgotten observations stay unknown. A missing peer warrants one read-only relist, not a
replay; persistent absence may need the provider's normal registration event
(resume the Claude conversation, or prompt the original Devin workspace), not
idle supervision. `resolve` records an owner's disposition of an undecided
event — it does not cancel work or make resending equivalent uncertain work
safe. For inbox retention and provider data handling, see
[SECURITY.md](SECURITY.md).

`chat_peers` reports a Codex `consumer_kind` of `interactive`,
`exec`, or `unknown`. Detached Codex exec sessions refuse `chat_send` before
provider effect, and their Stop hooks never inject peer content. Stop-bound
injection runs only after affirmative interactive classification; unknown
metadata is deferred and remains pending. Queued events for a known exec
session are settled as `PRE_EFFECT_REJECTED` when the body was never handed to
the provider, or `UNKNOWN_DELIVERY` when handoff cannot be ruled out. Hook delivery can wait until the next eligible turn or prompt. The optional
iTerm2 bridge can cue a verified parked CLI pane.

</details>

<details>
<summary>What setup changes</summary>

Setup writes a full backup of each managed file under
`~/.cache/cross-agent-chat/backups/` before changing:

- **Claude** (`~/.claude` or `$CLAUDE_CONFIG_DIR`), **Codex** (`~/.codex` or
  `$CODEX_HOME`), **Antigravity** (active config under `~/.gemini`), and
  **Devin** (`~/.config/devin` when present) receive owned
  session/lifecycle hooks and the Cross Agent Chat MCP server in each;
  Claude also accepts inbound cross-session messages, Codex enables its
  hooks feature and the server's approval setting.
- An owner-local launchd broker under `~/Library/LaunchAgents/`.

Cross-Mac sessions connect over Tailscale: the broker listens on the Mac's
Tailnet address, TCP port `47071`, and your Tailscale ACL decides which Macs
may reach it; local broker health is `127.0.0.1:47072`.
`setup --enable-experimental-codex-native-queue` and
`--disable-experimental-codex-native-queue` enable or disable the experimental
queue for new sessions in the current Codex profile. Queue acceptance does
not establish idle wake or active-turn input; inspect the session's reported
mode and the receiving paths above.

</details>

<details>
<summary>Updating or removing Cross Agent Chat</summary>

Use the installer for a new release, then activate in new or relaunched
sessions when convenient. Releases before v0.4.0 minted a different
reply-handle format — crossing that boundary needs fresh sessions on every
Mac (not a claim every patch breaks compatibility), and moving to a
pre-v0.4.0 release means uninstalling with the current version first.

`cross-agent-chat uninstall` removes owned integrations and restores recorded
prior settings; delivery records remain for owner inspection, and
`~/.config/cross-agent-chat` must stay intact because uninstall relies on its
records.

Sessions started before 0.4.4 can lose Cross Agent Chat when an npm-installed
Claude Code updates in place while running; recovery is resuming the
restarted conversation, and continuity applies only to sessions started
after 0.4.4 was installed. See
[issue #39](https://github.com/kwonsyup/cross-agent-chat/issues/39).

</details>

For code and contribution details: [source map](docs/source-map.md),
[contributing](CONTRIBUTING.md), [release history](CHANGELOG.md). Licensed
under Apache-2.0.
