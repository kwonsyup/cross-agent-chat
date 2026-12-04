# Source map

One page to find the code behind each behavior. Runtime code lives in
`src/cross_agent_chat/`; the public entry point is the `cross-agent-chat`
console script (`cli:main`).

## Request path

```text
provider session start/prompt hooks
  → _register / _devin-prompt / _agy-register   (cli.py → runtime.py, agy.py)
  → route, generation and optional alias       (core.py)

chat_peers / chat_send / chat_status    (MCP stdio: mcp_server.py session +
                                        cli.py tool dispatch)
  → sender authentication               (runtime.py, devin.py capability)
  → exact destination resolution        (recipient.py tokens + runtime.py
                                         re-attestation)
  → local courier, inbox or remote broker (runtime.py → core.py / tailnet_broker.py)
  → recipient-local delivery            (claude_runtime.py, codex.py,
                                         native_helper.py, agy.py, devin.py;
                                         Devin: _devin-posttool between tool
                                         calls, _devin-stop, _devin-prompt)

external-call / external-mcp             (cli.py one-shot/stdio entrypoints)
  → owner-enrolled credential            (external.py; separate private state)
  → exact allowed cac2 peer token         (runtime.py shared send path)
  → local courier or remote broker        (runtime.py → tailnet_broker.py)
  ← optional owner-configured HTTPS callback (external_callback.py; custody only)

install/setup/uninstall                 (install.sh → cli.py _install-staged
                                         → install.py transactions)
```

## Modules

| Module | Responsibility |
|---|---|
| `__init__.py` | Runtime `__version__`, kept consistent with package and release metadata. |
| `cli.py` | Argument parsing, public commands (`setup`, `doctor`, `peers`, `status`, `resolve`, `uninstall`), owner-managed `external enroll/configure-scope/configure-callback/rotate/revoke`, one-shot `external-call`, stdio `external-mcp`, hidden provider hook/service entrypoints (`_`-prefixed), and MCP tool dispatch. |
| `mcp_server.py` | The stdio MCP surface itself: bounded frame reading, JSON-RPC batch handling, strict initialize lifecycle, request-ID validation, ping, and `chat_send` argument normalization. |
| `recipient.py` | Versioned opaque recipient endpoint tokens (`cac2.`): minting and strict parsing. A remote token pins session key + route generation to a stable Tailnet node; a local token pins them to the issuing state root. |
| `core.py` | Route identity, durable local alias bindings, atomic per-recipient JSONL inboxes, body-free intent records, locks, and the private per-generation owner image anchor (`owner-<generation>.json`). |
| `external.py` | Owner-enrolled endpoint IDs, credential verifiers, generation, exact recipient scope, generation-fenced scope replacement, revocation/rotation, and private callback references. Revocation removes CAC's callback copy, not the owner's credential/config source files. The context label is not provider attestation; these records live outside the native route registry. |
| `external_callback.py` | Owner-configured bounded HTTPS POST with hostname/TLS checks, no redirects, and content-free outcome. A busy endpoint is an explicit pre-effect refusal; a 2xx is transport custody only, not model receipt, wake, or completion. |
| `runtime.py` | Hook registration, native and owner-enrolled sender authentication, peer discovery, token minting during listing and re-attestation during send, local/external recipients, local couriers (bounded per-connection worker seats; one serialized effect at a time, with admission fenced against shutdown acknowledgement and route rotation), socket framing/transport, Codex native queue plumbing, owner image anchors (built at registration; read by the anchored owner checks), reply-readiness reporting. Largest module; several responsibilities share it. |
| `tailnet.py` | Tailscale IPv4 discovery/validation and port constants (`47071` product, `47072` local health). |
| `tailnet_broker.py` | Owner-local broker: listener, admission, per-request authorization dispatch, refusal lane. |
| `remote.py` / `transport.py` | Strict parsing and serialization of the trusted Tailnet envelope (`remote` parses inbound, `transport` builds outbound). |
| `claude_runtime.py` | Claude Code discovery, constrained helper couriers, the exact argument-supply delivery gate, transient body file, receipt classification. |
| `agy.py` | Antigravity process ownership, registration, PreInvocation inbox delivery, Stop continuation cue, and the managed ACP entry point. |
| `iterm2_bridge.py` | Optional pane registration, foreground and empty-prompt checks, generation fencing, and one wake cue for an unread event in a parked pane. |
| `codex.py` | Codex courier, hook-bound handoff, provider metadata, and experimental queue operations. |
| `codex_daemon.py` | Checks the private socket owner and thread, probes `thread/queue/add` and `turn/steer`, and directs input to the expected original turn. Ambiguous effects remain uncertain. |
| `native_helper.py` | Shared provider hook recipes/defaults and the private, body-free binding between original Codex conversations and managed native helpers. |
| `devin.py` | Devin lifecycle-hook parsing, the filesystem-backed single-use capability store, and the content-free subagent lifecycle record that holds Stop/PostToolUse delivery to root-only boundaries (built-in profiles) or to the next prompt (custom profiles, unobserved launches) while a subagent may run (`atomic_json` + `state_lock`). |
| `devin_acp.py` | `devin-acp` ACP mediator between a host and the native `devin acp` engine it launches: remaps host request ids into one adapter-owned id space, passes engine permission requests through, writes every engine-bound frame from one ordered queue, serializes prompts per session, and while a session is idle acknowledges one message from that exact route's courier and submits it as a native `session/prompt` (host prompts wait for real completion; a host cancel stops the peer turn and answers queued prompts). Also adds/removes only its own local ACP registry entry. The private `devin-acp-host-*` attestation in `devin.py` lets the courier report `devin_acp_hosted` only while that adapter is alive, is the engine's parent, and relays that exact session. |
| `install.py` | Provider selection (`resolve_providers`), selected-root resolution, read-only `SetupPlan`, config payload preparation, whole-file backups, guarded transactions/rollback, LaunchAgent lifecycle, schema-5 install metadata, uninstall/restore. Largest file; most of its size is the ownership/rollback matrix. |

Native eligibility is checked in `runtime.py`: `_native_desktop_client`
recognizes only the two known bundled Codex executable layouts and verifies
the matching Desktop ancestor. `_native_account_binary` selects that exact
owner's client. Queue admission is in `codex.py`; managed helper forwarding
uses the trusted hook recipe in `native_helper.py`. None of these labels
alone proves that an active recipient consumed an envelope.

## Where the boundaries live

- **Sender identity:** `runtime.py` (`authenticate_mcp_sender`), Codex host
  `threadId` `_meta` in `cli.py:mcp`, Devin capability issuance/consumption in
  `devin.py`. External identity is authenticated from an owner-created
  credential in `external.py`; it is not provider- or Bot-attested, and a
  shared credential is one endpoint identity across every client that holds it.
- **External access and scope:** `cli.py` (`external-call`, `external-mcp`,
  and `external` management commands), `external.py` (credential verification,
  exact allowed `cac2.` recipient set, generation changes, revocation). The
  owner changes a scope only with an expected current endpoint generation; a
  changed scope preserves credentials and intents while fencing old handles.
  request-id guard returns prior custody only after the exact target/content
  tuple is verified; if the target is unavailable, it refuses without a new
  effect and directs the caller to `chat_status`, never a new recipient. The
  endpoint file `external-endpoints-v1.json` is separate from `routes.json`,
  so old native readers ignore it; older loaded sessions do not gain the new
  commands. A binary rollback does not itself revoke endpoint credentials.
- **External callback:** `runtime.py:_accept_external` validates the selected
  endpoint/generation and uses `external_callback.py` to POST to its private
  owner-configured HTTPS destination. HTTP 2xx means callback custody only;
  original-context receiving and model consumption require separate evidence.
  Callback bindings publish atomically: `external.py` writes each payload to
  an immutable `external-callback-{id}-{generation}.json` and one record
  commit selects destination and generation together; cleanup only removes a
  copy the committed record provably does not select, and `revoke` commits
  before deleting any binding file.
- **Owner image anchor (update continuity):** `runtime.py`
  `_owner_anchor_document` builds the private per-generation sidecar
  `owner-<generation>.json` in the state root at registration, only when the
  observed image vnode is the resolved executable; `core.py`
  `Registry._publish_owner_anchor` writes it inside the routes lock before the
  route is published. Anchored readers (`_route_owner_current`,
  `_anchored_owner_current`, `_reusable_anchored_route`) validate the bound
  image device/inode and exec generation rather than the executable path;
  `Registry._prune_owner_anchors` drops anchors whose generation no route
  still owns. A route without an anchor keeps the legacy path-based owner
  check, and a malformed, foreign, or non-private anchor fails closed. The
  sidecar lives outside `routes.json` and the Route schema is unchanged, so
  older readers ignore it; continuity is best-effort and applies only to
  routes whose anchor was created.
- **Exact recipient selection:** `recipient.py` mints/parses endpoint tokens;
  `runtime.py` re-attests session key + generation + presenting endpoint at
  send time. Raw pre-upgrade handles, stale generations, ambiguous names, and
  roster-based name selection against an incomplete roster refuse before effect; an exact
  token needs only its own endpoint to answer. Tokens are self-contained.
  Local logical aliases resolve through durable generation bindings in `aliases/`. Codex peers also accept an exact provider title
  and owner-enrolled external endpoints their exact endpoint name, but only
  when the metadata is complete and exactly one matches; incomplete metadata
  or duplicates refuse before any effect.
- **Receiving contract:** send results carry `destination_receiving` —
  route `mode`, `mechanism`, `parked_wake`, `active_turn_input`, and
  `delivery_observation` — describing destination capability, never a
  receipt. Qualified `codex_daemon_input`/`owning_daemon` routes claim parked
  wake and active-turn input. `devin_acp_hosted` routes claim parked wake while
  the exact engine/session attestation is live; active input also needs the
  observed root tool boundary. Stop/prompt-bound modes report `false` for both
  and unqualified mechanisms remain `unknown`. `reply_delivery` stays the sender's own
  return path, derived from the same qualification: generic Claude/helper
  labels leave wake, input, and reply timing unknown for the current host.
  Historical context-specific qualifications do not qualify alpha hosts.
  Status follows the exact original/helper binding; optional remote recipient
  tokens pin one Tailnet node and must match the recorded target generation.
  Inspection reads existing body-free courier state and never authorizes,
  sends, acknowledges, or infers original consumption.
  `TRANSPORT_ACCEPTED` is custody, and
  `chat_peers.sender` identifies the authenticated session by alias and
  exact handle.
- **Durable effects:** `core.py` intent store — event IDs, digests, statuses;
  `resolve_by_owner` is the only owner disposition and never proves delivery
  or makes resending equivalent uncertain work safe. A courier's
  `DeliveryReceiptStore` file under `delivered/` is the transport's own
  receipt for one accepted event and target generation; it is written before
  the accept answer and may settle an undecided intent as `TRANSPORT_ACCEPTED`
  on a later status read (`confirmed_late`). Decided intent rows age out of
  `intents.json` into `intents-archive/YYYY-MM.json` with an `ids.json` index
  so every event id stays uniquely owned and checkable.
- **Owned configuration writes:** `install.py:_payloads` and the transaction
  layer around it; backups in `_backup` under `~/.cache/cross-agent-chat/`.
- **Inbox custody.** `core.py:Inbox` stores unread bodies under
  `inbox/<alias-or-session-key>.jsonl`. Alias registration and hook drain
  share a lock. Handoff removes the body. Event IDs and digests survive for
  deduplication until TTL pruning on inbox access. Native Claude delivery
  uses a transient gate file, and providers may keep their own queue or transcript.
- **Bundled skill.** `skills/cross-agent-chat/SKILL.md` contains peer selection
  and reply guidance. The wheel installs the same file under
  `share/cross-agent-chat/skills/cross-agent-chat/`.

## External-client contract

The local command accepts one JSON object on standard input. Its credential
argument is a file path, not the credential value:

    cross-agent-chat external-call --credential-file "$HOME/.config/cross-agent-chat/external/grok/credential"

For a send, the JSON object is:

    {"name":"chat_send","arguments":{"to":"<exact current peer handle>","message":"Review this change.","request_id":"550e8400-e29b-41d4-a716-446655440000"}}

Use an exact current handle returned by chat_peers or carried as a reply
handle. Each new event needs one stable UUID request_id. Retrying the identical
request can return its recorded custody only while target and content match;
never resend accepted or uncertain work under a new ID. chat_status reads
sender-local custody and does not prove recipient consumption. A reply is a
separate send to the exact reply handle.

Enrollment without --allow-recipient uses owner_peers scope: the endpoint can
address the owner's available peers. Repeating --allow-recipient enrolls an
exact-token allowlist; chat_peers then shows only those recipients and sends
outside it refuse. configure-scope replaces that list, requires the current
endpoint generation and at least one exact handle, and rotates the generation
when the set changes. Old endpoint handles then stop working; peers need fresh
handles. There is no empty scope.

For an HTTPS callback, keep a private JSON source file with exactly these
fields:

    {"url":"<Grok-generated webhook URL>","bearer":"<Grok-generated key>"}

Grok displays the generated webhook key in the owned routine panel; the
routine update API does not return it to the Bot. During owner-authorized
setup, capture the URL and key from that panel directly into the private
file, then pass only its path to external configure-callback. CAC sends the
bearer field as the HTTP Authorization header. Do not place secret values in
model chat, command arguments, or logs. Callback setup
rotates the endpoint generation. The callback POST sends the message, event
and endpoint metadata, and reply handle off the Mac; HTTP 2xx proves receiver
custody only, not model consumption.

Credential rotation also changes generation. external revoke stops future
calls and removes CAC's saved callback copy, but does not recall accepted or
uncertain events or delete the owner's source files. Remove those private
files when no longer needed. External identity remains owner-enrolled: the
same credential shared across Bots is one endpoint identity, not Bot
attestation or per-Bot isolation.

## Tests

| Area | Files |
|---|---|
| Antigravity hooks and MCP setup | `test_agy_runtime.py`, `test_agy_setup.py` |
| Optional iTerm2 adapter | `test_iterm2_bridge.py`, `test_iterm2_setup.py` |
| State/identity/recipient tokens | `test_durable_inbox.py`, `test_core.py`, `test_recipient_binding.py`, `test_recipient_selection.py`, `test_issue9_regressions.py` |
| Owner-enrolled external endpoints (including the optional Grok CLI/MCP path) | `test_external.py` |
| Owner anchor / update continuity | `test_owner_anchor.py` |
| MCP protocol/tools | `test_mcp.py`, `test_mcp_protocol.py`, `test_native_helper_mcp.py` |
| Broker/transport/courier seats | `test_broker_admission.py`, `test_broker_peek.py`, `test_courier_liveness.py`, `test_tailnet.py`, `test_transport.py`, `test_transport_deadlines.py` |
| Providers | `test_claude_remote.py`, `test_claude_runtime.py`, `test_claude_registration_cwd.py`, `test_codex.py`, `test_devin.py`, `test_native_*.py`, `test_sender_preflight_retry.py` |
| Installer | `test_install.py`, `test_install_selection.py` |
| Misc | `conftest.py` (containment boundary), `bench_intent_history.py` |

Fixtures monkeypatch module attributes by name; renaming a module or moving a
function can silently change what a guard intercepts. Check `conftest.py` and
the matching `test_*` imports before reorganizing.

## Local Devin idle receiving

Ordinary Devin conversations consume unread mail at eligible root hook
boundaries. With the optional iTerm2 bridge, a verified parked CLI pane can
receive a wake cue. An ACP host can instead start a managed `devin acp`
conversation through `cross-agent-chat devin-acp`. The adapter checks process
birth, parentage, current membership, and a 45-second attestation lease before
advertising hosted wake. Closing the host ends that managed input path.
