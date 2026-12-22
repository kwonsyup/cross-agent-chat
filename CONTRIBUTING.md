# Contributing

Bug reports with a reproduction, regression tests for real failures, and
focused fixes are the most useful contributions.

## Set up and check

Requires macOS and Python 3.11+.

```sh
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'

.venv/bin/pytest -n auto --dist worksteal   # contained suite (CI runs the same checks)
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/mypy --strict src tests
```

The default suite is contained: `tests/conftest.py` redirects `HOME`,
provider roots, sockets and temporary files into fixture paths, and fails a
test that reaches a real `claude`, `codex`, `launchctl`, `lsof` or `tailscale`
binary. Tests marked `live` drive real providers and are skipped by default;
run them with `pytest -m live` on a Mac where you intend that.

Do not run `install.sh` or `cross-agent-chat setup` from a checkout unless you
mean to change that Mac's provider configuration. `doctor` is read-only.

[docs/source-map.md](docs/source-map.md) shows which module owns what.

## Rules a change must keep

- **No replay.** `TRANSPORT_ACCEPTED` and `UNKNOWN_DELIVERY` are never retried
  by the product.
- **Exact recipients.** Ambiguous names, names resolved against an incomplete
  peer list, and handles of a conversation that is not running are refused
  before anything is sent.
- **Bound sender identity.** The sender is established by the provider
  integration (Codex thread metadata, the Claude process, Devin's single-use
  hook capability), never named by the model.
- **Private, atomic state.** Files under the state, cache and runtime roots are
  written atomically with owner-only modes. Intent and receipt records never
  hold message bodies.
- **Owned configuration only.** Setup and uninstall touch only their own
  entries and restore recorded prior values.

## Provider updates

When a provider changes a surface CAC uses (hooks, MCP, Codex app-server
methods, ACP), add or update the contained adapter test first, then note the
verified provider version in [CHANGELOG.md](CHANGELOG.md).

For Codex app-server changes, compare the generated schemas:

```sh
codex app-server generate-json-schema --experimental --out /tmp/codex-schema
```

and run `pytest tests/test_codex_daemon.py`.

## Releasing

1. Set `__version__` in `src/cross_agent_chat/__init__.py` and rename
   `## Unreleased` in `CHANGELOG.md` to `## X.Y.Z - YYYY-MM-DD`.
2. Merge, then push the tag: `git tag -a vX.Y.Z -m "Cross Agent Chat X.Y.Z" && git push origin vX.Y.Z`.

The release workflow builds the wheel and source archive and publishes them
with `SHA256SUMS`. The installer picks up the new release once it is published.

## Reporting issues

Include `cross-agent-chat --version`, the provider and its version, your macOS
version, `doctor --json` output and the affected event IDs with
`cross-agent-chat status` output. Do not attach credentials, message bodies,
provider transcripts or anything from `~/.cache/cross-agent-chat/backups/`.
Report security issues privately (see [SECURITY.md](SECURITY.md)).
