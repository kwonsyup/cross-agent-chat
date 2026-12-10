#!/bin/sh
set -eu

# Installs the latest release by default. CROSS_AGENT_CHAT_VERSION pins a release;
# CROSS_AGENT_CHAT_SOURCE installs any pip requirement (for example a local checkout).
repository=https://github.com/kwonsyup/cross-agent-chat.git

fail() {
    printf '%s\n' "$1" >&2
    exit 2
}

# Prerequisite checks run before any mkdir, staging, or download.
[ "$(uname -s)" = "Darwin" ] || fail 'Cross Agent Chat supports macOS only.'
command -v launchctl >/dev/null 2>&1 || fail 'Cross Agent Chat requires launchctl.'
if [ -z "${CROSS_AGENT_CHAT_SOURCE:-}" ]; then
    command -v git >/dev/null 2>&1 || fail 'Cross Agent Chat requires git.'
fi
if ! command -v uv >/dev/null 2>&1; then
    if ! {
        command -v python3 >/dev/null 2>&1 &&
            python3 -B -c 'import sys; raise SystemExit(sys.version_info < (3, 11))'
    }; then
        command -v curl >/dev/null 2>&1 ||
            fail 'Cross Agent Chat requires uv, python3 >= 3.11, or curl for bootstrap.'
    fi
fi
# shellcheck disable=SC3067 # macOS /bin/sh implements -O; the ownership check is required.
{ [ -n "${HOME:-}" ] && [ "$HOME" != "/" ] && [ -d "$HOME" ] && [ -O "$HOME" ] &&
    [ -w "$HOME" ]; } || fail 'Cross Agent Chat requires a safe owned HOME directory.'

bridge_flag=
case "$#:${1:-}" in
    0:) ;;
    1:--enable-iterm2-bridge|1:--disable-iterm2-bridge) bridge_flag=$1 ;;
    *) fail 'Usage: sh install.sh [--enable-iterm2-bridge | --disable-iterm2-bridge]' ;;
esac

provider_args=
if [ -n "${CROSS_AGENT_CHAT_PROVIDERS:-}" ]; then
    saved_ifs=$IFS
    IFS=,
    for provider in $CROSS_AGENT_CHAT_PROVIDERS; do
        case "$provider" in
            claude|codex|devin|agy)
                provider_args="$provider_args --provider $provider"
                ;;
            *)
                IFS=$saved_ifs
                fail "unsupported CROSS_AGENT_CHAT_PROVIDERS entry: $provider"
                ;;
        esac
    done
    IFS=$saved_ifs
fi

if [ "${CROSS_AGENT_CHAT_APPROVE:-0}" != "1" ]; then
    cat >&2 <<'EOF'
Cross Agent Chat setup will:
- integrate the installed provider roots (or those named by
  CROSS_AGENT_CHAT_PROVIDERS=claude,codex,devin,agy)
- Claude: accept inbound cross-session messages, add owned session hooks,
  and register the cross-agent-chat MCP server
- Codex: enable hooks and auto-approve only the cross-agent-chat tools
- Register the MCP server and session hooks for Devin and Antigravity
- write full local configuration backups under
  ~/.cache/cross-agent-chat/backups (backup files may contain secrets)
- install a runtime under ~/.local/share/cross-agent-chat-runtime, repoint the
  cross-agent-chat entrypoint, and restart the launchd broker (runs now and at login)
To approve, run the same command with CROSS_AGENT_CHAT_APPROVE=1, for example:
  curl -fsSL https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/main/install.sh | CROSS_AGENT_CHAT_APPROVE=1 sh
EOF
    exit 2
fi

if [ -z "${CROSS_AGENT_CHAT_SOURCE:-}" ]; then
    version=${CROSS_AGENT_CHAT_VERSION:-}
    if [ -z "$version" ]; then
        version=$(git ls-remote --tags --refs "$repository" 'v*' |
            sed -n 's|.*refs/tags/v\([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)$|\1|p' |
            sort -t. -k1,1n -k2,2n -k3,3n | tail -n 1)
        [ -n "$version" ] || fail 'Could not find a Cross Agent Chat release.'
    fi
    source_ref=git+$repository@v${version#v}
else
    source_ref=$CROSS_AGENT_CHAT_SOURCE
fi

home_root=$(cd "$HOME" && pwd -P)
mkdir -p "$HOME/.local"
local_root=$(cd "$HOME/.local" && pwd -P)
case "$local_root" in
    "$home_root"/*) ;;
    *)
        printf '%s\n' 'Cross Agent Chat runtime ownership is invalid.' >&2
        exit 2
        ;;
esac
mkdir -p "$HOME/.local/share"
share_root=$(cd "$HOME/.local/share" && pwd -P)
case "$share_root" in
    "$home_root"/*) ;;
    *)
        printf '%s\n' 'Cross Agent Chat runtime ownership is invalid.' >&2
        exit 2
        ;;
esac
product_root=$share_root/cross-agent-chat-runtime
releases_root=$product_root/releases
if [ -L "$product_root" ] || [ -L "$releases_root" ]; then
    printf '%s\n' 'Cross Agent Chat runtime ownership is invalid.' >&2
    exit 2
fi
staged_runtime=
bootstrap_dir=
owner_identity=
cleanup() {
    if [ -n "$staged_runtime" ]; then
        marker=$staged_runtime/.cross-agent-chat-release
        expected="cross-agent-chat-runtime-v1:staged:$$:$owner_identity"
        if [ ! -e "$marker" ] ||
            { [ -f "$marker" ] && [ "$(sed -n '1p' "$marker")" = "$expected" ]; }; then
            rm -rf "${staged_runtime:?}"
        fi
    fi
    rmdir "$releases_root" "$product_root" 2>/dev/null || true
    if [ -n "$bootstrap_dir" ]; then
        rm -rf "${bootstrap_dir:?}"
    fi
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$releases_root"
chmod 700 "$product_root" "$releases_root"
staged_runtime=$(mktemp -d "$releases_root/release-XXXXXX")
owner_identity=$(/bin/ps -ww -p "$$" -o lstart= -o command= | shasum -a 256 | awk '{print $1}')
printf '%s:%s:%s\n' 'cross-agent-chat-runtime-v1:staged' "$$" "$owner_identity" > "$staged_runtime/.cross-agent-chat-release"
chmod 600 "$staged_runtime/.cross-agent-chat-release"

# -B keeps this read-only probe from writing a bytecode cache under HOME; the
# unapproved and rejected paths must not write anything anywhere.
python_is_compatible() {
    command -v python3 >/dev/null 2>&1 && python3 -B -c 'import sys; raise SystemExit(sys.version_info < (3, 11))'
}

if command -v uv >/dev/null 2>&1; then
    uv_command=$(command -v uv)
elif python_is_compatible; then
    uv_command=
else
    bootstrap_dir=$(mktemp -d /tmp/cross-agent-chat-uv.XXXXXX)
    curl -fsSL https://astral.sh/uv/install.sh -o "$bootstrap_dir/install-uv.sh"
    UV_UNMANAGED_INSTALL="$bootstrap_dir/bin" sh "$bootstrap_dir/install-uv.sh"
    uv_command=$bootstrap_dir/bin/uv
fi

if [ -n "$uv_command" ]; then
    "$uv_command" venv --python 3.11 "$staged_runtime" --allow-existing
else
    python3 -m venv "$staged_runtime"
fi
set -- "$source_ref"
if [ "$bridge_flag" = "--enable-iterm2-bridge" ] || {
    [ -z "$bridge_flag" ] && [ -f "$home_root/.local/state/cross-agent-chat/iterm2-bridge.enabled" ] &&
        grep -qx 1 "$home_root/.local/state/cross-agent-chat/iterm2-bridge.enabled"
}; then
    set -- "$@" 'iterm2>=2.9,<3'
fi
if [ -n "$uv_command" ]; then
    "$uv_command" pip install --python "$staged_runtime/bin/python" "$@"
else
    "$staged_runtime/bin/python" -m pip install "$@"
fi

# Reuse an entrypoint only if an earlier install created it (a symlink into
# the runtime); never replace someone else's cross-agent-chat, such as a dev venv.
stable_entrypoint=$home_root/.local/bin/cross-agent-chat
previous_executable=$(command -v cross-agent-chat 2>/dev/null || true)
if [ -n "$previous_executable" ] && [ -L "$previous_executable" ]; then
    case "$(readlink "$previous_executable")" in
        */.local/share/cross-agent-chat-runtime/*)
            previous_parent=$(cd "$(dirname "$previous_executable")" 2>/dev/null && pwd -P || true)
            case "$previous_parent" in
                "$product_root"/*) ;;
                "$home_root"/*) stable_entrypoint=$previous_parent/cross-agent-chat ;;
            esac
            ;;
    esac
fi

"$staged_runtime/bin/python" -c 'import cross_agent_chat'
"$staged_runtime/bin/cross-agent-chat" --version
set -- \
    --staged-runtime "$staged_runtime" \
    --stable-entrypoint "$stable_entrypoint"
if [ -n "$bridge_flag" ]; then
    set -- "$@" "$bridge_flag"
fi
if [ -n "${CROSS_AGENT_CHAT_DEVICE:-}" ]; then
    set -- "$@" --device "$CROSS_AGENT_CHAT_DEVICE"
fi
# Approval was granted through CROSS_AGENT_CHAT_APPROVE=1; provider_args entries
# are already validated against the supported provider list.
# shellcheck disable=SC2086 # provider_args must word-split into separate flags.
"$staged_runtime/bin/cross-agent-chat" _install-staged "$@" --yes $provider_args

published_executable=$(command -v cross-agent-chat 2>/dev/null || true)
if [ "$published_executable" != "$stable_entrypoint" ]; then
    printf '%s\n' \
        "Cross Agent Chat installed at $stable_entrypoint, but your shell resolves ${published_executable:-no cross-agent-chat command}." \
        "Run \"$stable_entrypoint\" doctor --json to check this installation." \
        "If you want a bare cross-agent-chat command to resolve, put $(dirname "$stable_entrypoint") before older Cross Agent Chat locations on PATH." >&2
fi

staged_runtime=
