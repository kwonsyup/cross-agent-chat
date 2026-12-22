#!/bin/sh
set -eu

# Installs the latest release by default. CROSS_AGENT_CHAT_VERSION pins a release;
# CROSS_AGENT_CHAT_SOURCE installs any pip requirement (for example a local checkout).
releases=https://github.com/kwonsyup/cross-agent-chat/releases

fail() {
    printf '%s\n' "$1" >&2
    exit 2
}

# Prerequisite checks run before any mkdir, staging, or download.
[ "$(uname -s)" = "Darwin" ] || fail 'Cross Agent Chat supports macOS only.'
command -v launchctl >/dev/null 2>&1 || fail 'Cross Agent Chat requires launchctl.'
command -v curl >/dev/null 2>&1 || fail 'Cross Agent Chat requires curl.'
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
            claude|codex|devin|agy|grok)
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
    # Piped into sh, the script itself is stdin, so show the plan and ask on the terminal.
    terminal=
    if { : </dev/tty; } 2>/dev/null; then terminal=1; fi
    plan=$(cat <<'EOF'
Cross Agent Chat setup will:
- integrate the installed provider roots (or those named by
  CROSS_AGENT_CHAT_PROVIDERS=claude,codex,devin,agy,grok)
- Claude: accept inbound cross-session messages, add owned session hooks,
  and register the cross-agent-chat MCP server
- Codex: enable hooks and auto-approve only the cross-agent-chat tools
- Register the MCP server and session hooks for Devin, Antigravity and Grok
- write full local configuration backups under
  ~/.cache/cross-agent-chat/backups (backup files may contain secrets)
- install a runtime under ~/.local/share/cross-agent-chat-runtime, repoint the
  cross-agent-chat entrypoint, and restart the launchd broker (runs now and at login)
EOF
)
    answer=
    if [ -z "$terminal" ]; then
        printf '%s\n' "$plan" >&2
    else
        printf '%s\nInstall? [y/N] ' "$plan" >/dev/tty
        read -r answer </dev/tty || answer=
    fi
    case "$answer" in
        y | Y | yes | YES) ;;
        *)
            [ -n "$terminal" ] || fail 'Nothing was changed. To approve, set CROSS_AGENT_CHAT_APPROVE=1.'
            fail 'Nothing was changed.'
            ;;
    esac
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
work_dir=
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
    if [ -n "$work_dir" ]; then
        rm -rf "${work_dir:?}"
    fi
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

work_dir=$(mktemp -d /tmp/cross-agent-chat.XXXXXX)
if [ -n "${CROSS_AGENT_CHAT_SOURCE:-}" ]; then
    source_ref=$CROSS_AGENT_CHAT_SOURCE
else
    version=${CROSS_AGENT_CHAT_VERSION:-}
    if [ -z "$version" ]; then
        latest=$(curl -fsSL -o /dev/null -w '%{url_effective}' "$releases/latest") ||
            fail 'Could not reach GitHub to find the latest release.'
        version=${latest##*/}
    fi
    version=${version#v}
    wheel=cross_agent_chat-$version-py3-none-any.whl
    for file in "$wheel" SHA256SUMS; do
        curl -fsSL -o "$work_dir/$file" "$releases/download/v$version/$file" ||
            fail "Could not download Cross Agent Chat $version."
    done
    expected=$(awk -v name="$wheel" '$2 == name && length($1) == 64 { print $1 }' "$work_dir/SHA256SUMS")
    actual=$(shasum -a 256 "$work_dir/$wheel" | awk '{ print $1 }')
    [ -n "$expected" ] && [ "$expected" = "$actual" ] ||
        fail 'The downloaded release does not match its checksum.'
    source_ref=$work_dir/$wheel
fi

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
    curl -fsSL https://astral.sh/uv/install.sh -o "$work_dir/install-uv.sh"
    UV_UNMANAGED_INSTALL="$work_dir/bin" sh "$work_dir/install-uv.sh"
    uv_command=$work_dir/bin/uv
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
