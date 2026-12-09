#!/usr/bin/env bash
# Gitea CLI (tea) transparent-auth wrapper.
#
# tea keeps its credentials in $XDG_CONFIG_HOME/tea/config.yml and has no environment variable
# for a token — unlike gh, which the wrapper next door feeds from GH_TOKEN. So this wrapper
# writes the login tea needs on each call, from the SAME credential helper git uses
# (`workspace-agent cred`, i.e. the Console's Connections), and then execs the real binary.
#
# Nothing has to be logged in by hand, the token never appears in argv, and a rotated token
# takes effect on the next call: the file is rewritten only when its content would change, and
# written 0600 because it holds a credential (the same exposure as ~/.git-credentials, which
# git itself keeps in this home).
#
# Host selection, in order:
#   1. $TEA_LOGIN_HOST, when the caller names one.
#   2. The host of the repository in $PWD — `tea pr create` in ~/repos/acme runs against the
#      instance that repo actually lives on.
#   3. The first host of $AF_GIT_EXTRA_HOSTS (the deployment's self-hosted Git instances).
# Only a host the credential helper is allowed to answer for is ever written: asking it for an
# arbitrary host would turn this into a token exfiltration path for anything that ran it.
#
# A host with no stored token leaves the config untouched and runs tea as it is; tea then says
# plainly that there is no login, which is the right error for "Connections has no Gitea".
set -u

REAL="${TEA_REAL:-/usr/local/libexec/tea}"
CONFIG_HOME="${XDG_CONFIG_HOME:-$HOME/.config}"
CONFIG="$CONFIG_HOME/tea/config.yml"

# allowlisted hosts, from the deployment's own list (comma separated)
allowed=""
if [ -n "${AF_GIT_EXTRA_HOSTS:-}" ]; then
  allowed=$(printf '%s' "$AF_GIT_EXTRA_HOSTS" | tr ',' ' ')
fi

host="${TEA_LOGIN_HOST:-}"
if [ -z "$host" ]; then
  remote=$(git config --get remote.origin.url 2>/dev/null || true)
  if [ -n "$remote" ]; then
    # https://user@host/path, ssh://git@host:port/path, or scp-like git@host:path
    host=$(printf '%s' "$remote" |
      sed -E 's#^[a-zA-Z][a-zA-Z0-9+.-]*://([^/@]+@)?([^/:]+).*#\2#; t; s#^[^@/]+@([^:/]+)[:/].*#\1#')
    case "$remote" in
      *://*|*@*:*) : ;;
      *) host="" ;;
    esac
  fi
fi
if [ -z "$host" ]; then
  host=${allowed%% *}
fi

# Never ask the helper for a host it was not configured for.
if [ -n "$host" ] && [ -n "$allowed" ]; then
  case " $allowed " in
    *" $host "*) : ;;
    *) host="" ;;
  esac
fi

if [ -n "$host" ]; then
  cred=$(printf 'protocol=https\nhost=%s\n\n' "$host" | git credential fill 2>/dev/null || true)
  token=$(printf '%s\n' "$cred" | sed -n 's/^password=//p')
  user=$(printf '%s\n' "$cred" | sed -n 's/^username=//p')
  if [ -n "$token" ]; then
    want=$(cat <<YAML
logins:
    - name: $host
      url: https://$host
      token: $token
      default: true
      insecure: false
      version_check: false
YAML
)
    if [ ! -f "$CONFIG" ] || [ "$(cat "$CONFIG" 2>/dev/null)" != "$want" ]; then
      mkdir -p "$CONFIG_HOME/tea" 2>/dev/null || true
      # Written through a 0600 temp file in the same directory, then renamed: tea must never
      # read a half-written config, and the file must never exist world-readable.
      umask 077
      tmp="$CONFIG.tmp.$$"
      if (printf '%s\n' "$want" >"$tmp" && mv -f "$tmp" "$CONFIG") 2>/dev/null; then
        :
      else
        rm -f "$tmp" 2>/dev/null || true
      fi
      [ -n "$user" ] && echo "tea: logged in to $host as $user" >&2
    fi
  fi
fi

exec "$REAL" "$@"
