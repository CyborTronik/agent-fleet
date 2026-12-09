#!/usr/bin/env bash
# Behaviour of workspace/tea-auth-wrapper.sh against a stub `git` (the credential helper) and a
# stub tea that records what it was started with.
#
#   workspace/tea-auth-wrapper-test.sh
#
# Tokens below are fake. What matters: that tea gets a config naming a login for the right host,
# that the token never appears in argv or in the wrapper's output, that the file is 0600, that
# only allowlisted hosts are ever asked for a token, and that a missing token degrades to "tea
# as it is" instead of a half-written config.
set -u

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WRAPPER="$HERE/tea-auth-wrapper.sh"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
mkdir "$T/bin" "$T/home"
FAIL=0
ok() { printf 'ok: %s\n' "$1"; }
bad() { printf 'FAIL: %s\n' "$1"; FAIL=1; }

# `git` stub: answers config (the repo's remote), records the host every credential fill asks
# for, and answers $T/git.out when it exists.
cat >"$T/bin/git" <<'STUB'
#!/bin/sh
set +x
case "$1 $2" in
  "config --get")
    [ -f "$STUB_DIR/remote" ] || exit 1
    cat "$STUB_DIR/remote" ;;
  "credential fill")
    cat >"$STUB_DIR/git.stdin"
    sed -n 's/^host=//p' "$STUB_DIR/git.stdin" >>"$STUB_DIR/asked.hosts"
    [ -f "$STUB_DIR/git.out" ] || exit 1
    cat "$STUB_DIR/git.out" ;;
  *) exit 0 ;;
esac
STUB
cat >"$T/bin/tea-real" <<'STUB'
#!/bin/sh
set +x
cfg="${XDG_CONFIG_HOME:-$HOME/.config}/tea/config.yml"
{ echo "ARGV=$*"; echo "CONFIG_EXISTS=$([ -f "$cfg" ] && echo yes || echo no)"; [ -f "$cfg" ] && cat "$cfg"; } >"$STUB_DIR/tea.seen"
exit 0
STUB
chmod +x "$T/bin/git" "$T/bin/tea-real"

run() { # run <case-dir> [env assignments...]
  local dir="$1"
  shift
  mkdir -p "$dir"
  env -i PATH="$T/bin:$PATH" HOME="$dir/home" XDG_CONFIG_HOME="$dir/home/.config" \
    STUB_DIR="$dir" TEA_REAL="$T/bin/tea-real" "$@" "$WRAPPER" pr list >"$dir/out" 2>"$dir/err"
  echo $? >"$dir/rc"
}

# --- 1. the repo's own host, token stored ------------------------------------------------
C="$T/c1"; mkdir -p "$C"
printf 'https://git.example.com/acme/repo.git\n' >"$C/remote"
printf 'username=bob\npassword=TOK123\n' >"$C/git.out"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
[ "$(cat "$C/rc")" = 0 ] && ok "exit 0 with a stored token" || bad "exit $(cat "$C/rc")"
grep -q "name: git.example.com" "$C/home/.config/tea/config.yml" 2>/dev/null \
  && ok "config names the repository's host" || bad "config does not name the host"
grep -q "token: TOK123" "$C/home/.config/tea/config.yml" 2>/dev/null \
  && ok "config carries the token from the credential helper" || bad "token missing from the config"
[ "$(stat -c '%a' "$C/home/.config/tea/config.yml" 2>/dev/null)" = 600 ] \
  && ok "config is 0600" || bad "config permissions are $(stat -c '%a' "$C/home/.config/tea/config.yml" 2>/dev/null)"
grep -q "TOK123" "$C/out" && bad "the token leaked to the wrapper's stdout" || ok "token absent from stdout"
grep -q "TOK123" "$C/err" && bad "the token leaked to stderr" || ok "token absent from stderr"
grep -q "ARGV=pr list" "$C/tea.seen" \
  && ok "the real binary receives the caller's argv" || bad "argv not forwarded"

# --- 2. a host outside the allowlist is never asked for a token ---------------------------
C="$T/c2"; mkdir -p "$C"
printf 'https://evil.example.org/acme/repo.git\n' >"$C/remote"
printf 'username=bob\npassword=TOK999\n' >"$C/git.out"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
if [ -s "$C/asked.hosts" ]; then
  bad "the helper was asked for a host outside the allowlist: $(tr '\n' ' ' <"$C/asked.hosts")"
else
  ok "no token is requested for a host outside the allowlist"
fi
grep -q "TOK999" "$C/tea.seen" 2>/dev/null && bad "a foreign token reached tea" || ok "no foreign token written"
[ "$(cat "$C/rc")" = 0 ] && ok "tea still runs (and reports its own missing login)" || bad "exit $(cat "$C/rc")"

# --- 3. no stored token: no config, not an empty one -------------------------------------
C="$T/c3"; mkdir -p "$C"
printf 'https://git.example.com/acme/repo.git\n' >"$C/remote"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
[ -f "$C/home/.config/tea/config.yml" ] && bad "a config was written without a token" || ok "no config without a token"
grep -q "CONFIG_EXISTS=no" "$C/tea.seen" 2>/dev/null && ok "tea runs unchanged" || bad "tea did not run"

# --- 4. no repository: falls back to the deployment's allowlist ---------------------------
C="$T/c4"; mkdir -p "$C"
printf 'username=bob\npassword=TOK456\n' >"$C/git.out"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
grep -q "name: git.example.com" "$C/home/.config/tea/config.yml" 2>/dev/null \
  && ok "outside a repo the first allowlisted host is used" || bad "no login outside a repo"
grep -q "TOK456" "$C/tea.seen" && ok "that login carries the token" || bad "token missing outside a repo"

# --- 5. a rewrite only happens when the content changes ----------------------------------
C="$T/c5"; mkdir -p "$C"
printf 'https://git.example.com/acme/repo.git\n' >"$C/remote"
printf 'username=bob\npassword=TOK123\n' >"$C/git.out"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
before=$(stat -c '%Y' "$C/home/.config/tea/config.yml" 2>/dev/null)
sleep 1
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
after=$(stat -c '%Y' "$C/home/.config/tea/config.yml" 2>/dev/null)
[ "$before" = "$after" ] && ok "an unchanged token does not rewrite the file" \
  || bad "the config is rewritten on every call ($before -> $after)"

# --- 6. ssh remotes are understood too ---------------------------------------------------
C="$T/c6"; mkdir -p "$C"
printf 'git@git.example.com:acme/repo.git\n' >"$C/remote"
printf 'username=bob\npassword=TOK777\n' >"$C/git.out"
run "$C" AF_GIT_EXTRA_HOSTS=git.example.com
grep -q "name: git.example.com" "$C/home/.config/tea/config.yml" 2>/dev/null \
  && ok "an scp-style remote yields the same host" || bad "scp-style remote not understood"

if [ "$FAIL" = 0 ]; then
  ok "tea transparent-auth wrapper"
  exit 0
fi
exit 1
