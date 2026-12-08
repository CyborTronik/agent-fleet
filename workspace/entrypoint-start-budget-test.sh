#!/usr/bin/env bash
# Guards the two properties that keep a stalled network from hiding the Agent.
#
# 1. Every network step this script runs BEFORE `exec workspace-agent` carries a wall-clock
#    cap. The boot-install steps have their own budget (AF_BOOT_INSTALL_BUDGET_SEC); the
#    toolchain installs, `claude update` and af-arch-repair's reinstall pass are covered by
#    AF_START_NET_BUDGET_SEC. Unbounded, one of them holds the bind for as long as its own
#    retry clock runs — measured 2026-12-08: the Agent never bound while Nomad called the
#    allocation `running`. A new network call added to this script must come with a choice:
#    a cap, or a comment saying why it needs none.
# 2. The start's output is kept in the home (start.log + start.prev.log) and the stdout fd
#    is restored before the Agent gets it, so the operator can read which step ran long
#    without node access (`docker logs` is not reachable in this deployment).
#
# Static on purpose: the failures it prevents are timing failures no unit test can provoke
# without a real stalled network.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
sh=$here/entrypoint.sh
fail=0
ok() { printf 'ok: %s\n' "$1"; }
bad() { printf 'FAIL: %s\n' "$1"; fail=1; }

# --- 1. every pre-exec network call is capped -------------------------------------------
# Calls that legitimately run without a cap carry the marker "no-cap:" on the line before
# (a command that is local, or whose caller already bounded it with an overall timeout).
net_calls=$(grep -nE '(^|[[:space:]|(=]|\$\()(curl|wget|claude update|af-arch-repair|workspace-agent install-|pip install|npm install|git clone)' "$sh" \
  | grep -v 'no-cap:')
uncapped=""
while IFS= read -r line; do
  [ -n "$line" ] || continue
  num=${line%%:*}
  # Comments and *strings about* a command are not commands (an echo that names one, a
  # comment that explains one); the cap may sit on the same line or up to two lines above.
  body=$(sed -n "${num}p" "$sh" | sed 's/^[[:space:]]*//')
  case "$body" in
    '#'*|'//'*|echo\ *|say\ *) continue ;;
  esac
  window=$(sed -n "$((num > 2 ? num - 2 : 1)),${num}p" "$sh")
  case "$window" in
    *sn_boot*|*bi_boot*|*timeout\ *) : ;;
    *) uncapped+="$line"$'\n' ;;
  esac
done <<< "$net_calls"
if [ -z "$uncapped" ]; then
  ok "every pre-exec network call is bounded (sn_boot/bi_boot/timeout)"
else
  bad "unbounded pre-exec network call(s):
$uncapped"
fi

# --- 2. the start log is persisted and the Agent gets the real stdout -------------------
grep -q 'AF_START_LOG_DIR=' "$sh" && grep -q 'start.prev.log' "$sh" \
  && ok "start log persisted in the home (start.log + start.prev.log)" \
  || bad "start log not persisted in the home"

tail -20 "$sh" | grep -q 'exec >&9 2>&8' \
  && ok "stdout/stderr restored before exec (the tee is not in the Agent's path)" \
  || bad "stdout is not restored before exec: the tee would copy a whole session into the home"

# The restore must come before `exec "$@"`, or it restores nothing.
restore=$(grep -n 'exec >&9 2>&8' "$sh" | head -1 | cut -d: -f1)
last=$(grep -n '^exec "\$@"' "$sh" | tail -1 | cut -d: -f1)
if [ -n "$restore" ] && [ -n "$last" ] && [ "$restore" -lt "$last" ]; then
  ok "restore precedes exec"
else
  bad "restore ($restore) does not precede exec ($last)"
fi

# --- 3. the budget helper behaves ------------------------------------------------------
sn=$(mktemp)
# Slice the helper block out (SN_BUDGET_SEC ... end of sn_boot) and drive it with a tiny budget.
start=$(grep -n '^SN_BUDGET_SEC=' "$sh" | cut -d: -f1)
end=$(grep -n '^sn_boot()' "$sh" | cut -d: -f1)
sed -n "${start},$((end + 6))p" "$sh" > "$sn"
out=$(AF_START_NET_BUDGET_SEC=1 bash -c ". '$sn'; sn_boot sleep 5; echo rc=\$?" 2>&1 | tail -1)
case "$out" in
  rc=124) ok "sn_boot ends a step that outlives the budget (124)" ;;
  *) bad "sn_boot did not cut a slow step (got: $out)" ;;
esac
out=$(AF_START_NET_BUDGET_SEC=0 bash -c ". '$sn'; sn_remaining" 2>&1 | tail -1)
[ "$out" = "86400" ] && ok "AF_START_NET_BUDGET_SEC=0 lifts the cap" \
  || bad "budget 0 should lift the cap (got: $out)"
rm -f "$sn"

[ "$fail" = 0 ] && { ok "entrypoint start-network budget and start log"; exit 0; }
exit 1
