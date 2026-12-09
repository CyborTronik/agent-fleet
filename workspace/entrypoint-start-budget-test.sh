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

# --- 2. the start log is persisted ------------------------------------------------------
grep -q 'AF_START_LOG_DIR=' "$sh" && grep -q 'start.prev.log' "$sh" \
  && ok "start log persisted in the home (start.log + start.prev.log)" \
  || bad "start log not persisted in the home"

# --- 3. preparation cannot hold the bind -----------------------------------------------
# The guarantee: preparation is a CHILD under `timeout`, its environment comes back through a
# file, and the parent execs the Agent whatever happened. Without the child, a step that
# blocks forever is uninterruptible from inside the shell that is blocked in it — which is
# exactly the shape measured on 2026-12-08 (allocation `running`, no Agent bound).
grep -q 'AF_ENTRYPOINT_STAGE' "$sh" \
  && ok "preparation runs as its own stage (AF_ENTRYPOINT_STAGE)" \
  || bad "no preparation stage: a blocking step can still hold the bind"
grep -q 'ep_end=$(( $(date +%s) + EP_BUDGET ))' "$sh" && grep -q 'kill -KILL "$ep_pid"' "$sh" \
  && ok "the parent enforces the deadline itself (does not wait for the child to die)" \
  || bad "deadline is delegated to the child: a step that ignores SIGTERM still holds the bind"
grep -q 'AF_START_PREP_BUDGET_SEC' "$sh" \
  && ok "AF_START_PREP_BUDGET_SEC bounds the whole preparation" \
  || bad "AF_START_PREP_BUDGET_SEC missing"
grep -q '\. "$AF_EP_ENV_FILE"' "$sh" \
  && ok "the Agent inherits the preparation's environment (sourced from the env file)" \
  || bad "the environment the preparation built is not handed to the Agent"

outer_exec=$(grep -n '^  exec "\$@"' "$sh" | head -1 | cut -d: -f1)
prep_end=$(grep -n '^exit 0$' "$sh" | tail -1 | cut -d: -f1)
if [ -n "$outer_exec" ] && [ -n "$prep_end" ] && [ "$outer_exec" -lt "$prep_end" ]; then
  ok "the outer stage execs the Agent (and exits before the preparation body)"
else
  bad "outer exec ($outer_exec) does not precede the preparation body ($prep_end)"
fi
grep -q 'export -p >"$AF_EP_ENV_FILE.tmp"' "$sh" \
  && ok "the environment file is written atomically (a kill cannot leave half of it)" \
  || bad "the environment file is not written atomically"

# --- 4. the budget helper behaves ------------------------------------------------------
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
