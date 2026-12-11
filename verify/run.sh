#!/bin/sh
# Check the TLA+ models in verify/tla with TLC, one rule at a time, against verify/expected.txt.
# Usage: verify/run.sh [config ...]   (no argument: every line of expected.txt)
# Each line of expected.txt is: <config> <rule> <holds|breaks>. A config is tla/<config>.cfg; its model is the
# part of the name before the first "-". A rule that breaks prints TLC's trace to verify/out/<config>.<rule>.out.
# Exit 0 when every result is the expected one. Read a trace with the /statechart skill.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/tlc.sh"
mkdir -p "$here/out"
cd "$here/tla"
status=0
only=" ${*:-} "
while read -r config rule want; do
	case $config in "#"* | "") continue ;; esac
	[ "$only" = "  " ] || case $only in *" $config "*) ;; *) continue ;; esac
	model=${config%%-*}
	cfg=$(mktemp "$here/tla/.run-XXXXXX.cfg")
	# The config with this one rule: INVARIANT lines replaced.
	awk -v rule="$rule" '/^INVARIANTS?/ {print "INVARIANT " rule; next} {print}' "$config.cfg" >"$cfg"
	out="$here/out/$config.$rule.out"
	tlc -config "$cfg" "$model.tla" >"$out" 2>&1 || true
	rm -f "$cfg"
	if grep -q "No error has been found" "$out"; then got=holds
	elif grep -q "^Error: Invariant $rule is violated" "$out"; then got=breaks
	else got=error; fi
	if [ "$got" = "$want" ]; then echo "ok   $config $rule $got"; [ "$got" = holds ] && rm -f "$out"
	else echo "FAIL $config $rule: $got, expected $want (see $out)"; status=1; fi
done <"$here/expected.txt"
exit $status
