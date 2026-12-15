#!/usr/bin/env bash
# Stalled-I/O fixture baseline: defaults, local health off and three timeout
# retunes. The arms, cells, metrics and decision rules are declared in
# README.md.
#
# Usage: run.sh [--retain] NEW_DIRECTORY [CELL ...]
# Run from a checkout containing this record. With no cells named, the whole
# grid runs in its declared order. A cell already listed in cells.tsv must
# reproduce its row exactly; rows produced are written to NEW_DIRECTORY/cells.tsv.
#
# --retain is the original campaign: each attempt is packed into evidence/,
# inventoried in evidence.tsv and its raw directory removed. Once evidence.tsv
# exists, --retain continues only with named cells never attempted before. It
# stops launching, and lists what it did not launch in unlaunched.tsv, once
# packed evidence passes 4 GiB or campaign time passes 6 hours. No retries.
set -euo pipefail

retain=0
if [ "${1-}" = --retain ]; then
	retain=1
	shift
fi
record=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$record/../.." && pwd)
die() { echo "run.sh: $*" >&2; exit 1; }
[ $# -ge 1 ] || die "usage: run.sh [--retain] NEW_DIRECTORY [CELL ...]"
mkdir "$1" || die "output must be a new directory"
out=$(cd "$1" && pwd)
shift
want=" $* "
base=$(cat "$record/base")
commit=$(bash "$record/../revision.sh" "$base")
read -r toolchain platform <"$record/toolchain"
export GOTOOLCHAIN=$toolchain
[ "$(go env GOOS)/$(go env GOARCH)" = "$platform" ] || die "replay is pinned to $platform"
git -C "$repo" merge-base --is-ancestor "$commit" HEAD || die "base $base is not an ancestor of HEAD"

mkdir "$out/src" "$out/bin" "$out/cells"
git -C "$repo" archive "$commit" | tar -x -C "$out/src"
(cd "$out/src" && go build -buildvcs=false -o "$out/bin/base" ./cmd/lightpool-experiment)
# The trace reader is part of this record, built from the checkout running it.
(cd "$record/tracestats" && go build -buildvcs=false -o "$out/bin/tracestats" .)

# The declared grid, in launch order: the deciding block (defaults and local
# health off on the four stall cases and the control), then the three
# retunes on the same cases, then crash latency for every arm.
stall_cases="stall-600ms stall-2400ms stall-interval-600ms stall-interval-2400ms stall-healthy"
cells=()
for a in base am1; do
	for c in $stall_cases; do
		for r in $(seq 1 10); do cells+=("$a $c $r"); done
	done
done
for a in pt900 pi2s sm5; do
	for c in $stall_cases; do
		for r in $(seq 1 10); do cells+=("$a $c $r"); done
	done
done
for a in base am1 pt900 pi2s sm5; do
	for r in $(seq 1 10); do cells+=("$a crash $r"); done
done

header='cell\tarm\tcase\treplicate\tidentity\texitCode\tstatus\tspecSHA256\tscenarioSHA256\ttraceSHA256\tsummarySHA256'
header+='\timpairedHealthyEpisodes\thealthyHealthyEpisodes\timpairedSubjectEpisodes'
header+='\tfpDead\tfpMinusDead\tfpSuspectNS\tfpDeadNS\tfpMinusSuspectNS\tfpMinusDeadNS'
header+='\timpairedProbeTimeouts\thealthyProbeTimeouts\timpairedMaxHealth\thealthyMaxHealth'
header+='\timpairedHealthyStarts\thealthyHealthyStarts\tchunkOrder'
header+='\tcrashSubjects\tcrashMaxNS\tcrashP50NS\tcrashCompleted\tcrashEligible\tcrashFullStatus'
header+='\tdatagramCount\tdatagramBytes\tstreamBytes\n'
printf "$header" >"$out/cells.tsv"
if ((retain)); then
	if [ -e "$record/evidence.tsv" ]; then
		# Continuing an interrupted campaign launches only named cells that
		# have never been attempted; an attempted cell is never retried.
		[ "$want" != "  " ] || die "evidence.tsv exists; name the never-attempted cells to continue"
		for cell in $want; do
			! awk -F '\t' -v c="$cell" '$1 == c { found = 1 } END { exit !found }' "$record/evidence.tsv" || die "$cell was already attempted"
		done
	else
		mkdir -p "$record/evidence"
		printf 'attempt\tdirectory\tprovenance\texitCode\tstatus\trawBytes\tstoredBytes\n' >"$record/evidence.tsv"
	fi
	printf 'cell\treason\n' >"$out/unlaunched.tsv"
fi
started=$(date +%s)
stored_total=0
if ((retain)); then
	stored_total=$(awk -F '\t' 'NR > 1 && $7 != "-" { n += $7 } END { printf "%.0f", n }' "$record/evidence.tsv")
fi
failed=0
for spec in "${cells[@]}"; do
	read -r arm name replicate <<<"$spec"
	cell="$arm-$name-r$replicate"
	[ "$want" = "  " ] || [[ $want == *" $cell "* ]] || continue
	if ((retain)); then
		reason=
		((stored_total < 4 * 1024 * 1024 * 1024)) || reason=evidence-cap
		(($(date +%s) - started < 6 * 3600)) || reason=time-cap
		if [ -n "$reason" ]; then
			printf '%s\t%s\n' "$cell" "$reason" >>"$out/unlaunched.tsv"
			continue
		fi
	fi
	dir="$out/cells/$cell"
	flags=()
	[ "$arm" = base ] || flags=(-protocol "$record/overlays/$arm.json")
	exit_code=0
	"$out/bin/base" -case "$name" -replicate "$replicate" -revision "$base" "${flags[@]}" -out "$dir" >"$out/$cell.stdout" 2>"$out/$cell.stderr" || exit_code=$?
	# Keep diagnostics even if the runner fails before creating its directory.
	mkdir -p "$dir"
	mv "$out/$cell.stdout" "$dir/command.stdout"
	mv "$out/$cell.stderr" "$dir/command.stderr"
	status=recording-failure
	[ ! -f "$dir/status.json" ] || status=$(jq -r .status "$dir/status.json")
	row=$(printf '%s\t%s\t%s\t%s\t%s\t%s\t%s' "$cell" "$arm" "$name" "$replicate" "$base" "$exit_code" "$status")
	for file in spec.json scenario.json trace.ndjson; do
		digest=-
		[ ! -f "$dir/$file" ] || digest=$(sha256sum <"$dir/$file" | cut -d' ' -f1)
		row+=$'\t'$digest
	done
	if [ -f "$dir/summary.json" ]; then
		reduce_exit=0
		"$out/bin/base" -reduce "$dir" -out "$out/$cell.summary.json" >/dev/null 2>"$out/$cell.reduce.stderr" || reduce_exit=$?
		if ! cmp -s "$dir/summary.json" "$out/$cell.summary.json" || [ "$reduce_exit" -ne "$exit_code" ]; then
			echo "run.sh: $cell: recorded and reduced summaries differ" >&2
			failed=1
		fi
		row+=$'\t'$(sha256sum <"$dir/summary.json" | cut -d' ' -f1)
		# A suspicion episode is a nonAlive episode whose first segment is
		# suspect, carry-ins excluded. FP-analogue without FP-minus-analogue
		# is an impaired observer about a healthy subject; FP-minus-analogue
		# is healthy about healthy. A running subject outside both labels is
		# in the anomaly set.
		row+=$'\t'$(jq -r '
			def has(l): .labels | index(l) != null;
			def eps: [.nonAlive.episodes[] | select((.carryIn | not) and .segments[0].state == "suspect")];
			def pop(l): [.nonAlive.populations[] | select(.label == l)] | if length == 0 then {suspectNS: "-", deadNS: "-"} else .[0] end;
			def crashes(f): if (.crashes | length) == 0 then "-" else [.crashes[] | f | tostring] | join(",") end;
			[
				(eps | map(select(has("FP-analogue") and (has("FP-minus-analogue") | not))) | length),
				(eps | map(select(has("FP-minus-analogue"))) | length),
				(eps | map(select(has("running-target-exclusions") and (has("FP-analogue") | not))) | length),
				([.episodes[] | select(has("FP-analogue"))] | length),
				([.episodes[] | select(has("FP-minus-analogue"))] | length),
				(pop("FP-analogue") | .suspectNS), (pop("FP-analogue") | .deadNS),
				(pop("FP-minus-analogue") | .suspectNS), (pop("FP-minus-analogue") | .deadNS)
			] | map(tostring) | join("\t")' "$dir/summary.json")
	else
		row+=$'\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-'
	fi
	if [ -f "$dir/trace.ndjson" ] && stats=$("$out/bin/tracestats" "$dir" 2>"$out/$cell.tracestats.stderr"); then
		row+=$'\t'$stats
	else
		row+=$'\t-\t-\t-\t-\t-\t-\t-'
	fi
	if [ -f "$dir/summary.json" ]; then
		row+=$'\t'$(jq -r '
			def crashes(f): if (.crashes | length) == 0 then "-" else [.crashes[] | f | tostring] | join(",") end;
			[
				crashes(.subject), crashes(.latencies.maxNS // "-"), crashes(.latencies.p50NS // "-"),
				crashes(.latencies.completed), crashes(.latencies.eligible), crashes(.fullStatus),
				.trafficCost.measured.attempted.datagramCount, .trafficCost.measured.attempted.datagramBytes, .trafficCost.measured.attempted.streamBytes
			] | map(tostring) | join("\t")' "$dir/summary.json")
	else
		row+=$'\t-\t-\t-\t-\t-\t-\t-\t-\t-'
	fi
	printf '%s\n' "$row" >>"$out/cells.tsv"
	if [ -f "$record/cells.tsv" ] && ! ((retain)); then
		expected=$(awk -F '\t' -v c="$cell" '$1 == c' "$record/cells.tsv")
		[ "$expected" = "$row" ] || { echo "run.sh: $cell does not reproduce its recorded row" >&2; failed=1; }
	fi
	printf '%s\n' "$row" >&2
	if ((retain)); then
		bash "$record/../evidence.sh" pack "$dir" "$record/evidence/$cell"
		raw=$(find "$dir" -maxdepth 1 -type f -printf '%s\n' | awk '{n+=$1} END {printf "%.0f", n}')
		stored=$(find "$record/evidence/$cell" -maxdepth 1 -type f -printf '%s\n' | awk '{n+=$1} END {printf "%.0f", n}')
		printf '%s\tevidence/%s\toriginal\t%s\t%s\t%s\t%s\n' "$cell" "$cell" "$exit_code" "$status" "$raw" "$stored" >>"$record/evidence.tsv"
		stored_total=$((stored_total + stored))
		rm -r -- "$dir"
	fi
done
exit "$failed"
