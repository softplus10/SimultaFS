#!/usr/bin/env bash
# Run the bounded RC models and require each intentionally broken variant
# to fail for its named reason. No TLC state is written to the checkout.
set -euo pipefail
cd "$(dirname "$0")/../formal/gc"
version=1.7.4
digest=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
cache="${XDG_CACHE_HOME:-$HOME/.cache}/simultafs"
jar="${TLA2TOOLS_JAR:-$cache/tla2tools-$version.jar}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

verify_jar() {
    printf '%s  %s\n' "$digest" "$1" | sha256sum -c - >/dev/null
}
if [[ ! -f "$jar" && -z "${TLA2TOOLS_JAR:-}" ]]; then
    mkdir -p "$cache"
    curl --fail --silent --show-error --location --retry 2 \
        "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar" \
        -o "$work/tools.jar"
    verify_jar "$work/tools.jar"
    mv "$work/tools.jar" "$jar"
fi
verify_jar "$jar"
jar=$(realpath "$jar")
cp ./*.tla ./*.cfg "$work/"
cd "$work"

run_check() {
    local spec=$1 mode=${2:-Safe} expected=${3:-} workers=${TLC_WORKERS:-3}
    local file="$spec-$mode" status=0
    local diagnostic="^Error: (Invariant|Action property) $expected is violated\\."
    if [[ "$mode" != Safe ]]; then workers=1; fi
    sed "s/\"Safe\"/\"$mode\"/" "$spec.cfg" > "$file.cfg"
    java -Djava.io.tmpdir="$work" -XX:+UseParallelGC -Xmx768m -cp "$jar" tlc2.TLC \
        -workers "$workers" -metadir "$work/$file" -config "$file.cfg" "$spec" >"$file.log" 2>&1 || status=$?
    if [[ "$mode" == Safe ]]; then
        if [[ $status == 0 ]] && grep -Fq 'Model checking completed. No error has been found.' "$file.log"; then
            printf '%s  ' "$spec"
            grep 'distinct states found' "$file.log" | tail -1
            return
        fi
    elif [[ $status == 12 || $status == 13 ]] &&
         grep -Eq "$diagnostic" "$file.log" &&
         grep -q '^State 2:' "$file.log"; then
        printf '%s/%s  counterexample confirmed for %s\n' "$spec" "$mode" "$expected"
        if [[ ${TLC_TRACES:-0} == 1 ]]; then cat "$file.log"; fi
        return
    fi
    cat "$file.log" >&2
    echo "Unexpected TLC result for $spec/$mode (exit $status)" >&2
    exit 1
}

run_check GenerationRC
run_check GenerationRC Revive Terminal
run_check GenerationRC OldCapture Protected
run_check GenerationRC LoseSuffix ExactPrefix
run_check GenerationRC SkipPins Protected
run_check Reservation
run_check Reservation beforeAck AckBeforeUpload
run_check Reservation noFence PublishedIntact
run_check Reservation noOverlay PublishedIntact
run_check Reservation noMark PublishedIntact
run_check Reservation earlyDrop ReservationCoverage
run_check Reservation forgetZero PublishedIntact
run_check SnapshotRC
run_check SnapshotRC Dedup Exact
run_check SnapshotRC NoRetention Exact
run_check SnapshotRC Inclusive Exact
run_check SnapshotRC DoubleDrop Exact
run_check SnapshotRC LateCapture Exact
run_check SnapshotRC EarlyAck Drained
run_check SnapshotRC KeepLive Partition
run_check SnapshotRC LosePin Partition
run_check SplitOrphan
run_check SplitOrphan SkipPeerCAS Intact
run_check SplitOrphan IgnoreEpoch Intact
run_check SplitOrphan CloseDuringScan Intact
run_check WalReservation
run_check WalReservation EarlyDrop Replayable
run_check WalReservation Stale Fenced
run_check WalReservation IgnoreLedger Replayable
run_check EpochCollision
run_check EpochCollision Overwrite Intact
run_check EpochCollision Adopt Intact
run_check EpochCollision AliasEpoch Intact
run_check EpochCollision EarlyRetire Intact
run_check EpochCollision StaleCAS Intact
run_check EpochCollision CurrentOnly Publishable
run_check WalRetirement
run_check WalRetirement SkipCheck Intact
run_check WalRetirement Rebase Intact
run_check WalRetirement EarlyReuse Intact
run_check PackRetry
run_check PackRetry Bypass Intact
run_check PackRetry Latch NoLatch
run_check PackRetry Replay Once
run_check PackRetry ResetAll Selective
