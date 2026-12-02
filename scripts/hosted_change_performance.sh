#!/usr/bin/env bash
# Compare work-phase allocations on hosted Linux. This job does not qualify a release.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
if [[ ${1:-} == release-base || ${1:-} == check-release-baseline ]]; then
    exec python3 -B scripts/release_baseline.py revision
fi

fixture=tests/performance-profile
result="${RUNNER_TEMP:?}/performance-feedback"
base_source="$RUNNER_TEMP/performance-base"

case "${1:-}" in
    select)
        [[ "$PERF_HEAD" =~ ^[0-9a-f]{40}$ ]]
        test "$(git rev-parse HEAD)" = "$PERF_HEAD"
        mkdir "$result"
        changed_from=""
        comparison=""
        if [[ -n "${PERF_BASE_TIP:-}" ]]; then
            [[ "$PERF_BASE_TIP" =~ ^[0-9a-f]{40}$ ]]
            changed_from=$(git merge-base "$PERF_BASE_TIP" "$PERF_HEAD")
            # Metadata-only previews may use the release fallback. A runtime at
            # this endpoint must pass the layout check below, never be substituted.
            if git cat-file -e "$changed_from:crates/rca-core/Cargo.toml" 2>/dev/null ||
                git cat-file -e "$changed_from:rca-core/Cargo.toml" 2>/dev/null; then
                comparison="$changed_from"
            fi
        elif [[ "${PERF_PREVIOUS:-}" =~ ^[0-9a-f]{40}$ ]] &&
            git merge-base --is-ancestor "$PERF_PREVIOUS" "$PERF_HEAD" 2>/dev/null; then
            # Select what this push touched. Measure those workloads against
            # the release, so successive small changes do not reset the budget.
            changed_from="$PERF_PREVIOUS"
        fi
        if [[ -z "$comparison" ]]; then
            comparison=$(python3 -B scripts/release_baseline.py revision)
            if [[ "$comparison" == none ]]; then
                echo 'runtime=' >> "${GITHUB_OUTPUT:?}"
                jq -n --arg head "$PERF_HEAD" --arg range "$changed_from" \
                    '{comparison:null,candidate:$head,changed_from:($range|select(.!="")//null),status:"no-prior-released-runtime"}' > "$result/revisions.json"
                echo 'No prior released runtime. No relative performance result. Absolute release checks still apply.' >> "${GITHUB_STEP_SUMMARY:?}"
                exit 0
            fi
        fi
        [[ "$comparison" =~ ^[0-9a-f]{40}$ ]]
        if ! git cat-file -e "$comparison:crates/rca-core/Cargo.toml" 2>/dev/null; then
            echo "Unsupported performance baseline $comparison: expected crates/rca-core/Cargo.toml" >&2
            exit 1
        fi
        if [[ "$comparison" == "$PERF_HEAD" ]]; then
            echo 'runtime=' >> "${GITHUB_OUTPUT:?}"
            jq -n --arg head "$PERF_HEAD" '{comparison:$head,candidate:$head,status:"same-revision"}' > "$result/revisions.json"
            echo 'Candidate and reference are the same commit. No relative performance result.' >> "${GITHUB_STEP_SUMMARY:?}"
            exit 0
        fi
        changed_from=${changed_from:-$comparison}
        git cat-file -e "$comparison^{commit}"
        git merge-base --is-ancestor "$comparison" "$PERF_HEAD"
        python3 scripts/performance_scope.py --base "$changed_from" --head "$PERF_HEAD" > "$result/scope.json"
        runtime=$(jq -er '[.families[] | select(. != "cold-build")] | join(",")' "$result/scope.json")
        echo "runtime=$runtime" >> "${GITHUB_OUTPUT:?}"
        jq -n --arg base "$comparison" --arg head "$PERF_HEAD" --arg range "$changed_from" \
            '{comparison:$base,candidate:$head,changed_from:$range}' > "$result/revisions.json"
        jq -r '"Selected families: " + (.families | join(", ")) + ". Selection is not a performance result."' "$result/scope.json" >> "${GITHUB_STEP_SUMMARY:?}"
        if jq -e '.families | index("cold-build") != null' "$result/scope.json" >/dev/null; then
            echo 'Cold builds were selected, not timed here. Compile-time claims need the guarded native check.' >> "$GITHUB_STEP_SUMMARY"
        fi
        ;;
    prepare)
        comparison=$(jq -er '.comparison' "$result/revisions.json")
        mkdir "$base_source"
        archive=$(mktemp "$RUNNER_TEMP/performance-src.XXXXXX")
        trap 'rm -f "$archive"' EXIT
        git archive --format=tar --output="$archive" "$comparison" -- . ":(exclude)$fixture/src"
        tar -xf "$archive" -C "$base_source"
        # The profiler is the common downstream consumer, not the product.
        git archive --format=tar --output="$archive" HEAD -- "$fixture/src" "$fixture/Cargo.toml" "$fixture/tests/support/mod.rs"
        tar -xf "$archive" -C "$base_source"
        python3 scripts/check_profile_inputs.py "$base_source"
        # Copy only the profiler's own lockfile entry. Keep the reference's
        # package records for its dependencies. Cargo checks the result with --locked.
        python3 - "$fixture/Cargo.lock" "$base_source/$fixture/Cargo.lock" <<'PY'
from pathlib import Path
import sys
import tomllib

def consumer(parts):
    (index,) = (i for i, part in enumerate(parts[1:], 1)
                if tomllib.loads(part)["name"] == "rca-performance-profile")
    return index

candidate, baseline = map(Path, sys.argv[1:])
separator = "\n[[package]]\n"
original = baseline.read_text().split(separator)
current = candidate.read_text().split(separator)
original[consumer(original)] = current[consumer(current)]
baseline.write_text(separator.join(original))
PY
        git rev-parse "$comparison:$fixture/Cargo.lock" "HEAD:$fixture/Cargo.lock" \
            "HEAD:$fixture/Cargo.toml" "HEAD:$fixture/src" > "$result/consumer-input-objects.txt"
        ;;
    measure)
        test "$(uname -s)" = Linux
        test "${PERF_RUNNER:-}" = github-hosted
        export RUSTC RUSTDOC
        export CARGO_INCREMENTAL=0
        RUSTC=$(rustup which --toolchain "${RUSTUP_TOOLCHAIN:?}" rustc)
        RUSTDOC=$(rustup which --toolchain "$RUSTUP_TOOLCHAIN" rustdoc)
        unset RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER
        "$RUSTC" -vV > "$result/rustc.txt"
        grep -Fx "release: $RUSTUP_TOOLCHAIN" "$result/rustc.txt" >/dev/null
        grep -Fx 'host: x86_64-unknown-linux-gnu' "$result/rustc.txt" >/dev/null
        cargo -Vv > "$result/cargo.txt"
        uname -a > "$result/host.txt"
        for role in baseline candidate; do
            source="$PWD"
            if [[ "$role" == baseline ]]; then source="$base_source"; fi
            consumer="$source/$fixture"
            export CARGO_TARGET_DIR="$consumer/target"
            (
                cd "$consumer"
                # Path dependencies outside this standalone workspace are product inputs too.
                cargo metadata --locked --format-version 1 --features deterministic,local,allocations > "$RUNNER_TEMP/change-metadata.json"
                jq -e '.resolve as $graph | $graph.nodes[] | select(.id == $graph.root) | .features | sort' \
                    "$RUNNER_TEMP/change-metadata.json" > "$result/$role-consumer-features.json"
                jq -er '[.packages[] | select(.source == null) | .name] | unique | .[]' \
                    "$RUNNER_TEMP/change-metadata.json" > "$result/$role-owned-packages.txt"
                clean=()
                while IFS= read -r package; do clean+=(-p "$package"); done < "$result/$role-owned-packages.txt"
                cargo clean --locked --release "${clean[@]}"
                cargo build --locked --release --features deterministic,local,allocations --bin rca-performance-profile
            )
            binary="$CARGO_TARGET_DIR/release/rca-performance-profile"
            sha256sum "$binary" "$consumer/Cargo.lock" > "$result/$role.sha256"
            if [[ "$role" == baseline ]]; then baseline_bin="$binary"; fi
        done
        python3 scripts/check_profile_inputs.py "$base_source"
        cmp "$result/baseline-consumer-features.json" "$result/candidate-consumer-features.json"
        status=0
        python3 scripts/compare_change_resources.py --baseline-bin "$baseline_bin" --candidate-bin "$binary" \
            --families "${PERF_RUNTIME:?}" > "$result/allocations.json" || status=$?
        cat "$result/allocations.json"
        jq -r '.rows[] | "- " + (.args[0] // "unknown workload") + ": " + .decision' \
            "$result/allocations.json" >> "$GITHUB_STEP_SUMMARY"
        if [[ "$status" == 2 ]]; then
            echo 'Inconclusive: inspect the affected row. Do not rerun it just to get a pass. The data do not establish allocation parity.' >> "$GITHUB_STEP_SUMMARY"
        fi
        exit "$status"
        ;;
    *) echo 'usage: hosted_change_performance.sh release-base|check-release-baseline|select|prepare|measure' >&2; exit 2 ;;
esac
