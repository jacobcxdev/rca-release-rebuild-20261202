#!/usr/bin/env bash
set -euo pipefail

# Original product identities remain separate from the effective common harness.
check_source_identity() {
  local result=$1 candidate_revision=$2 reference_revision=$3
  local candidate_tree reference_tree candidate_manifest reference_manifest candidate_harness reference_harness
  candidate_tree=$(git rev-parse "${candidate_revision}^{tree}")
  reference_tree=$(git rev-parse "${reference_revision}^{tree}")
  candidate_manifest=$(git show "${candidate_revision}:Cargo.toml" | shasum -a 256 | awk '{print $1}')
  reference_manifest=$(git show "${reference_revision}:Cargo.toml" | shasum -a 256 | awk '{print $1}')
  candidate_harness=$(git show "${candidate_revision}:crates/rca-tokio/benches/qualification.rs" \
    | shasum -a 256 | awk '{print $1}')
  reference_harness=$(git show "${reference_revision}:crates/rca-tokio/benches/qualification.rs" \
    | shasum -a 256 | awk '{print $1}')
  if ! jq -e --arg candidate_tree "${candidate_tree}" --arg reference_tree "${reference_tree}" \
    --arg candidate_manifest "${candidate_manifest}" --arg reference_manifest "${reference_manifest}" \
    --arg candidate_harness "${candidate_harness}" --arg reference_harness "${reference_harness}" '
      .metadata.cohort.candidate_source_tree == $candidate_tree
      and .metadata.cohort.reference_source_tree == $reference_tree
      and .metadata.cohort.candidate_manifest_sha256 == $candidate_manifest
      and .metadata.cohort.reference_manifest_sha256 == $reference_manifest
      and .metadata.cohort.candidate_original_harness_sha256 == $candidate_harness
      and .metadata.cohort.reference_original_harness_sha256 == $reference_harness
    ' "${result}" >/dev/null; then
    echo "source identity does not match the recorded product revisions" >&2
    return 1
  fi
}

# Cover both paired workloads and the candidate's supporting workspace captures.
check_measured_inputs() {
  local candidate_revision=$1 head_revision=$2
  local measured_paths=(
    Cargo.lock Cargo.toml rust-toolchain.toml .cargo dependencies
    ':(glob)crates/*/Cargo.toml' ':(glob)crates/*/build.rs'
    ':(glob)crates/*/src/**' ':(glob)crates/*/benches/**'
    examples tests/size-probe
  )
  if ! git diff --quiet "${candidate_revision}" "${head_revision}" -- "${measured_paths[@]}" \
    || ! git diff --quiet -- "${measured_paths[@]}" \
    || ! git diff --cached --quiet "${head_revision}" -- "${measured_paths[@]}" \
    || [[ -n "$(git ls-files --others --exclude-standard -- "${measured_paths[@]}")" ]]; then
    echo "measured candidate inputs changed after qualification" >&2
    return 1
  fi
}

# Check the separate build record and match each executable to its recorded role.
check_windows_build_receipt() {
  local result=$1 receipt candidate_tokio_manifest reference_tokio_manifest
  receipt=$(dirname "${result}")/source-build.json
  if [[ ! -f "${receipt}" ]] \
    || [[ "$(shasum -a 256 "${receipt}" | awk '{print $1}')" != "$(jq -r '.metadata.source_build_sha256' "${result}")" ]]; then
    echo "Windows source/build receipt is missing or changed" >&2
    return 1
  fi
  # Use the capture's validator instead of maintaining a second build schema.
  if ! python3 - "${qualification_script}" "${receipt}" <<'PY'
import importlib.util
import json
import sys

try:
    spec = importlib.util.spec_from_file_location("windows_capture", sys.argv[1])
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with open(sys.argv[2], encoding="utf-8") as stream:
        module.validate_metadata(json.load(stream))
except (OSError, ValueError, KeyError, TypeError) as error:
    print(f"invalid Windows source/build receipt: {error}", file=sys.stderr)
    sys.exit(1)
PY
  then
    return 1
  fi
  candidate_tokio_manifest=$(git show "$(jq -r '.metadata.method.pair.candidate_revision' "${result}"):crates/rca-tokio/Cargo.toml" \
    | shasum -a 256 | awk '{print $1}')
  reference_tokio_manifest=$(git show "$(jq -r '.metadata.method.pair.reference_revision' "${result}"):crates/rca-tokio/Cargo.toml" \
    | shasum -a 256 | awk '{print $1}')
  if ! jq -e --slurpfile receipt "${receipt}" \
    --arg candidate_tokio_manifest "${candidate_tokio_manifest}" \
    --arg reference_tokio_manifest "${reference_tokio_manifest}" '
    .metadata as $m | $m.source_build as $s | $m.cohort as $c
    | $s == $receipt[0]
    and $s.configuration == "split-native-deterministic-v1"
    and $m.configuration == $s.configuration and $c.configuration == $s.configuration
    and $c.source_build_sha256 == $m.source_build_sha256
    and ($m.compiler | type == "string" and test("^rustc 1\\.100\\.1 "))
    and ($m.cargo | type == "string" and test("^cargo 1\\.100\\.1 "))
    and ($m.rustc_commit | type == "string" and test("^[0-9a-f]{40}$"))
    and $m.compiler == $c.compiler and $m.compiler == $s.toolchain.rustc
    and $m.cargo == $c.cargo and $m.cargo == $s.toolchain.cargo
    and $m.rustc_commit == $c.rustc_commit and $m.rustc_commit == $s.toolchain.rustc_commit
    and $s.toolchain.target == "x86_64-pc-windows-msvc"
    and $s.harness_sha256 == $c.qualification_source_sha256
    and $s.harness_module_sha256 == $c.qualification_module_sha256
    and $s.scenario_manifest_sha256 == $c.scenario_manifest_sha256
    and $s.candidate.tokio_manifest_sha256 == $candidate_tokio_manifest
    and $s.reference.tokio_manifest_sha256 == $reference_tokio_manifest
    and all(["candidate", "reference"][];
      . as $role
      | $s[$role].revision == $m.method.pair[$role + "_revision"]
      and $s[$role].tree == $c[$role + "_source_tree"]
      and $s[$role].lock_sha256 == $c[$role + "_lock_sha256"]
      and $s[$role].manifest_sha256 == $c[$role + "_manifest_sha256"]
      and $s[$role].original_harness_sha256 == $c[$role + "_original_harness_sha256"])
    and ($s.binaries | keys) == ($m.binaries | keys)
    and all($m.binaries | keys[];
      . as $role
      | ($m.binaries[$role].sha256 | type == "string" and test("^[0-9a-f]{64}$"))
      and $m.binaries[$role].sha256 == $s.binaries[$role].sha256
      and ($m.binaries[$role].path | type == "string" and length > 0))
  ' "${result}" >/dev/null; then
    echo "Windows source/build receipt does not match measured identities" >&2
    return 1
  fi
}

replay=()
if [[ ${1-} == --replay-release && $# -eq 4 ]]; then
  replay=(--replay-release "$2")
  shift 2
fi
if [[ $# -ne 2 || ${1-} == --replay-release ]]; then
  echo "usage: $0 [--replay-release TAG] <reference.json> <candidate.json>" >&2
  exit 2
fi

requested_baseline=$1
requested_candidate=$2
script_dir=$(cd "$(dirname "$0")" && pwd -P)

for command in basename dirname git jq mktemp shasum tr; do
  if ! command -v "${command}" >/dev/null 2>&1; then
    echo "required command not found: ${command}" >&2
    exit 1
  fi
done

baseline=$(cd "$(dirname "${requested_baseline}")" && pwd -P)/$(basename "${requested_baseline}")
candidate=$(cd "$(dirname "${requested_candidate}")" && pwd -P)/$(basename "${requested_candidate}")
comparison=${candidate%.json}-comparison.json
if (( ${#replay[@]} )); then
  comparison=${candidate%.json}-historical-comparison.json
fi
if [[ "${baseline}" == "${candidate}" || "${baseline}" == "${comparison}" \
  || "${candidate}" == "${comparison}" \
  || ( -e "${comparison}" && "${comparison}" -ef "${baseline}" ) \
  || ( -e "${comparison}" && "${comparison}" -ef "${candidate}" ) ]]; then
  echo "performance input and output paths must be distinct" >&2
  exit 1
fi

repo_root=$(git rev-parse --show-toplevel)
head_revision=$(git rev-parse HEAD)
candidate_lock=${repo_root}/Cargo.lock
protocol=${repo_root}/crates/rca-tokio/benches/qualification.rs
qualification_module=${repo_root}/crates/rca-tokio/benches/qualification/shutdown.rs
qualification_script=${repo_root}/scripts/qualify-performance.sh
windows=false
if [[ -f "${candidate}" ]] && [[ "$(jq -r '.schema_version' "${candidate}")" == "6" ]]; then
  windows=true
  qualification_script=${repo_root}/scripts/capture-windows-performance.py
  if ! command -v python3 >/dev/null 2>&1; then
    echo "required command not found: python3" >&2
    exit 1
  fi
fi
scenario_manifest=${repo_root}/benches/performance/scenarios.txt
if [[ ! -f "${candidate_lock}" || ! -f "${protocol}" || ! -f "${qualification_module}" \
  || ! -f "${qualification_script}" || ! -f "${scenario_manifest}" ]]; then
  echo "pinned performance inputs are missing" >&2
  exit 1
fi
candidate_revision=$(jq -er '.revision' "${candidate}")
selection=$(python3 -B "${repo_root}/scripts/native_release_reference.py" "${candidate_revision}" ${replay[@]+"${replay[@]}"})
reference_mode=$(jq -er .mode <<< "${selection}")
expected_reference_revision=$(jq -er .revision <<< "${selection}")
expected_reference_lock_sha256=$(jq -er .lock_sha256 <<< "${selection}")
if [[ "$(git rev-parse "${expected_reference_revision}^{tree}")" != "$(jq -er .tree <<< "${selection}")" ]]; then
  echo "selected reference does not match the local Git tree" >&2
  exit 1
fi
expected_candidate_lock_sha256=$(shasum -a 256 "${candidate_lock}" | awk '{print $1}')
qualification_source_sha256=$(shasum -a 256 "${protocol}" | awk '{print $1}')
qualification_module_sha256=$(shasum -a 256 "${qualification_module}" | awk '{print $1}')
expected_qualification_script_sha256=$(shasum -a 256 "${qualification_script}" | awk '{print $1}')
timing_rules_sha256=$(shasum -a 256 "${script_dir}/native_performance_rows.jq" | awk '{print $1}')
expected_scenario_manifest_sha256=$(shasum -a 256 "${scenario_manifest}" | awk '{print $1}')
protocol_inputs=("${qualification_source_sha256}" "${qualification_module_sha256}" "${expected_scenario_manifest_sha256}"
                 "${expected_qualification_script_sha256}")
expected_memory_watchdog_sha256=
if [[ "${windows}" == false ]]; then
  runner_policy=${repo_root}/scripts/runner_profile.py
  runner_profile=$(python3 -B "${runner_policy}" macos)
  protocol_inputs+=("$(shasum -a 256 "${runner_policy}" | awk '{print $1}')")
  memory_watchdog=${repo_root}/scripts/guard_cargo_memory.py
  if [[ ! -f "${memory_watchdog}" ]]; then
    echo "pinned memory watchdog is missing" >&2
    exit 1
  fi
  expected_memory_watchdog_sha256=$(shasum -a 256 "${memory_watchdog}" | awk '{print $1}')
  if ! memory_limit_bytes=$(jq -er '.metadata.cohort.memory_limit_bytes
      | select(type == "number" and . >= 1073741824 and . <= 8589934592
               and floor == . and . % 1073741824 == 0)' "${candidate}"); then
    echo "Mac cohort memory ceiling is missing or invalid" >&2
    exit 1
  fi
  protocol_inputs+=("${expected_memory_watchdog_sha256}" "${memory_limit_bytes}")
else
  protocol_inputs+=("$(jq -r '.metadata.source_build_sha256' "${candidate}")")
fi
# Windows includes the build record's digest in the protocol identity.
# Replaying a published release checks that release, not the current candidate.
expected_protocol_sha256=$(printf '%s\n' "${protocol_inputs[@]}" | shasum -a 256 | awk '{print $1}')
expected_scenarios=$(jq -R -s -c 'split("\n") | map(select(length > 0))' \
  "${scenario_manifest}")

for result in "${baseline}" "${candidate}"; do
  if [[ ! -f "${result}" ]]; then
    echo "performance result not found: ${result}" >&2
    exit 1
  fi
  jq -e '
    def valid_memory:
      if $windows then
        (.peak_working_set_bytes | type == "number" and . > 0)
        and (.peak_commit_bytes | type == "number" and . > 0)
        and has("instructions_retired") and .instructions_retired == null
      else
        .peak_resident_bytes > 0 and .peak_memory_footprint_bytes > 0
      end;
    def expected_samples:
      .samples == 10000;
    def normal_overrides:
      {"deterministic/budget": 10}
      + (if $windows then {} else {
        "shutdown/abortive/live/1": 10, "shutdown/abortive/live/8": 10,
        "shutdown/abortive/burst/8": 10, "shutdown/abortive/burst/64": 10
      } end);
    def expected_normal_repetitions: normal_overrides[.scenario] // 42;
    def expected_allocation_samples:
      if .scenario == "deterministic/budget" then .allocation_samples == 5
      elif (.scenario | endswith("/1000")) then .allocation_samples == 200
      elif ((.scenario | startswith("mailbox/"))
        or (.scenario | startswith("shutdown/"))
        or (.scenario | endswith("/64")))
        then .allocation_samples == 500
      else .allocation_samples == 1000
      end;
    def same_workload:
      .candidate.scenario == .reference.scenario
      and .candidate.samples == .reference.samples
      and .candidate.operations == .reference.operations
      and .candidate.repetition == .repetition
      and .reference.repetition == .repetition
      and .candidate.order == .order
      and .reference.order == .order;
    def bounded_shutdown_limit:
      {"shutdown/abortive/live/1": 1, "shutdown/abortive/live/8": 8,
       "shutdown/abortive/burst/8": 8, "shutdown/abortive/burst/64": 64}[.scenario] // 0;
    def valid_shutdown_lifetime:
      bounded_shutdown_limit as $limit
      | if $limit == 0 then (has("shutdown_lifetime") | not)
        else
          (.samples + ([.samples, 20] | min)) as $batches
          | .operations == (.samples * $limit)
          and (.shutdown_lifetime | type == "object"
            and keys == ["batches", "dropped", "live_limit", "maximum_batch_end_unfinished",
                         "maximum_unfinished", "spawned", "unfinished"]
            and all(.[]; type == "number" and floor == .))
          and .shutdown_lifetime == {
            live_limit: $limit, maximum_unfinished: $limit, batches: $batches,
            spawned: ($limit * $batches), dropped: ($limit * $batches),
            unfinished: 0, maximum_batch_end_unfinished: 0}
        end;
    def valid_configuration:
      if $windows then
        .configuration == (if (.scenario | startswith("deterministic/"))
                           then "deterministic" else "native" end)
      else true end;
    def valid_latency($raw):
      .latency_ns | [.p50, .p95, .p99]
      | all(.[]; type == "number" and isfinite and . > 0 and (floor == . or ($raw | not)))
        and .[0] <= .[1] and .[1] <= .[2];
    def valid_normal:
      same_workload
      and (.candidate | valid_shutdown_lifetime) and (.reference | valid_shutdown_lifetime)
      and (.candidate | valid_configuration) and (.reference | valid_configuration)
      and .candidate.throughput_per_second > 0
      and .reference.throughput_per_second > 0
      and (.candidate | valid_latency(true)) and (.reference | valid_latency(true))
      and .candidate.cpu_cycles > 0
      and .reference.cpu_cycles > 0
      and .candidate.task_wakes > 0
      and .reference.task_wakes > 0
      and (.candidate | valid_memory)
      and (.reference | valid_memory);
    def valid_allocation:
      same_workload
      and (.candidate | valid_latency(true)) and (.reference | valid_latency(true))
      and (.candidate | valid_shutdown_lifetime) and (.reference | valid_shutdown_lifetime)
      and (.candidate | valid_configuration) and (.reference | valid_configuration)
      and .candidate.allocations > 0
      and .reference.allocations > 0
      and .candidate.allocated_bytes > 0
      and .reference.allocated_bytes > 0
      and .candidate.peak_bytes > 0
      and .reference.peak_bytes > 0;
    (if $windows then
      .schema_version == 6 and .metadata.resource_provider == "win32-process-v1"
    else
      .schema_version == 4 and .metadata.resource_provider == null
    end)
    and .suite == "rca-performance-qualification"
    and (.reference_kind == "paired-reference" or .reference_kind == "qualification")
    and (.revision | type == "string" and length == 40)
    and (.runner | type == "string" and length > 0)
    and (.recorded_at == .metadata.cohort.recorded_at)
    and (.runner == .metadata.cohort.runner)
    and (.metadata.method.aggregation == "geometric mean of order-stratified paired medians")
    and .metadata.method.timing_decision == "ordered-median-bounds-v2"
    and .metadata.method.timing_rules_sha256 == $timing_rules_sha256
    and .metadata.method.normal_repetitions == 42
    and .metadata.method.normal_repetition_overrides == normal_overrides
    and .metadata.method.allocation_repetitions == 6
    and (.metadata.method.pair.reference_revision | type == "string" and length == 40)
    and (.metadata.method.pair.candidate_revision | type == "string" and length == 40)
    and (.metadata.cohort.id | type == "string" and length == 64)
    and (.metadata.cohort.protocol_sha256 | type == "string" and length == 64)
    and (.metadata.cohort.qualification_source_sha256 | type == "string" and length == 64)
    and (.metadata.cohort.qualification_script_sha256 | type == "string" and length == 64)
    and (.metadata.cohort.scenario_manifest_sha256 | type == "string" and length == 64)
    and (.metadata.cohort.candidate_lock_sha256 | type == "string" and length == 64)
    and (.metadata.cohort.reference_lock_sha256 | type == "string" and length == 64)
    and (.accepted_regressions | type == "array")
    and (.rows | type == "array" and length == 54)
    and ((.rows | map(.scenario)) == $expected_scenarios)
    and ((.rows | map(.scenario) | unique | length) == (.rows | length))
    and all(.rows[];
      (.scenario | type == "string" and length > 0)
      and valid_configuration
      and valid_shutdown_lifetime
      and (bounded_shutdown_limit as $limit
        | $limit == 0 or .allocation_operations == (.allocation_samples * $limit))
      and expected_samples
      and expected_allocation_samples
      and (.revision == $revision)
      and (.runner == $runner)
      and (.samples > 0)
      and (.operations > 0)
      and (.normal_repetitions == expected_normal_repetitions)
      and (.allocation_repetitions == 6)
      and (.throughput_per_second > 0)
      and valid_latency(false)
      and (.cpu_cycles > 0)
      and (.allocations > 0)
      and (.allocation_samples > 0)
      and (.allocation_operations > 0)
      and (.allocated_bytes > 0)
      and (.task_wakes > 0)
      and (.peak_bytes > 0)
      and (if $windows then .instructions_retired == null else .instructions_retired > 0 end)
      and valid_memory
      and (.pairs.normal | length) == expected_normal_repetitions
      and (.pairs.allocation | length) == 6
      and ([.pairs.normal[].repetition] == [range(1; expected_normal_repetitions + 1)])
      and ([.pairs.allocation[].repetition] == [1, 2, 3, 4, 5, 6])
      and ([.pairs.normal[].order] == [range(1; expected_normal_repetitions + 1)
        | if . % 2 == 1 then "reference-candidate" else "candidate-reference" end])
      and ([.pairs.allocation[].order] == [
        "reference-candidate", "candidate-reference",
        "reference-candidate", "candidate-reference",
        "reference-candidate", "candidate-reference"
      ])
      and (. as $row | all(.pairs.normal[];
        valid_normal
        and .candidate.scenario == $row.scenario
        and .candidate.samples == $row.samples
        and .candidate.operations == $row.operations
      ))
      and (. as $row | all(.pairs.allocation[];
        valid_allocation
        and .candidate.scenario == $row.scenario
        and .candidate.samples == $row.allocation_samples
        and .candidate.operations == $row.allocation_operations
      ))
    )
  ' \
    --arg revision "$(jq -r '.revision' "${result}")" \
    --arg runner "$(jq -r '.runner' "${result}")" \
    --argjson windows "${windows}" \
    --argjson expected_scenarios "${expected_scenarios}" \
    --arg timing_rules_sha256 "${timing_rules_sha256}" \
    "${result}" >/dev/null || {
    echo "invalid performance result schema: ${result}" >&2
    exit 1
  }
  if [[ "${windows}" == true ]]; then
    check_windows_build_receipt "${result}"
  elif ! jq -e --argjson profile "${runner_profile}" '
    .metadata.cohort | .runner == $profile.native_runner
    and .machine_model == $profile.host.machine_model and .cpu == $profile.host.cpu_model
    and (.logical_cpus | tostring) == $profile.host.logical_cpus
    and (.memory_bytes | tostring) == $profile.host.memory_bytes' "${result}" >/dev/null; then
    echo "performance result does not match the pinned Mac runner" >&2
    exit 1
  fi
done

if [[ "${windows}" == false ]]; then
  memory_receipt=$(jq -er '.metadata.cohort.memory_watchdog_receipt | select(type == "string")' "${candidate}") || {
    echo "Mac memory watchdog completion receipt is missing" >&2
    exit 1
  }
  if [[ "${memory_receipt}" != /* || ! -f "${memory_receipt}" || -L "${memory_receipt}" ]] \
    || [[ "$(jq -r '.metadata.cohort.memory_watchdog_receipt' "${baseline}")" != "${memory_receipt}" ]] \
    || ! jq -e \
      --arg candidate "${candidate}" --arg reference "${baseline}" \
      --arg candidate_sha256 "$(shasum -a 256 "${candidate}" | awk '{print $1}')" \
      --arg reference_sha256 "$(shasum -a 256 "${baseline}" | awk '{print $1}')" \
      --arg watchdog_sha256 "${expected_memory_watchdog_sha256}" \
      --arg script_sha256 "${expected_qualification_script_sha256}" \
      --argjson memory_limit_bytes "${memory_limit_bytes}" '
        .entrypoint == "qualify-performance" and .toolchain == "1.100.1"
        and .protection == "polling-watchdog-not-kernel-memory-cap"
        and .started == true and .reason == "command-exited"
        and .returncode == 0 and .command_returncode == 0
        and .cleanup_complete == true and .descendants_complete == true
        and .forced_cleanup == false
        and .memory_limit_bytes == $memory_limit_bytes and .host_reserve_bytes == 4294967296
        and .sample_interval_seconds == 0.25
        and (.peak_footprint_bytes | type == "number" and . >= 0 and . < $memory_limit_bytes and floor == .)
        and (.peak_process_count | type == "number" and . >= 1 and floor == .)
        and (.elapsed_seconds | type == "number" and . > 0)
        and .memory_watchdog_sha256 == $watchdog_sha256
        and .qualification_script_sha256 == $script_sha256
        and .qualification_outputs == {
          candidate: {path: $candidate, sha256: $candidate_sha256},
          reference: {path: $reference, sha256: $reference_sha256}
        }
      ' "${memory_receipt}" >/dev/null; then
    echo "Mac memory watchdog completion is missing, failed or does not match both outputs" >&2
    exit 1
  fi
fi

if ! git cat-file -e "${candidate_revision}^{commit}" 2>/dev/null \
  || ! git merge-base --is-ancestor "${candidate_revision}" "${head_revision}"; then
  echo "candidate evidence revision is not an ancestor of HEAD" >&2
  exit 1
fi
check_measured_inputs "${candidate_revision}" "${head_revision}"
check_source_identity "${candidate}" "${candidate_revision}" "${expected_reference_revision}"
check_source_identity "${baseline}" "${candidate_revision}" "${expected_reference_revision}"
for result in "${candidate}" "${baseline}"; do
  if ! jq -e --arg mode "${reference_mode}" '
      .reference_mode == $mode
      and ($mode != "first-release-enrolment" or .accepted_regressions == [])
    ' "${result}" >/dev/null; then
    echo "result purpose or exceptions do not match the selected release reference" >&2
    exit 1
  fi
done

if ! jq -e \
  --arg revision "${candidate_revision}" \
  --arg reference_revision "${expected_reference_revision}" \
  --arg protocol_sha256 "${expected_protocol_sha256}" \
  --arg qualification_source_sha256 "${qualification_source_sha256}" \
  --arg qualification_module_sha256 "${qualification_module_sha256}" \
  --arg qualification_script_sha256 "${expected_qualification_script_sha256}" \
  --arg memory_watchdog_sha256 "${expected_memory_watchdog_sha256}" \
  --arg scenario_manifest_sha256 "${expected_scenario_manifest_sha256}" \
  --arg candidate_lock_sha256 "${expected_candidate_lock_sha256}" \
  --arg reference_lock_sha256 "${expected_reference_lock_sha256}" '
    .revision == $revision
    and .reference_kind == "qualification"
    and .metadata.method.pair.candidate_revision == $revision
    and .metadata.method.pair.reference_revision == $reference_revision
    and .metadata.cohort.protocol_sha256 == $protocol_sha256
    and .metadata.cohort.qualification_source_sha256 == $qualification_source_sha256
    and .metadata.cohort.qualification_module_sha256 == $qualification_module_sha256
    and .metadata.cohort.qualification_script_sha256 == $qualification_script_sha256
    and ($memory_watchdog_sha256 == "" or .metadata.cohort.memory_watchdog_sha256 == $memory_watchdog_sha256)
    and .metadata.cohort.scenario_manifest_sha256 == $scenario_manifest_sha256
    and .metadata.cohort.candidate_lock_sha256 == $candidate_lock_sha256
    and .metadata.cohort.reference_lock_sha256 == $reference_lock_sha256
  ' "${candidate}" >/dev/null; then
  echo "candidate evidence does not match current revision, protocol, or lockfile" >&2
  exit 1
fi

if ! jq -e \
  --arg reference_revision "${expected_reference_revision}" \
  --arg candidate_revision "${candidate_revision}" \
  --arg protocol_sha256 "${expected_protocol_sha256}" \
  --arg qualification_source_sha256 "${qualification_source_sha256}" \
  --arg qualification_module_sha256 "${qualification_module_sha256}" \
  --arg qualification_script_sha256 "${expected_qualification_script_sha256}" \
  --arg memory_watchdog_sha256 "${expected_memory_watchdog_sha256}" \
  --arg scenario_manifest_sha256 "${expected_scenario_manifest_sha256}" \
  --arg candidate_lock_sha256 "${expected_candidate_lock_sha256}" \
  --arg reference_lock_sha256 "${expected_reference_lock_sha256}" '
    .revision == $reference_revision
    and .reference_kind == "paired-reference"
    and .metadata.method.pair.reference_revision == $reference_revision
    and .metadata.method.pair.candidate_revision == $candidate_revision
    and .metadata.cohort.protocol_sha256 == $protocol_sha256
    and .metadata.cohort.qualification_source_sha256 == $qualification_source_sha256
    and .metadata.cohort.qualification_module_sha256 == $qualification_module_sha256
    and .metadata.cohort.qualification_script_sha256 == $qualification_script_sha256
    and ($memory_watchdog_sha256 == "" or .metadata.cohort.memory_watchdog_sha256 == $memory_watchdog_sha256)
    and .metadata.cohort.scenario_manifest_sha256 == $scenario_manifest_sha256
    and .metadata.cohort.candidate_lock_sha256 == $candidate_lock_sha256
    and .metadata.cohort.reference_lock_sha256 == $reference_lock_sha256
  ' "${baseline}" >/dev/null; then
  echo "reference evidence does not match pinned revision, protocol, or lockfiles" >&2
  exit 1
fi

temporary=$(mktemp /tmp/rca-performance-comparison.XXXXXX)
trap 'rm -f -- "${temporary}"' EXIT
jq -L "${script_dir}" -n \
  --slurpfile baseline "${baseline}" \
  --slurpfile candidate "${candidate}" \
  --arg mode "${reference_mode}" \
  --argjson selection "${selection}" \
  --argjson windows "${windows}" '
  include "native_performance_rows";
  $baseline[0] as $base
  | $candidate[0] as $next
  | if $base.metadata.cohort != $next.metadata.cohort
      or $base.metadata.method.pair != $next.metadata.method.pair
      or $base.recorded_at != $next.recorded_at
      or ($windows and ($base.metadata.binaries != $next.metadata.binaries
        or $base.metadata.source_build != $next.metadata.source_build
        or $base.metadata.source_build_sha256 != $next.metadata.source_build_sha256))
    then error("results are not one qualification cohort")
    else .
    end
  | if ($base.rows | length) != ($next.rows | length)
    then error("scenario count mismatch")
    else .
    end
  | [
      $base.rows[] as $before
      | ($next.rows | map(select(.scenario == $before.scenario))) as $matches
      | if ($matches | length) != 1 then
          error("candidate scenario missing or duplicated: \($before.scenario)")
        else
          $matches[0] as $after
          | if $after.samples != $before.samples
              or $after.operations != $before.operations
              or $after.allocation_samples != $before.allocation_samples
              or $after.allocation_operations != $before.allocation_operations
              or $after.pairs != $before.pairs
            then error("candidate and reference workload evidence differs: \($before.scenario)")
            else native_row_comparison_v2($after; $windows; $next; $mode == "first-release-enrolment")
            end
        end
    ] as $comparisons
  | {
      schema_version: $next.schema_version,
      mode: $mode,
      compares_releases: ($mode == "release-comparison"),
      resource_provider: (if $windows then "win32-process-v1" else "darwin-time-lp" end),
      memory_metric: (if $windows then "peak_commit_bytes" else "peak_memory_footprint_bytes" end),
      resident_memory_metric: (if $windows then "peak_working_set_bytes" else "peak_resident_bytes" end),
      regression_limit: native_regression_limit,
      cohort_id: $next.metadata.cohort.id,
      aggregation: "geometric mean of order-stratified paired medians",
      baseline: {revision: $base.revision, runner: $base.runner},
      candidate: {revision: $next.revision, runner: $next.runner},
      comparisons: $comparisons,
      unexplained_regressions: [
        $comparisons[] | select(.regressed and (.accepted | not)) | .scenario
      ],
      inconclusive_scenarios: [
        $comparisons[] | select((.inconclusive_metrics | length) > 0) | .scenario
      ],
      timing_decision: $next.metadata.method.timing_decision,
      timing_rules_sha256: $next.metadata.method.timing_rules_sha256
    }
    | .control_excesses = (if $mode == "first-release-enrolment" then .unexplained_regressions else [] end)
    | if $mode == "first-release-enrolment" then .unexplained_regressions = [] else . end
    | .decision = (if (.control_excesses | length) > 0 then "control-exceeded"
      elif (.unexplained_regressions | length) > 0 then "regression"
      elif (.inconclusive_scenarios | length) > 0 then "inconclusive" else "pass" end)
    | .passed = (.decision == "pass")
    | if $selection.purpose == "historical-replay" then
        . + {purpose: $selection.purpose, subject_tag: $selection.subject_tag, reference_tag: $selection.reference_tag,
             qualifies_current_release: false, replay_passed: .passed} | del(.passed)
      else . end
' > "${temporary}"

mv "${temporary}" "${comparison}"

if (( ${#replay[@]} )); then
  echo "historical replay only: ${comparison}"
  jq -e '.qualifies_current_release == false and .replay_passed' "${comparison}" >/dev/null
  exit
fi
if ! jq -e '.passed' "${comparison}" >/dev/null; then
  jq -r '
    (if (.control_excesses | length) > 0 then
      "same-source control exceeded the limit:", (.control_excesses[] | "  \(.)") else empty end),
    (if (.unexplained_regressions | length) > 0 then
      "unexplained performance regressions:", (.unexplained_regressions[] | "  \(.)") else empty end),
    (if (.inconclusive_scenarios | length) > 0 then
      "inconclusive measurements (cannot establish the 10% limit):", (.inconclusive_scenarios[] | "  \(.)") else empty end)
  ' "${comparison}" >&2
  echo "comparison: ${comparison}" >&2
  exit 1
fi

if [[ "${reference_mode}" == first-release-enrolment ]]; then
  echo "first-release repeatability checks passed; no earlier released runtime: ${comparison}"
else
  echo "performance gate passed: ${comparison}"
fi
