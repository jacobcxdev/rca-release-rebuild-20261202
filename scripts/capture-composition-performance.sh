#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 3 ]]; then
  echo "usage: $0 <new-raw-output-directory> [verified-staged-source.json [first-release-absolute|first-release-resources]]" >&2
  exit 2
fi
capture_scope=${3:-}
if [[ $# -eq 3 && ( -z "$2" || ( "${capture_scope}" != first-release-absolute && "${capture_scope}" != first-release-resources ) ) ]]; then
  echo "first-release capture requires a verified staged source and a recognised scope" >&2
  exit 2
fi

if ! python_bin=$(command -v "${RCA_COMPOSITION_PYTHON:-python3}") \
  || ! python_bin=$("${python_bin}" -c 'import os, sys
if sys.version_info < (3, 11):
    raise SystemExit(1)
import tomllib
print(os.path.realpath(sys.executable))'); then
  echo "composition qualification requires Python 3.11 or later" >&2
  exit 1
fi

# Require the controller's live memory watchdog before any tool can compile.
"${python_bin}" "$(dirname -- "${BASH_SOURCE[0]}")/guard_cargo_memory.py" --check-owned-group

for command in awk cargo cat date dirname env file git grep jq mktemp rm rustup sed shasum stat sw_vers sysctl tail touch tr uname; do
  if ! command -v "${command}" >/dev/null 2>&1; then
    echo "required command not found: ${command}" >&2
    exit 1
  fi
done

runner_source_sha256=$(shasum -a 256 "$0" | sed 's/[[:space:]].*//')
script_dir=$(cd "$(dirname "$0")" && pwd)
source_receipt=${2:-}
zero_test_target=core_allocations
if [[ -n "${source_receipt}" ]]; then
  "${python_bin}" "${script_dir}/composition_runner.py" --check-staged-source "${source_receipt}" >/dev/null
  repo_root=$("${python_bin}" -c 'import json,sys; print(json.load(open(sys.argv[1]))["root"])' "${source_receipt}")
  revision=$("${python_bin}" -c 'import json,sys; print(json.load(open(sys.argv[1]))["revision"])' "${source_receipt}")
  zero_test_target=composition_zero
else
  repo_root=$(git rev-parse --show-toplevel)
  revision=$(git rev-parse HEAD)
fi
cd "${repo_root}"
allocation_manifest=${script_dir}/composition-allocation-workloads.tsv
evaluator=${script_dir}/composition_performance.py
if [[ -z "${source_receipt}" && -n "$(git status --porcelain=v1 --untracked-files=all)" ]]; then
  echo "composition qualification requires a clean checkout" >&2
  exit 1
fi

if [[ -n "${RUSTC_WRAPPER:-}" || -n "${RUSTC_WORKSPACE_WRAPPER:-}" ]]; then
  echo "composition qualification rejects ambient Rust compiler wrappers" >&2
  exit 1
fi
if grep -Eq '^(DIVAN_|CARGO_PROFILE_|RCA_COMPOSITION_ALLOCATION_)' < <(env); then
  echo "composition qualification rejects ambient benchmark overrides" >&2
  exit 1
fi
cargo_bin=$(rustup which --toolchain 1.100.1 cargo)
rustc_bin=$(rustup which --toolchain 1.100.1 rustc)
rustdoc_bin=$(rustup which --toolchain 1.100.1 rustdoc)
toolchain_dir=${cargo_bin%/*}
if [[ "$(${rustc_bin} --version)" != "rustc 1.100.1 (20ddd0171 2026-11-25)" \
  || "$(${cargo_bin} --version)" != "cargo 1.100.1 (3acc79c0c 2026-11-05)" \
  || "$(${rustdoc_bin} --version)" != "rustdoc 1.100.1 (20ddd0171 2026-11-25)" \
  || "${rustc_bin}" != "${toolchain_dir}/rustc" \
  || "${rustdoc_bin}" != "${toolchain_dir}/rustdoc" ]]; then
  echo "composition qualification requires the exact tools shipped with Rust 1.100.1" >&2
  exit 1
fi

export CARGO="${cargo_bin}"
export RUSTC="${rustc_bin}"
export RUSTDOC="${rustdoc_bin}"
export RUSTC_WRAPPER=
export RUSTC_WORKSPACE_WRAPPER=
export DYLD_LIBRARY_PATH="${toolchain_dir%/bin}/lib"
export PATH="${script_dir}/../target/performance-tools/bin:${toolchain_dir}:${PATH}"
if [[ "${capture_scope}" != first-release-resources ]]; then
  objcopy_bin="$(${rustc_bin} --print target-libdir)/../bin/rust-objcopy"
  if ! "${objcopy_bin}" --version >/dev/null 2>&1; then
    echo "pinned rust-objcopy must run before binary-size qualification" >&2
    exit 1
  fi
  if [[ ! -x "${script_dir}/../target/performance-tools/bin/cargo-bloat" \
    || "$(cargo bloat --version 2>/dev/null)" != "0.12.1" ]]; then
    echo "pinned cargo-bloat 0.12.1 is required under target/performance-tools" >&2
    exit 1
  fi
fi
"${python_bin}" "${evaluator}" validate-allocation-manifest \
  --manifest "${allocation_manifest}" >/dev/null

output_dir=$1
if [[ -e "${output_dir}" ]]; then
  echo "raw output directory already exists: ${output_dir}" >&2
  exit 1
fi

temporary=$(mktemp -d /tmp/rca-composition-qualification.XXXXXX)
cleanup() {
  case "${temporary}" in
    /tmp/rca-composition-qualification.*) rm -R -- "${temporary}" ;;
    *) echo "refusing to remove unexpected temporary path: ${temporary}" >&2 ;;
  esac
}
trap cleanup EXIT

mkdir -p "${output_dir}"
export CARGO_BUILD_JOBS=1
export CARGO_PROFILE_BENCH_DEBUG=false
export CARGO_PROFILE_BENCH_LTO=false
export CARGO_PROFILE_BENCH_STRIP=true

sanitize() {
  sed \
    -e "s|${repo_root}|<repo>|g" \
    -e "s|${temporary}|<tmp>|g" \
    -e "s|${toolchain_dir}|<toolchain>|g" \
    -e "s|${HOME}|<home>|g" \
    | awk '
      {
        sub(/[[:space:]]+$/, "")
        if ($0 == "") {
          pending = pending "\n"
          next
        }
        printf "%s", pending
        pending = ""
        print
      }
    '
}

capture() {
  local destination=$1
  shift
  local raw_log="${temporary}/capture.log"
  if "$@" >"${raw_log}" 2>&1; then
    sanitize <"${raw_log}" >"${destination}"
  else
    local status=$?
    sanitize <"${raw_log}" >"${destination}"
    return "${status}"
  fi
}

validate_verbose_toolchain() {
  local transcript=$1
  if ! grep -Fq 'RUSTC=<toolchain>/rustc' "${transcript}" \
    || ! grep -Fq 'RUSTDOC=<toolchain>/rustdoc' "${transcript}" \
    || grep -Fq 'RUSTC=rustc' "${transcript}" \
    || grep -Fq 'RUSTDOC=rustdoc' "${transcript}" \
    || grep -Eq '/opt/homebrew/(Cellar|opt)/rust' "${transcript}"; then
    echo "verbose Cargo transcript did not prove the pinned Rust toolchain: ${transcript}" >&2
    exit 1
  fi
}

recorded_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
{
  echo "measured_revision=${revision}"
  echo "recorded_at=${recorded_at}"
  echo "dirty_state=clean"
  echo "architecture=$(uname -m)"
  echo "machine_model=$(sysctl -n hw.model)"
  echo "cpu_model=$(sysctl -n machdep.cpu.brand_string)"
  echo "logical_cpus=$(sysctl -n hw.logicalcpu)"
  echo "memory_bytes=$(sysctl -n hw.memsize)"
  echo "os_version=$(sw_vers -productVersion)"
  echo "os_build=$(sw_vers -buildVersion)"
  if command -v pmset >/dev/null 2>&1; then
    echo "power_source=$(pmset -g batt | sed -n '1p')"
    echo "power_mode=$(pmset -g custom | sed -n '/^[[:space:]]*powermode[[:space:]]/p' | tr '\n' ';')"
  else
    echo "power_source=unavailable"
    echo "power_mode=unavailable"
  fi
  echo "cargo_version=$(${cargo_bin} --version)"
  echo "rustc_version=$(${rustc_bin} --version)"
  echo "rustdoc_version=$(${rustdoc_bin} --version)"
  echo "cargo_path=${cargo_bin}"
  echo "rustc_path=${rustc_bin}"
  echo "rustdoc_path=${rustdoc_bin}"
  if [[ "${capture_scope}" != first-release-resources ]]; then
    echo "objcopy_path=${objcopy_bin}"
    echo "objcopy_version=$(${objcopy_bin} --version | tr '\n' ';')"
  fi
  echo "dyld_library_path=${DYLD_LIBRARY_PATH}"
  echo "rustc_wrapper=disabled"
  echo "rustc_workspace_wrapper=disabled"
  echo "rustc_verbose_begin"
  "${rustc_bin}" --version --verbose
  echo "rustc_verbose_end"
  echo "rustdoc_verbose_begin"
  "${rustdoc_bin}" --version --verbose
  echo "rustdoc_verbose_end"
  if [[ "${capture_scope}" != first-release-resources ]]; then
    echo "cargo_bloat_version=$(cargo bloat --version)"
  fi
  echo "root_lock_sha256=$(shasum -a 256 Cargo.lock | sed 's/[[:space:]].*//')"
  echo "fixture_lock_sha256=$(shasum -a 256 benches/compile/Cargo.lock | sed 's/[[:space:]].*//')"
  echo "benchmark_source_sha256=$(shasum -a 256 crates/rca-core/benches/composition.rs | sed 's/[[:space:]].*//')"
  echo "scope_zero_test_source_sha256=$(shasum -a 256 crates/rca-core/src/composition/scope.rs | sed 's/[[:space:]].*//')"
  echo "combine_zero_test_source_sha256=$(shasum -a 256 crates/rca-core/src/composition/combine.rs | sed 's/[[:space:]].*//')"
  if [[ -n "${source_receipt}" ]]; then
    echo "zero_host_sha256=$(shasum -a 256 crates/rca-core/tests/composition_qualification/main.rs | sed 's/[[:space:]].*//')"
    echo "staged_source_receipt_sha256=$(shasum -a 256 "${source_receipt}" | sed 's/[[:space:]].*//')"
  fi
  echo "runner_source_sha256=${runner_source_sha256}"
  echo "allocation_manifest_sha256=$(shasum -a 256 "${allocation_manifest}" | sed 's/[[:space:]].*//')"
  echo "transcript_normalisation=paths,terminal-padding,trailing-blank-lines"
  echo "bench_profile_override=lto=false,debug=false,strip=true"
  if [[ -n "${capture_scope}" ]]; then
    echo "capture_scope=${capture_scope}"
    echo "runtime_process_repetitions=0"
    echo "runtime_expected_timing_rows=0"
    if [[ "${capture_scope}" == first-release-absolute ]]; then
      echo "runtime_policy=isolated runtime samples come from the controller"
      echo "compile_policy=clean build samples come from the controller"
    fi
  else
    echo "runtime_process_repetitions=10"
    echo "runtime_expected_timing_rows=153"
    echo "runtime_policy=ten independent full Divan processes run the same executable selected by Cargo"
    echo "compile_policy=one warm-up then five independent clean targets with one paired mtime-only incremental sample each"
  fi
  echo "zero_gate_profile=test,opt-level=1,debug=0; targeted fallback after default-profile linker SIGKILL"
  if [[ "${capture_scope}" != first-release-resources ]]; then
    echo "fixture_binary_profile=release,opt-level=3,lto=fat,codegen-units=1,panic=abort,strip=symbols"
    echo "root_binary_profile=release,opt-level=3-default,lto=fat,codegen-units=1,panic=unwind-default,strip=true"
  fi
  if [[ -z "${capture_scope}" ]]; then
    echo "symbol_profile=release with strip=false only; cargo-bloat 0.12.1 crate attribution"
  fi
  echo "monomorphisation_counter=unavailable on stable toolchain"
} | sanitize >"${output_dir}/environment.txt"

if [[ -z "${capture_scope}" ]]; then
  cat >"${output_dir}/commands.txt" <<'COMMANDS'
Runtime build: cargo bench -p rca-core --bench composition --locked -j 1 --no-run --message-format=json
Runtime samples: execute the built composition benchmark with --bench ten independent times (01 through 10)
Compile: /usr/bin/time -lp cargo check --manifest-path benches/compile/Cargo.toml -p <fixture> --locked -j 1
Symbols: cargo bloat 0.12.1 --release --locked --crates -n 20 -j 1 with strip=false
COMMANDS
fi
cat >>"${output_dir}/commands.txt" <<'COMMANDS'
Allocation: one direct execution per named scenario of the allocation-measurement benchmark binary
Zero gates: CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo test -p rca-core --test <core_allocations or staged composition_zero> --features allocation-measurement <exact-test> --locked -j 1 -- --exact --nocapture
COMMANDS
if [[ "${capture_scope}" != first-release-resources ]]; then
  echo "Binary: cargo build --release, plus cargo test --release --test app --no-run, with isolated targets" >>"${output_dir}/commands.txt"
fi

normal_build="${temporary}/normal-build.jsonl"
normal_executable=
if [[ -z "${capture_scope}" ]]; then
  "${cargo_bin}" bench -p rca-core --bench composition --locked -j 1 --no-run \
    --message-format=json >"${normal_build}"
  normal_executable=$(jq -r '
    select(.reason == "compiler-artifact" and .target.name == "composition")
    | .executable // empty
  ' "${normal_build}" | tail -1)
  if [[ ! -x "${normal_executable}" ]]; then
    echo "normal composition benchmark executable was not produced" >&2
    exit 1
  fi
  for repetition in 01 02 03 04 05 06 07 08 09 10; do
    runtime_transcript="${output_dir}/runtime-divan-${repetition}.txt"
    capture "${runtime_transcript}" "${normal_executable}" --bench
    timing_rows=$(grep -Ec '[0-9]+([.][0-9]+)? (ns|µs|ms|s)[[:space:]]+│' "${runtime_transcript}")
    if [[ "${timing_rows}" -ne 153 ]] \
      || ! grep -Fq "fastest" "${runtime_transcript}" \
      || ! grep -Fq "median" "${runtime_transcript}" \
      || ! grep -Eq 'scoped_concurrent_senders_32[[:space:]]+[0-9]' "${runtime_transcript}"; then
      echo "runtime transcript ${repetition} is incomplete or missing Divan timings" >&2
      exit 1
    fi
  done
fi

allocation_build="${temporary}/allocation-build.jsonl"
"${cargo_bin}" bench -p rca-core --bench composition --features allocation-measurement \
  --locked -j 1 --no-run --message-format=json >"${allocation_build}"
allocation_executable=$(jq -r '
  select(.reason == "compiler-artifact" and .target.name == "composition"
         and (.features | index("allocation-measurement") != null))
  | .executable // empty
' "${allocation_build}" | tail -1)
if [[ ! -x "${allocation_executable}" || "${allocation_executable}" == "${normal_executable}" ]]; then
  echo "distinct allocation benchmark executable was not produced" >&2
  exit 1
fi

capture "${output_dir}/zero-direct-scope.txt" \
  env CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_TEST_OPT_LEVEL=1 \
  "${cargo_bin}" test -p rca-core --test "${zero_test_target}" --features allocation-measurement \
  composition::scope::allocation_tests::scope_none_paths_do_not_allocate_after_warm_up \
  --locked -j 1 -- --exact --nocapture
capture "${output_dir}/zero-combine.txt" \
  env CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_TEST_OPT_LEVEL=1 \
  "${cargo_bin}" test -p rca-core --test "${zero_test_target}" --features allocation-measurement \
  composition::combine::tests::combine_all_none_widths_do_not_allocate \
  --locked -j 1 -- --exact --nocapture

while read -r scenario samples logical_operations; do
  [[ -n "${scenario}" ]] || continue
  allocation_row=$(RCA_COMPOSITION_ALLOCATION_SCENARIO="${scenario}" \
    RCA_COMPOSITION_ALLOCATION_SAMPLES="${samples}" \
    "${allocation_executable}")
  expected_prefix="scenario=${scenario} samples=${samples} logical_operations=${logical_operations} "
  if [[ "${allocation_row}" != "${expected_prefix}"* ]]; then
    echo "allocation workload output mismatch: ${scenario}" >&2
    exit 1
  fi
  printf '%s\n' "${allocation_row}" >>"${output_dir}/allocations.txt"
done <"${allocation_manifest}"

finish_capture() {
  if [[ -n "${source_receipt}" ]]; then
    "${python_bin}" "${script_dir}/composition_runner.py" --check-staged-source "${source_receipt}" >/dev/null
  fi
  echo "completed_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"${output_dir}/environment.txt"
}

if [[ "${capture_scope}" == first-release-resources ]]; then
  finish_capture
  exit 0
fi

if [[ "${capture_scope}" != first-release-absolute ]]; then
  while read -r fixture package source; do
    warm_target="${temporary}/compile/${fixture}/warm"
    capture "${output_dir}/compile-${fixture}-rustc-args.txt" \
      env CARGO_TARGET_DIR="${warm_target}" CARGO_INCREMENTAL=1 \
      "${cargo_bin}" check --manifest-path benches/compile/Cargo.toml \
      -p "${package}" --locked -j 1 -vv
    validate_verbose_toolchain "${output_dir}/compile-${fixture}-rustc-args.txt"
    : >"${output_dir}/compile-${fixture}.txt"
    for sample in 1 2 3 4 5; do
      sample_target="${temporary}/compile/${fixture}/sample-${sample}"
      echo "sample=${sample} phase=clean" >>"${output_dir}/compile-${fixture}.txt"
      capture "${temporary}/timed.txt" /usr/bin/time -lp env \
        CARGO_TARGET_DIR="${sample_target}" CARGO_INCREMENTAL=1 \
        "${cargo_bin}" check --manifest-path benches/compile/Cargo.toml \
        -p "${package}" --locked -j 1
      cat "${temporary}/timed.txt" >>"${output_dir}/compile-${fixture}.txt"
      touch "${source}"
      echo "sample=${sample} phase=incremental" >>"${output_dir}/compile-${fixture}.txt"
      capture "${temporary}/timed.txt" /usr/bin/time -lp env \
        CARGO_TARGET_DIR="${sample_target}" CARGO_INCREMENTAL=1 \
        "${cargo_bin}" check --manifest-path benches/compile/Cargo.toml \
        -p "${package}" --locked -j 1
      cat "${temporary}/timed.txt" >>"${output_dir}/compile-${fixture}.txt"
      rm -R -- "${sample_target}"
    done
    rm -R -- "${warm_target}"
  done <<'FIXTURES'
direct rca-compile-direct benches/compile/direct/src/main.rs
composed-manual rca-compile-composed-manual benches/compile/composed-manual/src/main.rs
composed-macro rca-compile-composed-macro benches/compile/composed-macro/src/main.rs
scoped rca-compile-scoped benches/compile/scoped/src/main.rs
FIXTURES
fi

fixture_binary_target="${temporary}/binary-fixtures"
capture "${output_dir}/binary-fixture-build.txt" env CARGO_TARGET_DIR="${fixture_binary_target}" \
  "${cargo_bin}" build --manifest-path benches/compile/Cargo.toml --workspace \
  --release --locked -j 1
root_binary_target="${temporary}/binary-root"
capture "${output_dir}/binary-tokio-build.txt" env CARGO_TARGET_DIR="${root_binary_target}" \
  "${cargo_bin}" build -p rca-example-composition --release --locked -j 1
app_test_build="${temporary}/app-test-build.jsonl"
env CARGO_TARGET_DIR="${root_binary_target}" "${cargo_bin}" test \
  -p rca-example-composition --test app --release --locked -j 1 \
  --no-run --message-format=json >"${app_test_build}"
app_test_executable=$(jq -r '
  select(.reason == "compiler-artifact" and .target.name == "app")
  | .executable // empty
' "${app_test_build}" | tail -1)

: >"${output_dir}/binary-sizes.txt"
record_binary() {
  local label=$1
  local binary=$2
  if [[ ! -x "${binary}" ]]; then
    echo "binary was not produced: ${label}" >&2
    exit 1
  fi
  # Cargo may succeed after its stripping helper fails; qualify the artifact itself.
  if ! "${objcopy_bin}" --strip-all "${binary}" >"${output_dir}/strip-${label}.txt" 2>&1; then
    echo "binary stripping failed: ${label}" >&2
    return 1
  fi
  {
    echo "binary=${label}"
    echo "bytes=$(stat -f '%z' "${binary}")"
    echo "sha256=$(shasum -a 256 "${binary}" | sed 's/[[:space:]].*//')"
    file -b "${binary}" | sed 's/^/identity=/'
  } >>"${output_dir}/binary-sizes.txt"
}

record_binary direct "${fixture_binary_target}/release/rca-compile-direct"
record_binary composed-manual "${fixture_binary_target}/release/rca-compile-composed-manual"
record_binary composed-macro "${fixture_binary_target}/release/rca-compile-composed-macro"
record_binary scoped "${fixture_binary_target}/release/rca-compile-scoped"
record_binary deterministic-composition-test "${app_test_executable}"
record_binary tokio-application "${root_binary_target}/release/rca-example-composition"

if [[ "${capture_scope}" != first-release-absolute ]]; then
  export CARGO_PROFILE_RELEASE_STRIP=false
  while read -r fixture package; do
    capture "${output_dir}/symbols-${fixture}.txt" env \
      CARGO_TARGET_DIR="${temporary}/symbols-fixtures" \
      cargo bloat --manifest-path benches/compile/Cargo.toml -p "${package}" \
      --bin "${package}" --release --locked --crates -n 20 -j 1
  done <<'FIXTURE_SYMBOLS'
direct rca-compile-direct
composed-manual rca-compile-composed-manual
composed-macro rca-compile-composed-macro
scoped rca-compile-scoped
FIXTURE_SYMBOLS
  capture "${output_dir}/symbols-deterministic-composition-test.txt" env \
    CARGO_TARGET_DIR="${temporary}/symbols-root" \
    cargo bloat -p rca-example-composition --test app --release --locked \
    --crates -n 20 -j 1
  capture "${output_dir}/symbols-tokio-application.txt" env \
    CARGO_TARGET_DIR="${temporary}/symbols-root" \
    cargo bloat -p rca-example-composition \
    --bin rca-example-composition --release --locked --crates -n 20 -j 1
fi

finish_capture
