#!/usr/bin/env bash
# Test consumer applications against the packaged crates before release.
# Cargo can fetch dependencies. The consumer checks run offline against a temporary registry.
# This script does not upload packages to crates.io.
# On macOS, do not run this compiler controller directly. Use CI or an isolated runner with a memory limit.
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "${repo_root}"

for required_tool in git ssh-keygen python3; do
    if ! command -v "${required_tool}" >/dev/null; then
        echo "required qualification tool unavailable: ${required_tool}" >&2
        exit 1
    fi
done
git_version=$(git --version)
if [[ ! ${git_version} =~ ^git\ version\ ([0-9]+)\.([0-9]+) ]] ||
    (( BASH_REMATCH[1] < 2 || (BASH_REMATCH[1] == 2 && BASH_REMATCH[2] < 34) )); then
    echo 'registry SSH signing requires Git 2.34 or newer' >&2
    exit 1
fi

toolchain_bin=$(dirname "${RUSTC:-$(rustup which --toolchain 1.100.1 cargo)}")
export PATH="${toolchain_bin}:${PATH}"
registry_ssh_keygen=$(command -v ssh-keygen)

package_version='0.1.0'
package_rust_version='1.100.1'
expected_rustc="rustc ${package_rust_version}"
expected_cargo="cargo ${package_rust_version}"
if [[ $(rustc --version) != "${expected_rustc}"* ]]; then
    echo "expected ${expected_rustc}" >&2
    exit 1
fi
if [[ $(cargo --version) != "${expected_cargo}"* ]]; then
    echo "expected ${expected_cargo}" >&2
    exit 1
fi

package_names=(
    rca-event-listener
    rca-event-listener-strategy
    rca-async-channel
    rca-diesel-derives
    rca-diesel
    rca-diesel-migrations
    rca-macros
    rca-dependencies
    rca-sharing
    rca-core
    rca-test
    rca-tokio
    rca-persistence
    rca
    rca-sqlite
    rust-composable-architecture
)
fixture_names=(
    downstream-long-facade
    downstream-composition
    downstream-minimal-core
    downstream-minimal-facade
    downstream-dependencies
    downstream-sharing
    downstream-ecosystem
    downstream-persistence
    downstream-file
    downstream-sqlite
    downstream-sqlite-dsl
    downstream-sqlite-rca
    packaged-examples/counter
    packaged-examples/search
    packaged-examples/timer
    packaged-examples/composition
)
fixture_manifests=()
for fixture_name in "${fixture_names[@]}"; do
    fixture_manifests+=("${repo_root}/tests/${fixture_name}/Cargo.toml")
done

registry_helper="${repo_root}/scripts/package_registry.py"
python3 "${registry_helper}" validate-fixtures \
    --version "${package_version}" \
    "${fixture_manifests[@]}"
fixture_names+=(readme-quickstart readme-keyed)

qualification_parent=${TMPDIR:-/tmp}
qualification_parent=${qualification_parent%/}
qualification_root=$(mktemp -d "${qualification_parent}/rca-package-qualification.XXXXXX")
qualification_completed=false
cleanup() {
    local status=$?
    local cleanup_status=0
    case "${qualification_root}" in
        "${qualification_parent}"/rca-package-qualification.*)
            rm -rf -- "${qualification_root}" || cleanup_status=$?
            ;;
        *)
            echo "refusing to remove unexpected path: ${qualification_root}" >&2
            cleanup_status=1
            ;;
    esac
    if (( cleanup_status != 0 )); then
        echo "failed to remove qualification directory: ${qualification_root}" >&2
    fi
    if (( status != 0 )); then
        return "${status}"
    fi
    # Bash 3 can report zero to EXIT after a fatal nounset expansion.
    if [[ ${qualification_completed} != true ]]; then
        return 1
    fi
    return "${cleanup_status}"
}
trap cleanup EXIT

# The disposable signer never enters the index/downloads or personal Git config.
# Exercise SSH signing/verification before any expensive packaging operation.
registry_signing_dir="${qualification_root}/signing"
mkdir -m 700 "${registry_signing_dir}"
"${registry_ssh_keygen}" -q -t ed25519 -N '' \
    -C 'qualification@invalid.example' -f "${registry_signing_dir}/key"
printf 'qualification@invalid.example %s\n' "$(<"${registry_signing_dir}/key.pub")" \
    > "${registry_signing_dir}/allowed-signers"
printf 'registry signing preflight\n' | "${registry_ssh_keygen}" -Y sign \
    -n git -f "${registry_signing_dir}/key" > "${registry_signing_dir}/preflight.sig"
printf 'registry signing preflight\n' | "${registry_ssh_keygen}" -Y verify \
    -n git -I 'qualification@invalid.example' \
    -f "${registry_signing_dir}/allowed-signers" -s "${registry_signing_dir}/preflight.sig"
rm -- "${registry_signing_dir}/preflight.sig"
registry_signing_config=(
    -c gpg.format=ssh
    -c "gpg.ssh.program=${registry_ssh_keygen}"
    -c "user.signingkey=${registry_signing_dir}/key"
    -c "gpg.ssh.allowedSignersFile=${registry_signing_dir}/allowed-signers"
)
registry_git() {
    env -u GIT_CONFIG -u GIT_CONFIG_PARAMETERS \
        GIT_CONFIG_COUNT=0 GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null \
        git -C "${registry_index}" "${registry_signing_config[@]}" "$@"
}

registry_index="${qualification_root}/index"
registry_downloads="${qualification_root}/downloads"
consumers_root="${qualification_root}/consumers"
facade_docs="${consumers_root}/facade-docs"
qualification_cargo_home="${qualification_root}/cargo-home"
qualification_target="${CARGO_TARGET_DIR:-${qualification_root}/target}"
package_target="${CARGO_TARGET_DIR:-${repo_root}/target}"
core_verification_root="${qualification_root}/core-verification"
mkdir -p \
    "${registry_index}" \
    "${registry_downloads}" \
    "${qualification_cargo_home}" \
    "${core_verification_root}" \
    "${consumers_root}"
for fixture_name in "${fixture_names[@]}"; do
    if [[ ${fixture_name} == readme-* ]]; then
        readme_options=()
        if [[ ${fixture_name} == readme-keyed ]]; then
            readme_options+=(--keyed)
        fi
        # Bash 3 treats an empty array as unset under nounset.
        python3 "${repo_root}/scripts/readme_quickstart.py" \
            "${repo_root}/README.md" "${consumers_root}/${fixture_name}" ${readme_options[@]+"${readme_options[@]}"}
        continue
    fi
    mkdir -p "$(dirname "${consumers_root}/${fixture_name}")"
    cp -R "${repo_root}/tests/${fixture_name}" "${consumers_root}/${fixture_name}"
    if [[ ${fixture_name} == packaged-examples/* ]]; then
        example_root="${repo_root}/examples/${fixture_name##*/}"
        cp -R "${example_root}/src" "${consumers_root}/${fixture_name}/src"
        for source_dir in tests examples; do
            if [[ -d ${example_root}/${source_dir} ]]; then
                cp -R "${example_root}/${source_dir}" "${consumers_root}/${fixture_name}/${source_dir}"
            fi
        done
    fi
done

# Package the same crates as the release workflow. Cargo orders their dependencies.
cargo package --workspace --exclude 'rca-example-*' --exclude rca-size-probe --locked --registry crates-io

package_archives=()
for package_name in "${package_names[@]}"; do
    package_archives+=(
        "${package_target}/package/${package_name}-${package_version}.crate"
    )
done

python3 "${registry_helper}" stage-archives \
    --index "${registry_index}" \
    --downloads "${registry_downloads}" \
    --version "${package_version}" \
    --rust-version "${package_rust_version}" \
    "${package_archives[@]}"

registry_git init --quiet
registry_git config user.name 'RCA Qualification'
registry_git config user.email 'qualification@invalid.example'
registry_git add .
registry_git commit --quiet --gpg-sign \
    -m 'test: staged package archives' \
    -m '- Recorded package checksums and dependency metadata for isolated registry verification.'
registry_git verify-commit HEAD
rm -- "${registry_signing_dir}/key"

python3 "${registry_helper}" write-config \
    --index "${registry_index}" \
    "${qualification_cargo_home}/config.toml"
export CARGO_HOME="${qualification_cargo_home}"
export CARGO_TARGET_DIR="${qualification_target}"
core_verification_archive="${registry_downloads}/rca-core-${package_version}.crate"
tar -xzf "${core_verification_archive}" -C "${core_verification_root}"
core_verification_manifest="${core_verification_root}/rca-core-${package_version}/Cargo.toml"
core_verification_metadata="${qualification_root}/core-metadata.json"
core_dependencies=(rca-macros rca-dependencies rca-sharing rca-event-listener rca-event-listener-strategy rca-async-channel)
registry_patch=()
for dependency_package in "${core_dependencies[@]}"; do
    registry_patch+=(
        --config "patch.crates-io.${dependency_package}.registry=\"rca-local\""
        --config "patch.crates-io.${dependency_package}.version=\"=${package_version}\""
    )
done
cargo metadata \
    --format-version 1 \
    --manifest-path "${core_verification_manifest}" \
    "${registry_patch[@]}" \
    > "${core_verification_metadata}"
for dependency_package in "${core_dependencies[@]}"; do
    python3 "${registry_helper}" validate-registry-source \
        --metadata "${core_verification_metadata}" \
        --package "${dependency_package}" \
        --registry-index "file://${registry_index}"
done
export CARGO_NET_OFFLINE=true
cargo check \
    --manifest-path "${core_verification_manifest}" \
    --locked \
    --offline \
    --all-targets \
    --all-features \
    "${registry_patch[@]}"

unset CARGO_NET_OFFLINE
python3 "${repo_root}/scripts/facade_doc_examples.py" "${facade_docs}" --registry rca-local
facade_manifests=("${facade_docs}"/consumer-*/Cargo.toml)
cargo generate-lockfile --manifest-path "${facade_docs}/Cargo.toml"
cargo fetch --locked --manifest-path "${facade_docs}/Cargo.toml"
select_consumer() {
    consumer_manifest="${consumers_root}/${fixture_name}/Cargo.toml"
    consumer_registry_patch=()
    if [[ ${fixture_name} == readme-* ]]; then
        # Preserve the literal manifest; only redirect the unpublished package's source.
        consumer_registry_patch=(
            --config 'patch.crates-io.rca.registry="rca-local"'
            --config "patch.crates-io.rca.version=\"=${package_version}\""
        )
    fi
}
verify_sqlite_tests() {
    local command=(cargo test --manifest-path "${consumer_manifest}" --locked --offline)
    local host name run_log="${qualification_root}/sqlite-tests.log"
    for host in schema_inspection online_backup; do
        "${command[@]}" --color never --test "${host}" -- --list 2>&1 | tee "${qualification_root}/${host}.list"
    done
    # Run the full consumer suite once, including any additional test targets.
    "${command[@]}" --color never -- --format pretty --color never 2>&1 | tee "${run_log}"
    while read -r host name; do
        if ! grep -Fxq "${name}: test" "${qualification_root}/${host}.list"; then
            echo "missing packaged test: ${host}::${name}" >&2
            exit 1
        fi
        # A passing namesake from another executable is not evidence for this one.
        if ! awk -v name="${name}" '
            NR == FNR { if ($1 == "Running") executable = $0; next }
            $1 == "Running" || $1 == "Doc-tests" { selected = ($0 == executable) }
            selected && $0 == "test " name " ... ok" { passed = 1 }
            END { exit !passed }
        ' "${qualification_root}/${host}.list" "${run_log}"; then
            echo "packaged test did not pass: ${host}::${name}" >&2
            exit 1
        fi
    done <<'EXPECTED'
schema_inspection schema_retains_key_order_generated_fields_and_null_violation_rowids
schema_inspection assert_results_first_including_dml_and_check_diagnostic_shape_separately
online_backup a_writer_commits_between_steps_and_a_closed_owner_restores_to_a_new_path
online_backup cancellation_and_destination_failures_publish_no_partial_backup
EXPECTED
}

for fixture_name in "${fixture_names[@]}"; do
    select_consumer
    cargo generate-lockfile --manifest-path "${consumer_manifest}" ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
    cargo fetch --manifest-path "${consumer_manifest}" --locked ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
done

export CARGO_NET_OFFLINE=true
facade_metadata="${qualification_root}/facade-metadata.json"
cargo metadata --format-version 1 --locked --offline --manifest-path "${facade_docs}/Cargo.toml" > "${facade_metadata}"
python3 "${registry_helper}" validate-consumer-source --metadata "${facade_metadata}" \
    --version "${package_version}" --registry-index "file://${registry_index}"
# Test each facade and feature set separately. A workspace-wide test unifies their features.
for facade_manifest in "${facade_manifests[@]}"; do
    cargo test --locked --offline --doc --manifest-path "${facade_manifest}"
done
for fixture_name in "${fixture_names[@]}"; do
    echo "verifying registry consumer: ${fixture_name}"
    select_consumer
    consumer_metadata="${qualification_root}/consumer-metadata.json"
    cargo metadata --format-version 1 --manifest-path "${consumer_manifest}" --locked --offline ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"} > "${consumer_metadata}"
    python3 "${registry_helper}" validate-consumer-source \
        --metadata "${consumer_metadata}" --version "${package_version}" \
        --registry-index "file://${registry_index}"
    if [[ ${fixture_name} == downstream-* && ${fixture_name} != downstream-long-facade && ${fixture_name} != downstream-composition ]]; then
        cargo tree --manifest-path "${consumer_manifest}" --locked --offline --edges normal
    fi
    if [[ ${fixture_name} == downstream-file ]]; then
        for optional_package in rca-persistence tokio tempfile; do
            cargo tree --manifest-path "${consumer_manifest}" --locked --offline --edges normal --invert "${optional_package}"
        done
    fi
    cargo check --manifest-path "${consumer_manifest}" --locked --offline ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
    if [[ ${fixture_name} == downstream-long-facade ]]; then
        # --all-features alone selects only the consumer's own features.
        cargo check --manifest-path "${consumer_manifest}" --locked --offline \
            --features rust-composable-architecture/diagnostics,rust-composable-architecture/futures-stream,rust-composable-architecture/local,rust-composable-architecture/macros,rust-composable-architecture/test-util,rust-composable-architecture/tokio
    fi
    cargo clippy --manifest-path "${consumer_manifest}" --all-targets --locked --offline \
        ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"} -- -D warnings
    if [[ ${fixture_name} == downstream-sqlite ]]; then
        verify_sqlite_tests
    else
        cargo test --manifest-path "${consumer_manifest}" --locked --offline ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
    fi
    cargo run --manifest-path "${consumer_manifest}" --locked --offline ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
    if [[ ${fixture_name} == packaged-examples/composition ]]; then
        # The workspace runs their unit tests. Run the entry points from the recipe guides too.
        for recipe in authorisation named_operations owned_importer uploader; do
            cargo run --manifest-path "${consumer_manifest}" --locked --offline --example "${recipe}"
        done
    fi
    if [[ ${fixture_name} == downstream-sqlite ]]; then
        for sqlite_mode in derived-model json derived-model,json; do
            cargo metadata --format-version 1 --manifest-path "${consumer_manifest}" --locked --offline \
                --features "${sqlite_mode}" > "${consumer_metadata}"
            python3 "${registry_helper}" validate-consumer-source --sqlite-mode "${sqlite_mode}" \
                --metadata "${consumer_metadata}" --version "${package_version}" --registry-index "file://${registry_index}"
            cargo run --manifest-path "${consumer_manifest}" --locked --offline --features "${sqlite_mode}"
        done
    fi
    if [[ ${fixture_name} == downstream-ecosystem ]]; then
        cargo run --release --manifest-path "${consumer_manifest}" --locked --offline \
            ${consumer_registry_patch[@]+"${consumer_registry_patch[@]}"}
    fi
done

echo "packaged downstream qualification passed: ${#package_names[@]} archives, ${#fixture_names[@]} consumers, ${#facade_manifests[@]} facade doctest packages"
qualification_completed=true
