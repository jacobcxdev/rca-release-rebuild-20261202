"""Exercise the canonical runner check without building or collecting samples."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
QUALIFIER = REPO_ROOT / "scripts" / "qualify-performance.sh"
sys.path[:0] = [str(REPO_ROOT / "scripts"), str(Path(__file__).resolve().parent)]
import guard_cargo_memory as guard  # noqa: E402 -- standalone tooling
from test_guard_cargo_memory import FakeProbe  # noqa: E402

# Each replacement supplies one external preflight observation. The first
# toolchain lookup stops execution, before any build or native capture can run.
PREFLIGHT = r"""
git() {
    case "$*" in
        *--show-toplevel*) printf '%s\n' "$RCA_TEST_ROOT" ;;
        *status*) return 0 ;;
        *) printf 'unexpected git probe: %s\n' "$*" >&2; return 98 ;;
    esac
}
uname() {
    case "$1" in -s) printf 'Darwin\n' ;; -m) printf 'arm64\n' ;; esac
}
pgrep() {
    if [[ -n "${RCA_TEST_PGREP_ERROR:-}" ]]; then return "$RCA_TEST_PGREP_ERROR"; fi
    local name=${RCA_TEST_PROCESS_IMAGE##*/}
    [[ "$1" == -xl ]] || return 98
    if ! printf '%s\n' "$name" | grep -Exq -- "$2"; then return 1; fi
    printf '123 %s\n' "$name"
}
ps() {
    case "$*" in
        "-ww -p 123 -o comm=") printf '%s\n' "$RCA_TEST_PROCESS_IMAGE" ;;
        "-ww -p 123 -o args=") printf '%s\n' "$RCA_TEST_PROCESS_ARGS" ;;
        *) return 98 ;;
    esac
}
python3() {
    if [[ "$1" == "-B" && "${2##*/}" == "runner_profile.py" && "$3" == "macos" ]]; then
        printf '%s\n' "$RCA_TEST_PROFILE"
    else
        command python3 "$@"
    fi
}
sysctl() {
    case "$2" in
        hw.model) printf 'test-machine\n' ;;
        machdep.cpu.brand_string) printf 'test-cpu\n' ;;
        hw.logicalcpu) printf '8\n' ;;
        hw.memsize) printf '17179869184\n' ;;
        *) return 98 ;;
    esac
}
sw_vers() {
    case "$1" in
        -productVersion) printf '%s\n' "$RCA_TEST_OS_VERSION" ;;
        -buildVersion) printf '%s\n' "$RCA_TEST_OS_BUILD" ;;
        *) return 98 ;;
    esac
}
pmset() {
    case "$2" in
        batt) printf "Now drawing from 'AC Power'\n" ;;
        custom) printf 'AC Power:\n powermode 2\n' ;;
        *) return 98 ;;
    esac
}
rustup() {
    printf 'cohort accepted; stopped before toolchain lookup\n' >&2
    return 91
}
xcrun() { return 98; }
export -f git uname pgrep ps python3 sysctl sw_vers pmset rustup xcrun
exec bash "$RCA_TEST_QUALIFIER" "$RCA_TEST_ROOT/candidate.json" \
    "$RCA_TEST_ROOT" "$RCA_TEST_ROOT/reference.json"
"""


class CanonicalPerformanceCohortTests(unittest.TestCase):
    def preflight(self, version, build, runner=None, memory_limit_bytes=8 * 1024**3, host_change=None,
                  process=("", ""), pgrep_error=""):
        with tempfile.TemporaryDirectory(prefix="rca-cohort-test-") as directory:
            environment = dict(os.environ)
            for name in ("RCA_PERF_RUNNER", "RCA_QUALIFY_ALLOCATIONS", "RCA_DHAT_FILE"):
                environment.pop(name, None)
            environment.update(
                RCA_TEST_PROFILE=json.dumps(dict(native_runner="test-runner", host={
                    "architecture": "arm64", "machine_model": "test-machine", "cpu_model": "test-cpu",
                    "logical_cpus": "8", "memory_bytes": "17179869184", **(host_change or {}),
                })),
                RCA_TEST_ROOT=directory,
                RCA_TEST_QUALIFIER=str(QUALIFIER),
                RCA_TEST_OS_VERSION=version,
                RCA_TEST_OS_BUILD=build,
                RCA_TEST_PROCESS_IMAGE=process[0],
                RCA_TEST_PROCESS_ARGS=process[1],
                RCA_TEST_PGREP_ERROR=pgrep_error,
                RCA_MAC_MEMORY_GUARD_RECEIPT=str(Path(directory) / "memory.json"),
            )
            environment.pop("RCA_MAC_MEMORY_LIMIT_BYTES", None)
            if memory_limit_bytes is not None:
                environment["RCA_MAC_MEMORY_LIMIT_BYTES"] = str(memory_limit_bytes)
            if runner is not None:
                environment["RCA_PERF_RUNNER"] = runner
            environment["PATH"] = str(Path(sys.executable).parent) + os.pathsep + environment["PATH"]
            root = Path(directory)
            with (root / "stdout").open("w+") as stdout, (root / "stderr").open("w+") as stderr, \
                    patch.object(guard, "LOCK_PATH", root / "memory.lock"):
                receipt = guard.run_guarded(["bash", "-c", PREFLIGHT], cwd=REPO_ROOT,
                                            env=environment, probe=FakeProbe(), timeout=5,
                                            stdout=stdout, stderr=stderr)
                stdout.seek(0)
                stderr.seek(0)
                return subprocess.CompletedProcess([], receipt["returncode"], stdout.read(), stderr.read())

    def test_installed_macos27_cohort_reaches_the_pinned_toolchain_check(self):
        result = self.preflight("27.0", "26A428")
        self.assertEqual(result.returncode, 91, result.stderr)
        self.assertIn("cohort accepted; stopped before toolchain lookup", result.stderr)

    def test_only_benchmark_processes_block_collection(self):
        for image, arguments, blocked in (
            ("/Applications/An Editor", "/Applications/An Editor --data /tmp/runtime --note cargo bench", False),
            ("/bin/cargo", "/bin/cargo check --manifest-path /tmp/runtime", False),
            ("/target/release/runtime", "/target/release/runtime --list", True),
            ("/target/release/deps/qualification-1a2b", "/target/release/deps/qualification-1a2b dispatch/1", True),
            ("/tools/bin/cargo", "/tools/bin/cargo bench --locked", True),
            ("/Build Tools/bin/cargo", "/Build Tools/bin/cargo bench --locked", True),
            ("/bin/cargo", "cargo +1.100.1 bench --locked", True),
            ("/tools/rustup", "/tools/rustup run 1.100.1 cargo bench --locked", True),
        ):
            with self.subTest(arguments=arguments):
                result = self.preflight("27.0", "26A428", process=(image, arguments))
                self.assertEqual(result.returncode, 1 if blocked else 91, result.stderr)
                self.assertEqual("another RCA benchmark" in result.stderr, blocked)

    def test_process_listing_error_stops_before_collection(self):
        result = self.preflight("27.0", "26A428", pgrep_error="2")
        self.assertNotEqual(result.returncode, 91)
        self.assertIn("could not inspect", result.stderr)

    def test_selected_cap_reaches_preflight_but_missing_or_invalid_caps_do_not(self):
        for cap in (1024**3, 2 * 1024**3, 8 * 1024**3):
            with self.subTest(cap=cap):
                self.assertEqual(self.preflight("27.0", "26A428", memory_limit_bytes=cap).returncode, 91)
        for cap in (None, 0, -1, 1024**3 + 1, 9 * 1024**3, "9" * 50, "02147483648"):
            with self.subTest(cap=cap):
                result = self.preflight("27.0", "26A428", memory_limit_bytes=cap)
                self.assertEqual(result.returncode, 1)
                self.assertIn("one-through-eight-GiB", result.stderr)
                self.assertNotIn("cohort accepted", result.stderr)

    def test_other_os_cohorts_stop_before_any_build(self):
        for version, build in (("26.0", "25A354"), ("28.0", "27A100")):
            with self.subTest(version=version):
                result = self.preflight(version, build)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("host does not match pinned runner", result.stderr)
                self.assertNotIn("cohort accepted", result.stderr)

    def test_different_hardware_stops_before_any_build(self):
        for field in ("architecture", "machine_model", "cpu_model", "logical_cpus", "memory_bytes"):
            with self.subTest(field=field):
                result = self.preflight("27.0", "26A428", host_change={field: "different"})
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("host does not match pinned runner", result.stderr)

    def test_old_runner_identity_cannot_label_the_current_host(self):
        result = self.preflight(
            "27.0", "26A428", "another-runner"
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "runner must be pinned to test-runner",
            result.stderr,
        )
        self.assertNotIn("cohort accepted", result.stderr)


if __name__ == "__main__":
    unittest.main()
