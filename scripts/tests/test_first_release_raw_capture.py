"""Exercise the raw capture's first-release command selection without a compiler."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "capture-composition-performance.sh"


class FirstReleaseRawCaptureTests(unittest.TestCase):
    def test_first_release_requires_a_staged_source_and_the_real_guard(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / "raw"
            env = {**os.environ, "RCA_COMPOSITION_PYTHON": sys.executable}
            env.pop("RCA_MAC_MEMORY_GUARD_PID", None)
            for mode in ("first-release-absolute", "first-release-resources"):
                with self.subTest(mode=mode):
                    denied = subprocess.run(
                        ["bash", str(SCRIPT), str(output), "", mode],
                        env=env, capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(denied.returncode, 2)
                    self.assertIn("staged source", denied.stderr)
                    guarded = subprocess.run(
                        ["bash", str(SCRIPT), str(output), str(Path(root) / "source.json"), mode],
                        env=env, capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(guarded.returncode, 125)
                    self.assertIn("memory-guarded controller", guarded.stderr)
                    self.assertFalse(output.exists())

    def test_first_build_uses_allocation_instrumentation_only_in_first_release_mode(self):
        # Stop at the first real Cargo invocation. No compiler or watchdog runs.
        source = SCRIPT.read_text()
        body = source[source.index("normal_build="):source.index("allocation_executable=")]
        with tempfile.TemporaryDirectory() as root:
            cargo = Path(root) / "cargo"
            cargo.write_text('#!/bin/sh\nprintf "%s\\n" "$@" >"$ARGS_LOG"\nexit 77\n')
            cargo.chmod(0o755)
            log = Path(root) / "arguments"
            for mode, expected in (("first-release-absolute", True), ("first-release-resources", True), ("", False)):
                with self.subTest(mode=mode):
                    result = subprocess.run(
                        ["bash", "-eu", "-c", body], capture_output=True, text=True,
                        env={**os.environ, "temporary": root, "cargo_bin": str(cargo),
                             "capture_scope": mode, "ARGS_LOG": str(log)},
                    )
                    self.assertEqual(result.returncode, 77, result.stderr)
                    self.assertEqual("allocation-measurement" in log.read_text().splitlines(), expected)

    def test_first_release_proceeds_from_allocations_to_sizes_without_another_timing_run(self):
        source = SCRIPT.read_text()
        body = source.split('done <"${allocation_manifest}"', 1)[1].split("root_binary_target=", 1)[0]
        for mode, expected in (("first-release-absolute", "binary-fixture-build.txt"),
                               ("", "compile-direct-rustc-args.txt")):
            with self.subTest(mode=mode):
                result = subprocess.run(
                    ["bash", "-eu", "-c", 'capture() { echo "${1##*/}"; exit 77; }\n' + body],
                    env={**os.environ, "temporary": "/unused", "output_dir": "/unused",
                         "cargo_bin": "/unused", "capture_scope": mode}, text=True, capture_output=True,
                )
                self.assertEqual(result.returncode, 77, result.stderr)
                self.assertEqual(result.stdout.strip(), expected)

    def test_resource_only_capture_finishes_after_allocations_without_building_sizes(self):
        source = SCRIPT.read_text()
        body = source.split('done <"${allocation_manifest}"', 1)[1]
        with tempfile.TemporaryDirectory() as root:
            result = subprocess.run(
                ["bash", "-eu", "-c", 'capture() { echo "unexpected build"; exit 77; }\n' + body],
                cwd=root, env={**os.environ, "temporary": root, "output_dir": root, "cargo_bin": "/unused",
                               "capture_scope": "first-release-resources", "source_receipt": "staged.json",
                               "python_bin": "/bin/echo", "script_dir": "/unused"}, text=True, capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertRegex((Path(root) / "environment.txt").read_text(), r"^completed_at=")
            self.assertFalse((Path(root) / "binary-sizes.txt").exists())
            (Path(root) / "environment.txt").unlink()
            failed = subprocess.run(
                ["bash", "-eu", "-c", body], cwd=root,
                env={**os.environ, "output_dir": root, "capture_scope": "first-release-resources",
                     "source_receipt": "changed.json", "python_bin": "/usr/bin/false", "script_dir": "/unused"},
                text=True, capture_output=True,
            )
            self.assertNotEqual(failed.returncode, 0)
            self.assertFalse((Path(root) / "environment.txt").exists())
