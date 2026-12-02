"""First-release capture must not need a reference or waive a fixed budget."""

from contextlib import redirect_stderr
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import composition_runner as runner


class FirstReleaseTests(unittest.TestCase):
    def test_unknown_release_scope_is_not_replayed_as_historical_proof(self):
        with tempfile.TemporaryDirectory() as temp:
            candidate = Path(temp) / "candidate"
            candidate.mkdir()
            (candidate / "complete.json").write_text('{"qualification_scope":"partial-raw"}')
            with self.assertRaisesRegex(ValueError, "scope"):
                runner.replay_mac_first_release(candidate)

    def test_external_cargo_build_dir_cannot_turn_cold_builds_into_warm_ones(self):
        with (patch.object(sys, "platform", "darwin"),
              patch.dict(os.environ, {"CARGO_BUILD_BUILD_DIR": "/shared/warm"}),
              patch.object(runner.native_release_reference, "composition_reference",
                           return_value={"mode": "first-release-enrolment"}),
              patch.object(runner, "tool_environment", side_effect=AssertionError("reached setup"))):
            with self.assertRaisesRegex(ValueError, "Cargo build directory"):
                runner.qualify(Path("out"), Path("stage"), None, "candidate-reference")

    def test_explicit_reference_keeps_the_diagnostic_route(self):
        selection = {"mode": "first-release-enrolment"}
        self.assertFalse(runner.mac_absolute_only(selection, Path("reference"), windows=False))
        self.assertFalse(runner.mac_absolute_only(selection, None, windows=True))
        self.assertTrue(runner.mac_absolute_only(selection, None, windows=False))

    def test_complete_seal_covers_outer_monitor_outputs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            candidate = root / "candidate"
            candidate.mkdir()
            telemetry = root / "telemetry"
            telemetry.mkdir()
            log = telemetry / "telemetry.jsonl"
            log.write_text("original")
            before = runner.first_release_files(candidate)
            log.write_text("modified")
            self.assertNotEqual(before, runner.first_release_files(candidate))
            log.unlink()
            self.assertNotEqual(before, runner.first_release_files(candidate))

    def test_no_baseline_reaches_the_controller_without_a_reference_checkout(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with (
                patch.object(sys, "argv", ["qualification", str(root / "evidence")]),
                patch.object(runner, "LOCK", root / "lock"),
                patch.object(runner, "EVIDENCE_ROOT", root),
                patch.object(runner, "qualify", return_value=0) as capture,
                redirect_stderr(io.StringIO()),
            ):
                try:
                    status = runner.main()
                except SystemExit as error:
                    status = error.code
            self.assertEqual(status, 0, "the actual controller must resolve the baseline")
            self.assertIsNone(capture.call_args.args[2])

    def test_a_published_baseline_never_qualifies_one_build_alone(self):
        with (
            patch.object(sys, "platform", "darwin"),
            patch.object(runner.native_release_reference, "composition_reference",
                         return_value={"mode": "release-comparison", "revision": "a" * 40}),
        ):
            with self.assertRaisesRegex(ValueError, "published.*reference checkout"):
                runner.qualify(Path("out"), Path("stage"), None, "candidate-reference")
