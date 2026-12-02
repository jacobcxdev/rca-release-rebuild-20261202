"""Check which numerical replay each command runs and what it reports to the operator."""

from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import composition_runner as mac
import composition_windows_absolute as windows


class AllocationReplayCliTests(unittest.TestCase):
    measured = "a" * 40
    merged = "b" * 40

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.seal = self.root / "result.json"
        self.seal.write_bytes(b"original Windows report")
        self.digest = hashlib.sha256(self.seal.read_bytes()).hexdigest()
        self.mac_args = ["--verify-first-release-absolute", str(self.root)]
        self.win_args = ["replay", str(self.root), "--revision", self.measured, "--sha256", self.digest]

    def invoke(self, main, args):
        output, error = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", ["qualification", *args]), redirect_stdout(output), redirect_stderr(error):
            try:
                status = main()
            except SystemExit as exit_:  # argparse rejects invalid subcommand options.
                status = exit_.code
        return status, output.getvalue(), error.getvalue()

    def test_mac_keeps_an_unqualified_result_without_merge_metadata(self):
        report = {"candidate_revision": self.measured, "passed": False, "failed_budgets": ["allocation"]}
        with patch.object(mac, "replay_mac_first_release", return_value=report) as replay, \
                patch.object(mac, "replay_merge_allocations") as reuse:
            status, output, error = self.invoke(mac.main, self.mac_args)
        self.assertEqual((status, json.loads(output), error), (1, report, ""))
        replay.assert_called_once_with(self.root / "candidate")
        reuse.assert_not_called()

    def test_mac_reuses_only_the_fixed_resource_replay(self):
        report = {"candidate_revision": self.measured, "passed": True, "failed_budgets": []}
        binding = {"measured_revision": self.measured, "release_revision": self.merged}

        def reuse(measured, merged, tag, receipt, protocol, replay):
            self.assertEqual((measured, merged, tag), (self.measured, self.merged, "v0.1.0"))
            self.assertEqual((receipt, protocol), (self.root / "candidate/sources/subject.json", mac.CURRENT_PROTOCOL))
            return replay(), binding

        with patch.object(mac, "read", return_value=self.measured), \
                patch.object(mac, "verify_first_release_resources", return_value=report) as replay, \
                patch.object(mac, "replay_merge_allocations", side_effect=reuse):
            status, output, error = self.invoke(mac.main, [*self.mac_args, "--reuse-for", self.merged,
                                                           "--replay-release", "v0.1.0"])
        self.assertEqual((status, json.loads(output), error), (0, report | binding, ""))
        replay.assert_called_once_with(self.root / "candidate")

    def test_windows_preserves_the_seal_and_separate_guard_in_both_modes(self):
        report = {"scope": "windows-first-release-fixed-allocations", "passed": True,
                  "outer_guard": "requires-separate-operator-receipt"}
        binding = {"measured_revision": self.measured, "release_revision": self.merged}

        def reuse(measured, merged, tag, receipt, protocol, replay):
            self.assertEqual((measured, merged, tag), (self.measured, self.merged, None))
            self.assertEqual((receipt, protocol), (self.root / "source.json", mac.WINDOWS_PROTOCOL))
            return replay(), binding

        for options in ([], ["--reuse-for", self.merged]):
            with self.subTest(options=options), patch.object(windows, "replay_first", return_value=report) as replay, \
                    patch.object(mac, "replay_merge_allocations", side_effect=reuse) as check:
                status, output, error = self.invoke(windows.main, self.win_args + options)
                expected = {**report, "sha256": self.digest, **(binding if options else {})}
                self.assertEqual((status, json.loads(output), error), (0, expected, ""))
                replay.assert_called_once_with(self.root, self.measured, self.digest)
                self.assertEqual(check.call_count, int(bool(options)))

    def test_changed_windows_report_cannot_emit_a_merge_binding(self):
        self.seal.write_bytes(b"changed after recording the digest")
        with patch.object(mac, "replay_merge_allocations", side_effect=lambda *args: (args[-1](), {})):
            status, output, error = self.invoke(windows.main, [*self.win_args, "--reuse-for", self.merged])
        self.assertNotEqual(status, 0)
        self.assertFalse(output)
        self.assertIn("seal", error)

    def test_merge_reuse_is_not_a_capture_or_a_relative_performance_comparison(self):
        for main, args in ((mac.main, [str(self.root)]),
                           (mac.main, ["--verify-experimental-rank", str(self.root)]),
                           (windows.main, ["capture", str(self.root)])):
            with self.subTest(args=args), patch.object(mac, "replay_merge_allocations") as reuse:
                status, output, error = self.invoke(main, args + ["--reuse-for", self.merged])
                self.assertNotEqual(status, 0)
                self.assertFalse(output)
                self.assertIn("--reuse-for", error)
                reuse.assert_not_called()
