"""Reject changed evidence and the wrong release policy before reading measurements."""

import hashlib
import json
from pathlib import Path, PureWindowsPath
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
import composition_windows_absolute as absolute
from scripts.tests import test_composition_performance as fixtures


class WindowsFirstReplayTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.revision = "a" * 40
        self.source = {"mode": "first-release-enrolment", "revision": self.revision,
                       "tree": "b" * 40, "lock_sha256": "c" * 64}
        self.selection = self.enterContext(
            patch("native_release_reference.composition_reference", return_value=self.source)
        )
        self.report = self.directory / "result.json"
        self.report.write_text(json.dumps({"subject_revision": self.revision}), encoding="utf-8")
        self.seal = hashlib.sha256(self.report.read_bytes()).hexdigest()

    def assert_refused(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            absolute.replay_first(self.directory, self.revision, self.seal)

    def test_modified_result_does_not_match_external_seal(self):
        self.report.write_bytes(self.report.read_bytes() + b"\n")
        self.assert_refused("seal")
        self.selection.assert_not_called()

    def test_missing_external_seal_cannot_use_result_itself_as_proof(self):
        self.seal = ""
        self.assert_refused("seal")
        self.selection.assert_not_called()

    def test_later_release_cannot_use_candidate_only_replay(self):
        self.selection.return_value = {**self.source, "mode": "release-comparison", "revision": "d" * 40}
        self.assert_refused("prior released runtime")
        self.selection.assert_called_once_with(self.revision)

    def test_enrolled_candidate_must_match_requested_revision(self):
        self.selection.return_value = {**self.source, "revision": "d" * 40}
        self.assert_refused("revision")
        self.selection.assert_called_once_with(self.revision)


class WindowsFirstProcessTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.original = PureWindowsPath("C:/capture")
        self.protocol = absolute.evidence.load_protocol(absolute.runner.WINDOWS_PROTOCOL)
        self.tools = {"compiler_telemetry": self.protocol["compiler_telemetry"]}
        rel = "raw/zero-direct_scope.txt"
        root = PureWindowsPath("C:/source-subject")
        cmd = [str(root / "scope.exe"), "--exact", absolute.ZERO_TESTS["direct_scope"]]
        self.jobs = [(rel, cmd, root, "runtime", None)]
        resource = fixtures.WindowsPairedProtocolTests.resources()
        path = self.directory / rel
        path.parent.mkdir()
        path.write_text("test result: ok. 1 passed; 0 failed\n")
        path.with_suffix(".resources.json").write_text(json.dumps(resource))
        self.journal = self.directory / "telemetry/processes.jsonl"
        self.journal.parent.mkdir()
        common = {"recorded_at": "2026-12-02T02:00:00Z", "destination": str(self.original / rel),
                  "job_memory_limit_bytes": self.protocol["process_memory_limit_bytes"]}
        self.start = {**common, "phase": "start", "monotonic": 2, "command": cmd, "cwd": str(root),
                      "command_kind": "runtime", "timeout_seconds": self.protocol["process_timeout_seconds"],
                      "target": None, "incremental": None, "compiler_telemetry": None}
        self.end = {**common, "phase": "finish", "monotonic": 3, "returncode": 0,
                    "process_receipt": resource["process_receipt"]}

    def check(self, final_host=4):
        self.journal.write_text("\n".join(map(json.dumps, (self.start, self.end))))
        absolute._check_fixed_jobs(self.directory, self.protocol, self.original, self.jobs,
                                   self.tools, [1, final_host])

    def test_each_process_event_requires_its_timestamp(self):
        self.check()
        for event in (self.start, self.end):
            with self.subTest(phase=event["phase"]), patch.dict(event):
                del event["recorded_at"]
                with self.assertRaisesRegex(ValueError, "timestamp"):
                    self.check()

    def test_final_host_check_cannot_precede_last_process_exit(self):
        self.check()
        with self.assertRaisesRegex(ValueError, "final.host|host.*before|host.*preced"):
            self.check(final_host=2.5)
