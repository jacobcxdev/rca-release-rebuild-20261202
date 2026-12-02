"""Check Windows SQLite evidence boundaries without compiling Rust."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import windows_sqlite_coverage as capture


class WindowsSqliteCoverageTests(unittest.TestCase):
    def test_cached_cargo_output_cannot_supply_fresh_path_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "checkout"
            restored = capture.new_output(root)
            (restored / "old.profraw").write_bytes(b"previous run")
            attempt = Path(directory) / "runner-temp" / "sqlite-paths-42-2"
            self.assertEqual(capture.new_output(root, attempt), attempt)
            self.assertEqual(list(attempt.iterdir()), [])
            with self.assertRaises(FileExistsError):
                capture.new_output(root, attempt)
            self.assertEqual((restored / "old.profraw").read_bytes(), b"previous run")

    def test_only_one_current_library_test_executable_is_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            binary = root / "target" / capture.TARGET / "debug" / "lib-test.exe"
            binary.parent.mkdir(parents=True)
            binary.touch()
            record = {"reason": "compiler-artifact", "manifest_path": str(root / capture.PACKAGE / "Cargo.toml"),
                      "target": {"name": "rca_sqlite", "kind": ["lib"]}, "features": ["default", "derive", "json", "rca"],
                      "profile": {"test": True}, "executable": str(binary), "filenames": [str(binary)]}
            self.assertEqual(capture.library_host([record], root), binary)
            with patch.object(capture.subprocess, "check_output", return_value=json.dumps(record).encode()) as run:
                host, args = capture.instrument_host(root, "cargo.exe", {})
            self.assertEqual(host, binary)
            self.assertEqual(args, ["cargo.exe", "rustc", "--locked", "-p", "rca-sqlite", "--all-features",
                                    "--lib", "--profile", "test", "--target", capture.TARGET,
                                    "--message-format=json-render-diagnostics", "--",
                                    "-C", "instrument-coverage", "-Z", "coverage-options=branch"])
            run.assert_called_once_with(args, cwd=root, env={})
            for records in ([], [record, record], [dict(record, features=[])],
                            [dict(record, features=["default", "derive", "rca"])],
                            [dict(record, manifest_path=str(root / "foreign.toml"))],
                            [dict(record, executable=str(root / "elsewhere.exe"))]):
                with self.subTest(records=records), self.assertRaises(ValueError):
                    capture.library_host(records, root)

    def test_export_must_have_native_hits_for_the_named_source(self):
        source = Path("connection.rs").resolve()
        def export(path, count):
            return json.dumps({"type": "llvm.coverage.json.export", "data": [{"files": [
                {"filename": str(path), "segments": [[12, 4, count, True, True, False]]}]}]}).encode()
        capture.validate_export(export(source, 1), source)
        for blob in (export(source, 0), export(source.with_name("other.rs"), 1), b"{}"):
            with self.assertRaises(ValueError):
                capture.validate_export(blob, source)
