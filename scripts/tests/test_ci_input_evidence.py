"""Check reuse of a prior CI receipt with simulated GitHub responses."""

import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from scripts import ci_input_evidence as evidence


class ReuseTests(unittest.TestCase):
    repo = "owner/repo"
    run_id = 42
    changed = {"crates/rca/README.md"}
    source = "a" * 64

    def setUp(self):
        self.stage = Path(self.enterContext(tempfile.TemporaryDirectory())) / "proof" / "inputs.json"
        self.receipt = {"schema": 1, "complete": True, "commit": "b" * 40,
                        "source": self.source, "paths": ["docs/used.md"]}

    def host(self, *, record=None, members=None):
        raw = json.dumps(self.receipt).encode()
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as bundle:
            for name, contents in members if members is not None else [("inputs.json", raw)]:
                bundle.writestr(name, contents)
        archive = buf.getvalue()
        item = {"id": 3, "name": "markdown-inputs-v1", "expired": False, "workflow_run": {"id": self.run_id},
                "size_in_bytes": len(archive), "digest": "sha256:" + hashlib.sha256(archive).hexdigest()}
        metadata = {"total_count": 1, "artifacts": [item | (record or {})]}
        return raw, patch.object(subprocess, "check_output", side_effect=[json.dumps(metadata).encode(), archive])

    def reuse(self):
        return evidence.reuse(self.repo, self.run_id, self.changed,
                              matches_source=lambda receipt: receipt["source"] == self.source,
                              destination=self.stage)

    def test_local_and_downloaded_receipts_use_the_same_validation(self):
        self.assertEqual(evidence.parse_receipt(json.dumps(self.receipt).encode()), self.receipt)
        for raw in (b"[]", b'{"a":1,"a":1}', b"[" * 2000, b" " * (evidence.LIMIT + 1),
                    json.dumps(self.receipt | {"commit": None}).encode(),
                    json.dumps(self.receipt | {"source": []}).encode()):
            with self.assertRaises(ValueError):
                evidence.parse_receipt(raw)

    def test_exact_run_download_preserves_original_receipt_for_the_next_push(self):
        raw, host = self.host()
        with host as get:
            self.assertTrue(self.reuse())
        self.assertEqual(self.stage.read_bytes(), raw)
        commands = [call.args[0] for call in get.call_args_list]
        self.assertIn(f"repos/{self.repo}/actions/runs/{self.run_id}/artifacts?", commands[0][-1])
        self.assertEqual(commands[1][-1], f"repos/{self.repo}/actions/artifacts/3/zip")

    def test_veto_and_stale_or_incomplete_observations_never_stage(self):
        for fields in ({"paths": ["crates/rca/README.md"]}, {"paths": ["CRATES/RCA/README.md"]},
                       {"source": "c" * 64}, {"complete": False}, {"schema": True}, {"commit": "HEAD"},
                       {"paths": ["../fixture.md"]}, {"paths": ["docs/used.md", "docs/used.md"]}):
            with self.subTest(fields=fields), patch.dict(self.receipt, fields), self.host()[1]:
                self.assertFalse(self.reuse())
                self.assertFalse(self.stage.exists())

    def test_wrong_run_expired_corrupt_or_oversize_artifact_cannot_narrow_ci(self):
        for fields in ({"workflow_run": {"id": self.run_id + 1}}, {"expired": True}, {"name": "other"},
                       {"digest": "sha256:" + "0" * 64}, {"size_in_bytes": 100_000_000}):
            with self.subTest(fields=fields), self.host(record=fields)[1]:
                self.assertFalse(self.reuse())
                self.assertFalse(self.stage.exists())
        with self.host(members=[("unexpected.json", b"{}"), ("inputs.json", b"{}")])[1]:
            self.assertFalse(self.reuse())
        with self.host(members=[("inputs.json", b" " * (2 * 1024 * 1024))])[1]:
            self.assertFalse(self.reuse())

    def test_missing_duplicate_and_unavailable_are_not_empty_evidence(self):
        for result in ({"total_count": 0, "artifacts": []}, {"total_count": 2, "artifacts": [{}, {}]}):
            with self.subTest(result=result), patch.object(subprocess, "check_output", return_value=json.dumps(result).encode()):
                self.assertFalse(self.reuse())
        with patch.object(subprocess, "check_output", side_effect=subprocess.CalledProcessError(1, "gh")):
            self.assertFalse(self.reuse())
        self.assertFalse(self.stage.exists())
