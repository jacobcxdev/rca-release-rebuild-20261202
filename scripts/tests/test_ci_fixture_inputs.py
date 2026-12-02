"""Replay a PR edit through the selector, a real fixture reader, and the required gate."""

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import unittest
from unittest.mock import patch

from scripts import ci_input_evidence, ci_observe_inputs, ci_publications, ci_scope
from scripts.tests import test_ci_scope


README = "crates/rust-composable-architecture/README.md"
CONSUMER = """from pathlib import Path
import unittest

class Cases(unittest.TestCase):
    def test_cases(self):
        cases = list(Path("tests/cases").glob("*.md"))
        self.assertTrue(cases)
        for case in cases:
            self.assertEqual(case.read_text(), "pass", f"bad fixture: {case}")
"""


class FixtureRoutingTests(unittest.TestCase):
    def setUp(self):
        self.jobs = test_ci_scope.RequiredGateTests.jobs()
        command = next(step["run"] for step in self.jobs["quality"]["steps"]
                       if step.get("name") == "Test documentation lint enforcement")
        self.test_command = shlex.split(command)
        self.repo = test_ci_scope.ScopeTests()
        self.addCleanup(self.repo.doCleanups)
        self.repo.setUp()
        self.repo.git("checkout", "-qb", "topic")
        self.previous = self.repo.commit("fixture reader and healthy case",
                                         ("scripts/tests/test_documentation_lints.py", CONSUMER),
                                         ("tests/cases/first.md", "pass"),
                                         (README, "See [rca](../rca/README.md)."))

    def consume(self):
        return subprocess.run(self.test_command, capture_output=True, text=True,
                              env=os.environ | {"PYTHONDONTWRITEBYTECODE": "1"})

    def receipt(self, paths):
        if sys.platform == "linux":
            output = Path(".git/reader-inputs.json")
            with patch.dict(os.environ, PYTHONDONTWRITEBYTECODE="1"):
                self.assertEqual(ci_observe_inputs.observe(output, self.test_command), 0)
            raw = output.read_bytes()
            self.assertEqual(ci_input_evidence.parse_receipt(raw)["paths"], sorted(paths))
            return raw
        # The GH runner uses Linux. On other systems, replay its receipt format.
        self.assertEqual(self.consume().returncode, 0)
        return json.dumps({"schema": 1, "complete": True, "commit": self.previous,
                           "source": ci_publications.source_identity(self.previous),
                           "paths": sorted(paths)}).encode()

    def route(self, path, content, reads=("tests/cases/first.md",)):
        raw = self.receipt(reads)
        head = self.repo.commit("candidate", (path, content))
        self.repo.git("checkout", "-q", "main")
        self.repo.git("merge", "--no-ff", "-qm", "PR test merge", head)
        base = self.repo.base
        event = {"number": 1, "action": "synchronize", "before": self.previous,
                 "pull_request": {"base": {"sha": base, "ref": "main"},
                                  "head": {"sha": head, "ref": "topic", "repo": {"full_name": "owner/rca"}}}}
        # Supply a simulated passing run and its receipt. The selector checks
        # the Git changes, receipt schema, source identity, and path overlap.
        with patch.object(ci_scope, "green", side_effect=lambda _w, _r, sha, *_: 41 if sha == self.previous else None), \
             patch.object(ci_input_evidence, "download", return_value=raw) as download, \
             patch.dict(os.environ, RUNNER_TEMP=str(Path(".git/runner").resolve())):
            result = ci_scope.select("ci.yml", "owner/rca", "pull_request", "refs/pull/1/merge", event,
                                     self.repo.git("rev-parse", "HEAD"))
            if path == README:
                download.assert_called_once_with("owner/rca", 41)
            return result

    def gate_passes(self, mode, reader):
        # Hold unrelated checks green. Only the fixture reader can fail here.
        selected = {"scope", "documentation", "supply-chain"}
        if mode == "full":
            selected = set(self.jobs["required"]["needs"]) - {"task-fold-instructions"}
        elif mode == "readme":
            selected.add("packaged-downstream")
        results = {name: {"result": "success" if name in selected else "skipped"}
                   for name in self.jobs["required"]["needs"]}
        self.assertEqual(self.jobs["quality"]["if"], "needs.scope.outputs.mode == 'full'")
        if mode == "full":
            results["quality"]["result"] = "success" if reader.returncode == 0 else "failure"
        results["scope"]["outputs"] = {"mode": mode}
        env = os.environ | {"RESULTS": json.dumps(results), "PROFILE": "false"}
        command = self.jobs["required"]["steps"][0]["run"]
        return subprocess.run(["bash", "-c", command], env=env, capture_output=True).returncode == 0

    def assert_bad_case_fails_ci(self, path):
        mode, _ = self.route(path, "bad")
        reader = self.consume()
        self.assertIn(f"bad fixture: {path}", reader.stderr)
        self.assertNotEqual(reader.returncode, 0)
        self.assertFalse(self.gate_passes(mode, reader), f"{mode} passed despite {reader.stderr.strip()}")

    def test_edit_bad_unmarked_fixture_fails_ci(self):
        self.assert_bad_case_fails_ci("tests/cases/first.md")

    def test_add_bad_unmarked_fixture_fails_ci(self):
        self.assert_bad_case_fails_ci("tests/cases/new.md")

    def test_valid_fixture_passes_full_ci(self):
        mode, _ = self.route("tests/cases/new.md", "pass")
        self.assertEqual(mode, "full")
        self.assertTrue(self.gate_passes(mode, self.consume()))

    def test_readme_link_reuses_green_code_and_selects_packages(self):
        mode, reused = self.route(README, "See [rca](https://crates.io/crates/rca).")
        self.assertEqual((mode, reused), ("readme", self.previous))
        self.assertTrue(self.gate_passes(mode, self.consume()))

    def test_observed_package_readme_is_an_input_not_just_a_link(self):
        extra = """
    def test_package_data(self):
        for case in Path("crates").glob("*/*.md"):
            self.assertEqual(case.read_text(), "pass", f"bad fixture: {case}")
"""
        self.previous = self.repo.commit("package data reader", ("scripts/tests/test_documentation_lints.py",
                                                                 CONSUMER + extra), (README, "pass"))
        mode, _ = self.route(README, "bad", ("tests/cases/first.md", README))
        self.assertEqual(mode, "full")
        reader = self.consume()
        self.assertIn(f"bad fixture: {README}", reader.stderr)
        self.assertNotEqual(reader.returncode, 0)
        self.assertFalse(self.gate_passes(mode, reader))
