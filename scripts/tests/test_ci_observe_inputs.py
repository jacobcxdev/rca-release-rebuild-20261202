"""Check the Linux file observer, including reads by test subprocesses."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts import ci_observe_inputs as observer
from scripts.tests import test_ci_scope


class CompilerInputTests(unittest.TestCase):
    def test_cached_prerequisites_include_spaces_but_exclude_external_and_env_paths(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            target = root / "target"
            target.mkdir()
            candidates = {"docs/a b.md", "docs/plugin.md", "docs/README.md"}
            record = target / "fixture.d"
            record.write_text(f"target/code: {root}/docs/nested/../a\\ b.md \\\n"
                              f" /external/docs/README.md\ndocs/plugin.md:\n"
                              f"# env-dep:PRIVATE={root}/docs/README.md\n")
            self.assertEqual(observer.compiler_inputs(root, target, candidates),
                             {"docs/a b.md", "docs/plugin.md"})
            record.write_text("truncated dependency data")
            with self.assertRaisesRegex(ValueError, "dependency record"):
                observer.compiler_inputs(root, target, candidates)
            record.unlink()
            with self.assertRaisesRegex(ValueError, "no dependency records"):
                observer.compiler_inputs(root, target, candidates)

    def test_lost_watch_and_queue_overflow_invalidate_evidence(self):
        for wd, flags in [(1, observer.IGNORED), (-1, observer.LOST), (1, observer.CHANGED)]:
            with self.subTest(flags=flags):
                fd, writer = os.pipe()
                try:
                    os.write(writer, observer.EVENT.pack(wd, flags, 0, 0))
                    with self.assertRaisesRegex(ValueError, "lost"):
                        observer.opened(fd, {1: {"docs/README.md"}})
                finally:
                    os.close(fd)
                    os.close(writer)

    def test_relative_cached_prerequisite_keeps_every_possible_checkout_match(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "crate.d").write_text("binary: src/../README.md\n")
            candidates = {"README.md", "crates/example/README.md", "docs/guide.md"}
            self.assertEqual(observer.compiler_inputs(root, root, candidates),
                             {"README.md", "crates/example/README.md"})


@unittest.skipUnless(sys.platform == "linux", "uses Linux inotify, as on the CI runner")
class LinuxObservationTests(unittest.TestCase):
    def setUp(self):
        self.repo = test_ci_scope.ScopeTests()
        self.addCleanup(self.repo.doCleanups)
        self.repo.setUp()
        self.head = self.repo.commit("test inputs", ("docs/usage/observed.md", "ok"),
                                     ("README.md", "not read by the test"),
                                     ("docs/usage/compiled.md", "compiled"))
        self.receipt = Path("results/inputs.json")

    def test_grandchild_read_and_cached_build_are_unioned_without_unread_readme(self):
        first = Path("results/first.json")
        cmd = [sys.executable, "-c", "import subprocess; subprocess.run("
               "['cat', 'docs/usage/observed.md'], stdout=subprocess.DEVNULL, check=True)"]
        self.assertEqual(observer.observe(first, cmd), 0)
        self.assertEqual(json.loads(first.read_text())["paths"], ["docs/usage/observed.md"])
        target = Path("target")
        target.mkdir()
        (target / "compiled.d").write_text("target/code: docs/usage/compiled.md\n")
        self.assertEqual(observer.observe(self.receipt, ["true"], target, first), 0)
        self.assertEqual(json.loads(self.receipt.read_text()),
                         {"schema": 1, "complete": True, "commit": self.head,
                          "source": observer.ci_publications.source_identity(self.head),
                          "paths": ["docs/usage/compiled.md", "docs/usage/observed.md"]})

    def test_failure_cannot_publish_or_reuse_a_receipt(self):
        self.assertEqual(observer.observe(self.receipt, [sys.executable, "-c",
                         "open('README.md').read(); raise SystemExit(7)"]), 7)
        self.assertFalse(self.receipt.exists())
        first = Path("earlier.json")
        self.assertEqual(observer.observe(first, ["true"]), 0)
        first.write_text(first.read_text().replace(self.head, "0" * 40))
        with self.assertRaisesRegex(ValueError, "different checkout"):
            observer.observe(self.receipt, ["true"], prior=first)
        self.assertFalse(self.receipt.exists())

    def test_quality_steps_record_successes_only_and_preserve_bash_failure(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, RUNNER_TEMP=temporary):
            step = Path(temporary, "step.sh")
            receipt = Path(temporary, "rca-ci-inputs", "steps.json")
            step.write_text("cat docs/usage/observed.md >/dev/null\n")
            self.assertEqual(observer.quality_step(step), 0)
            previous = receipt.read_bytes()
            self.assertEqual(json.loads(previous)["paths"], ["docs/usage/observed.md"])
            step.write_text("cat README.md >/dev/null\nfalse | true\necho should-not-run\n")
            self.assertNotEqual(observer.quality_step(step), 0)
            self.assertEqual(receipt.read_bytes(), previous)
            step.write_text("cat docs/usage/compiled.md >/dev/null\n")
            self.assertEqual(observer.quality_step(step), 0)
            self.assertEqual(json.loads(receipt.read_bytes())["paths"],
                             ["docs/usage/compiled.md", "docs/usage/observed.md"])
            receipt.unlink()
            with self.assertRaises(FileNotFoundError):
                observer.quality_step(step)
