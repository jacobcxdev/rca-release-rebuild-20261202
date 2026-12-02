"""Qualify a real signed merge with the original first-release allocation evidence."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import composition_runner as runner
import native_release_reference as reference
from release_baseline import Release


class AllocationMergeTests(unittest.TestCase):
    def setUp(self):
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.root = scratch / "repo"
        self.root.mkdir()
        self.git("init", "-q", "-b", "main")
        key = scratch / "key"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
        allowed = scratch / "signers"
        allowed.write_text("fixture " + key.with_suffix(".pub").read_text())
        for name, value in {"user.name": "Fixture", "user.email": "fixture@example.invalid",
                            "gpg.format": "ssh", "user.signingkey": str(key),
                            "gpg.ssh.allowedSignersFile": str(allowed)}.items():
            self.git("config", name, value)
        (self.root / "Cargo.lock").write_text("fixture")
        core = self.root / "crates/rca-core"
        core.mkdir(parents=True)
        (core / "Cargo.toml").write_text("")
        self.git("add", ".")
        self.git("commit", "-qS", "-m", "base")
        self.base = self.git("rev-parse", "HEAD")
        (self.root / "lib.rs").write_text("pub const VALUE: u32 = 10;")
        self.git("add", ".")
        self.git("commit", "-qS", "-m", "feature")
        self.measured = self.git("rev-parse", "HEAD")
        self.tree = self.git("rev-parse", "HEAD^{tree}")
        self.merged = self.merge(self.tree, self.base, self.measured)
        self.enterContext(patch.object(runner, "ROOT", self.root))
        self.enterContext(patch.object(reference, "ROOT", self.root))
        reference.signed_inputs.cache_clear()
        self.addCleanup(reference.signed_inputs.cache_clear)
        env = self.enterContext(patch.dict(os.environ))
        env.pop("RCA_QUALIFICATION_TAG", None)
        self.live = self.enterContext(patch.object(reference, "github"))
        self.live.return_value = {"ref": "refs/heads/main", "object": {"type": "commit", "sha": self.merged}}
        self.latest = self.enterContext(patch.object(reference, "latest_baseline", return_value=None))
        self.pair = self.enterContext(patch("release_baseline.historical_release_pair"))
        self.policy = {"common_workloads": {"files": {}}}
        self.enterContext(patch.object(runner, "COMMON_HARNESS_FILES", {}))
        self.enterContext(patch.object(runner.evidence, "load_protocol", return_value=self.policy))
        self.receipt = scratch / "source.json"
        stage = runner.stage_source(self.root, {"revision": self.measured, "tree": self.tree},
                                    scratch / "original", self.policy)
        self.receipt.write_text(json.dumps(stage))

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def merge(self, tree, first, second, signed=True):
        return self.git("commit-tree", "-S" if signed else "--no-gpg-sign",
                        tree, "-p", first, "-p", second, "-m", "merge")

    def replay(self):
        identity = reference.composition_reference(self.measured)
        self.assertEqual((identity["revision"], identity["tree"]), (self.measured, self.tree))
        with self.assertRaises(ValueError):
            reference.require_current_selection()
        return {"passed": True, "candidate_revision": self.measured}

    def qualify(self, merged=None, *, tag=None, replay=None):
        return runner.replay_merge_allocations(self.measured, merged or self.merged, tag, self.receipt,
                                               Path("policy"), self.replay if replay is None else replay)

    def test_preserves_measured_identity_and_distinguishes_the_merge(self):
        report, binding = self.qualify()
        self.assertEqual(report["candidate_revision"], self.measured)
        self.assertEqual(binding, {"release_revision": self.merged, "measured_revision": self.measured,
                                   "tree": self.tree, "lock_sha256": reference.signed_inputs(self.measured)[1],
                                   "release_tag": None})
        reference.require_current_selection()

    def test_rejects_changed_tree_wrong_parent_unsigned_merge_and_wrong_main(self):
        cases = [(self.merge(self.git("rev-parse", f"{self.base}^{{tree}}"), self.base, self.measured), ValueError),
                 (self.merge(self.tree, self.measured, self.base), ValueError),
                 (self.merge(self.tree, self.base, self.measured, signed=False), subprocess.CalledProcessError),
                 (self.measured[:12], ValueError)]
        replay = Mock()
        for commit, error in cases:
            with self.subTest(commit=commit), self.assertRaises(error):
                self.qualify(commit, replay=replay)
        self.live.return_value["object"]["sha"] = self.base
        with self.assertRaisesRegex(ValueError, "tip of main"):
            self.qualify(replay=replay)
        replay.assert_not_called()

    def test_refuses_a_different_checked_out_commit_or_dirty_worktree(self):
        replay = Mock()
        (self.root / "untracked").touch()
        with self.assertRaisesRegex(ValueError, "clean checkout"):
            self.qualify(replay=replay)
        (self.root / "untracked").unlink()
        self.git("checkout", "--quiet", self.merged)
        with self.assertRaisesRegex(ValueError, "clean checkout"):
            self.qualify(replay=replay)
        replay.assert_not_called()

    def test_failed_or_incomplete_replay_cannot_qualify_a_merge(self):
        with self.assertRaisesRegex(ValueError, "failed allocation"):
            self.qualify(replay=lambda: {"passed": False})
        with self.assertRaisesRegex(ValueError, "incomplete capture"):
            self.qualify(replay=Mock(side_effect=ValueError("incomplete capture")))
        reference.require_current_selection()

    def test_archive_substitution_or_tampering_refuses_reuse(self):
        # Only the export result changes: the signed source file and tree do not.
        (self.root / ".gitattributes").write_text("lib.rs export-subst\n")
        (self.root / "lib.rs").write_text('const ID: &str = "$Format:%H$";')
        self.git("add", ".")
        self.git("commit", "-qS", "-m", "use archive substitution")
        self.measured = self.git("rev-parse", "HEAD")
        self.tree = self.git("rev-parse", "HEAD^{tree}")
        self.merged = self.merge(self.tree, self.base, self.measured)
        self.live.return_value["object"]["sha"] = self.merged
        stage = runner.stage_source(self.root, {"revision": self.measured, "tree": self.tree},
                                    self.receipt.parent / "substituted", self.policy)
        self.receipt.write_text(json.dumps(stage))
        with self.assertRaisesRegex(ValueError, "archive differs"):
            self.qualify()

    def test_after_publication_only_the_first_published_merge_qualifies(self):
        lock = reference.signed_inputs(self.measured)[1]
        tag = "v0.1.0"
        released = Release(tag, "1" * 40, self.merged, self.tree, lock)
        self.pair.return_value = released, None
        self.assertEqual(self.qualify(tag=tag)[1]["release_tag"], tag)
        self.live.assert_not_called()
        self.latest.assert_not_called()
        premature = Release(tag, "1" * 40, self.measured, self.tree, lock)
        replay = Mock()
        for pair in [(premature, None), (released, premature)]:
            self.pair.return_value = pair
            with self.subTest(pair=pair), self.assertRaises(ValueError):
                self.qualify(tag=tag, replay=replay)
        replay.assert_not_called()

    def test_pretag_reuse_refuses_prior_runtime_and_conflicting_tag(self):
        self.latest.return_value = Release("v0.1.0", "1" * 40, self.base, self.tree, "2" * 64)
        replay = Mock()
        with self.assertRaisesRegex(ValueError, "first full release"):
            self.qualify(replay=replay)
        with patch.dict(os.environ, {"RCA_QUALIFICATION_TAG": "v0.2.0"}):
            with self.assertRaisesRegex(ValueError, "candidate tag"):
                self.qualify(replay=replay)
        replay.assert_not_called()
