"""Test performance workload selection independently of expensive measurements."""

import json
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import performance_scope as scope
import check_profile_inputs


@contextmanager
def snapshots():
    """Make real Git trees without creating commits or touching the checkout."""
    with tempfile.TemporaryDirectory() as scratch:
        repo = Path(scratch)

        def git(*args):
            return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()

        def tree():
            git("add", "--all")
            return git("write-tree")

        git("init", "--quiet")
        yield repo, tree


class ScopeTests(unittest.TestCase):
    def test_only_reviewed_non_product_paths_skip_native_measurements(self):
        for path in ("CONTRIBUTING.md", "docs/usage/authoring.md",
                     "docs/usage/dependencies.md", "docs/usage/shared-state.md",
                     "docs/usage/persistence.md", "docs/usage/performance.md",
                     "scripts/tests/test_composition_compile_portfolio.py"):
            with self.subTest(path=path):
                self.assertEqual(scope.families_for(path), ())

    def test_ambiguous_docs_tests_and_shared_inputs_expand(self):
        for path in ("README.md", "crates/rca-core/tests/support/mod.rs", "docs/new-input.md",
                     "docs/development/benchmarking.md",
                     "crates/rca-core/tests/observation_take_allocations.rs", "crates/rca-core/tests/unreviewed.rs",
                     "benches/performance/composition-windows.json", "scripts/runner_profile.py",
                     "rust-toolchain.toml", "Cargo.lock", "crates/rca-core/src/store/actor.rs",
                     "crates/rca-macros/src/reducer.rs", "crates/rca-tokio/src/lib.rs",
                     ".github/workflows/ci.yml", "new-consumer/logic", "docs/usage/typo\n.rs"):
            with self.subTest(path=path):
                self.assertEqual(scope.families_for(path), scope.FAMILIES)

    def test_consumer_boundaries_select_focused_families(self):
        for path in ("crates/rca-core/src/store/removal.rs", "crates/rca-core/src/store/removal/local.rs",
                     "crates/rca-core/src/composition/keyed/operations.rs"):
            with self.subTest(path=path):
                self.assertEqual(scope.families_for(path),
                                 ("keyed-routing", "cancellation-shutdown", "headless-worker"))
        self.assertIn("queue-pressure", scope.families_for("crates/rca-core/src/store/mailbox.rs"))
        self.assertNotIn("cold-build", scope.families_for("crates/rca-core/src/effect/cancellation.rs"))
        self.assertEqual(scope.families_for("benches/compile/composed-macro/src/main.rs"),
                         ("cold-build",))
        self.assertEqual(scope.families_for("crates/rca-core/src/store/removal_of_mailbox.rs"), scope.FAMILIES)

    def test_git_does_not_hide_deletions_or_split_unusual_names(self):
        base, head = "a" * 40, "b" * 40
        paths = (b"crates/rca-core/src/store/removal.rs\0CONTRIBUTING.md\0"
                 b"scripts/tests/test_one.py\nscripts/tests/test_two.py\0")
        with patch.object(scope.subprocess, "check_output", side_effect=[
            (base + "\n").encode(), (head + "\n").encode(), paths,
        ]) as run:
            result = scope.select(scope.ROOT, base, head)
        args = run.call_args.args[0]
        self.assertIn("--no-renames", args)
        self.assertIn("-z", args)
        self.assertEqual(args[-3:], (base, head, "--"))
        self.assertEqual(result["changed_paths"], 3)
        self.assertEqual(result["scope"], "broad")
        self.assertEqual(result["families"], list(scope.FAMILIES))

    def test_real_trees_preserve_rename_and_document_input_scope(self):
        with snapshots() as (repo, tree):
            source = repo / "crates/rca-core/src/effect/cancellation.rs"
            source.parent.mkdir(parents=True)
            source.write_text("// workload", encoding="utf-8")
            first = tree()

            guide = repo / "docs/usage/testing.md"
            guide.parent.mkdir(parents=True)
            source.rename(guide)
            second = tree()
            renamed = scope.scope_between_trees(repo, first, second)
            self.assertEqual(renamed["changed_paths"], 2)
            self.assertEqual(renamed["families"], ["cancellation-shutdown", "headless-worker"])

            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_text('const DATA: &str = include_str!("../../../docs/usage/testing.md");',
                              encoding="utf-8")
            third = tree()
            guide.write_text("changed data", encoding="utf-8")
            fourth = tree()
            self.assertEqual(scope.scope_between_trees(repo, third, fourth)["scope"], "broad")
            source.unlink()
            fifth = tree()
            guide.write_text("plain prose", encoding="utf-8")
            self.assertEqual(scope.scope_between_trees(repo, fifth, tree())["scope"], "none")

    def test_independent_libtest_body_skips_native_unless_a_workload_consumes_it(self):
        with snapshots() as (repo, tree):
            suite = repo / "crates/rca-core/tests/observation_callbacks.rs"
            suite.parent.mkdir(parents=True)
            suite.write_text("#[test] fn callback() {}", encoding="utf-8")
            parent = tree()
            suite.write_text("#[test] fn callback() { assert!(true); }", encoding="utf-8")
            self.assertEqual(scope.scope_between_trees(repo, parent, tree())["scope"], "none")

            for consumer, reference in (
                ("crates/rca-core/benches/observation.rs", 'include!("../tests/observation_callbacks.rs");'),
                ("scripts/capture.sh", "cargo test --test observation_callbacks"),
                ("crates/rca-core/Cargo.toml", '[[bench]]\nname = "observation_callbacks"'),
            ):
                with self.subTest(consumer=consumer):
                    path = repo / consumer
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(reference, encoding="utf-8")
                    parent = tree()
                    with suite.open("a", encoding="utf-8") as test:
                        test.write("\n")
                    self.assertEqual(scope.scope_between_trees(repo, parent, tree())["scope"], "broad")
                    path.unlink()

    def test_real_git_is_independent_of_launch_directory(self):
        head = subprocess.check_output(
            ["git", "-C", scope.ROOT, "rev-parse", "HEAD"], text=True
        ).strip()
        with tempfile.TemporaryDirectory() as elsewhere:
            command = [sys.executable, scope.__file__, "--base", head, "--head", head]
            result = json.loads(subprocess.check_output(command, cwd=elsewhere))
            self.assertEqual(result, {"base": head, "head": head, "scope": "none",
                                      "changed_paths": 0, "families": []})
            for invalid in ("HEAD^", "--help", "0" * len(head)):
                with self.subTest(invalid=invalid):
                    result = subprocess.run(
                        [*command[:-1], invalid], cwd=elsewhere, capture_output=True
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, b"")


class HostedBaselineTests(unittest.TestCase):
    def setUp(self):
        self.repo = Path(self.enterContext(tempfile.TemporaryDirectory()))
        scripts = self.repo / "scripts"
        scripts.mkdir()
        shutil.copyfile(scope.ROOT / "scripts/hosted_change_performance.sh", scripts / "hosted_change_performance.sh")
        (scripts / "performance_scope.py").write_text('print(\'{"families":["keyed-routing"]}\')\n')
        # Only this stand-in for the release resolver reads the fixture's environment variable.
        (scripts / "release_baseline.py").write_text('import os\nprint(os.environ["FIXTURE_RELEASE"])\n')
        self.preview, self.first, self.second, self.head, self.legacy = (digit * 40 for digit in "12345")
        # Selection only needs these Git answers. Real tree/diff behaviour is tested above.
        shim = self.repo / "git"
        shim.write_text(f"""#!/bin/sh
case "$1 $2" in
  "rev-parse --show-toplevel") pwd ;;
  "rev-parse HEAD") echo "$PERF_HEAD" ;;
  "merge-base --is-ancestor") exit 0 ;;
  "merge-base "*) echo "$2" ;;
  "cat-file -e") case "$3" in
    {self.preview}:*|{self.legacy}:crates/rca-core/Cargo.toml) exit 1 ;;
    {self.legacy}:rca-core/Cargo.toml) exit 0 ;; *:rca-core/Cargo.toml) exit 1 ;; *) exit 0 ;; esac ;;
  *) exit 1 ;;
esac
""")
        shim.chmod(0o755)

    def select(self, base="", previous="", release="none"):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, PATH=str(self.repo) + os.pathsep + os.environ["PATH"],
                       PERF_HEAD=self.head, PERF_BASE_TIP=base, PERF_PREVIOUS=previous,
                       PERF_RELEASE=self.second, FIXTURE_RELEASE=release, RUNNER_TEMP=tmp,
                       GITHUB_OUTPUT=tmp + "/env", GITHUB_STEP_SUMMARY=tmp + "/summary")
            subprocess.run(["bash", "scripts/hosted_change_performance.sh", "select"],
                           cwd=self.repo, env=env, capture_output=True, check=True)
            return json.loads(Path(tmp, "performance-feedback", "revisions.json").read_text())

    def test_preview_base_has_no_relative_pass_or_unverified_environment_override(self):
        decision = self.select(base=self.preview)
        self.assertEqual(decision["status"], "no-prior-released-runtime")
        self.assertIsNone(decision["comparison"])
        self.assertEqual(decision["changed_from"], self.preview)

    def test_ordinary_pr_uses_merge_base_and_branch_push_measures_cumulative_cost(self):
        self.assertEqual(self.select(base=self.second, release=self.first)["comparison"], self.second)
        self.assertEqual(self.select(base=self.first)["comparison"], self.first)
        decision = self.select(previous=self.second, release=self.first)
        self.assertEqual(decision["comparison"], self.first)
        self.assertEqual(decision["changed_from"], self.second)

    def test_equal_source_is_not_a_relative_result(self):
        self.assertEqual(self.select(previous=self.first, release=self.head)["status"], "same-revision")

    def test_unsupported_runtime_does_not_skip_or_substitute_an_endpoint(self):
        for kwargs in ({"base": self.legacy}, {"base": self.legacy, "release": self.first},
                       {"previous": self.second, "release": self.legacy}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(subprocess.CalledProcessError) as failure:
                    self.select(**kwargs)
                self.assertIn(b"crates/rca-core/Cargo.toml", failure.exception.stderr)


class ProfileInputTests(unittest.TestCase):
    def test_both_checkouts_must_use_the_same_unredirected_workload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "crates/rca-core/Cargo.toml"
            manifest.parent.mkdir(parents=True)
            manifest.touch()
            fixture = Path("tests/performance-profile")
            scratch = root / fixture
            candidate = scope.ROOT / fixture
            shutil.copytree(candidate / "src", scratch / "src")
            (scratch / "tests/support").mkdir(parents=True)
            for name in ("Cargo.toml", "tests/support/mod.rs"):
                shutil.copyfile(candidate / name, scratch / name)
            check_profile_inputs.check(root)

            for name in ("Cargo.toml", "tests/support/mod.rs", "src/measurement.rs"):
                with self.subTest(name=name):
                    target = scratch / name
                    target.write_bytes(b"different workload")
                    with self.assertRaisesRegex(ValueError, "differs"):
                        check_profile_inputs.check(root)
                    self.assertEqual(target.read_bytes(), b"different workload")
                    target.unlink()
                    target.symlink_to(candidate / name)
                    with self.assertRaisesRegex(ValueError, "redirected"):
                        check_profile_inputs.check(root)
                    target.unlink()
                    shutil.copyfile(candidate / name, target)
            extra = scratch / "src/extra.rs"
            extra.touch()
            with self.assertRaisesRegex(ValueError, "differs"):
                check_profile_inputs.check(root)
            extra.unlink()
            legacy = root / "rca-core"
            manifest.parent.rename(legacy)
            with self.assertRaisesRegex(ValueError, "crates/rca-core/Cargo.toml"):
                check_profile_inputs.check(root)


if __name__ == "__main__":
    unittest.main()
