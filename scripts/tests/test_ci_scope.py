"""Exercise CI routing on real commits without network calls or Cargo builds."""

from contextlib import chdir
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import capture_coverage, ci_publications
from scripts import ci_scope as scope


class RequiredGateTests(unittest.TestCase):
    @staticmethod
    def jobs():
        return json.loads(subprocess.check_output([
            "ruby", "-ryaml", "-rjson", "-e",
            "puts YAML.load_file('.github/workflows/ci.yml').fetch('jobs').to_json",
        ]))

    def test_full_route_preserves_the_protected_workloads(self):
        jobs = self.jobs()
        gate = jobs["required"]["needs"]
        for job in ("quality", "coverage-evidence", "runtime-contracts", "keyed-contracts", "feature-powerset",
                    "concurrency-model", "miri", "supply-chain",
                    "unused-dependencies", "packaged-downstream"):
            self.assertIn(job, gate)
        # A successful matrix only proves the rows it still contains.
        self.assertCountEqual(jobs["coverage-evidence"]["strategy"]["matrix"]["group"], capture_coverage.TARGETS)
        self.assertIn("miri-shards", gate)
        miri = jobs["miri-shards"]["strategy"]["matrix"]
        self.assertNotIn("exclude", miri)
        self.assertLessEqual({"library", "integration", "composition"}, set(miri["suite"]))
        self.assertIn("targets", gate)
        matrix = jobs["targets"]["strategy"]["matrix"]
        self.assertEqual(set(matrix), {"include"})
        targets = {row["target"]: (row["native"], row["tokio"]) for row in matrix["include"]}
        for target in ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin",
                       "x86_64-pc-windows-msvc", "x86_64-apple-darwin", "wasm32-unknown-unknown"):
            self.assertEqual(targets[target], (target not in {"x86_64-apple-darwin", "wasm32-unknown-unknown"},
                                               target != "wasm32-unknown-unknown"), target)

    def test_runtime_gate_exercises_all_fixtures_and_allocation_controls(self):
        jobs = self.jobs()
        enabled = set()
        for name in ("runtime-contracts", "keyed-contracts"):
            job = jobs[name]
            self.assertNotIn("continue-on-error", job)
            for step in job["steps"]:
                if "run" not in step:
                    continue
                self.assertNotIn("continue-on-error", step)
                cwd = Path(job["defaults"]["run"]["working-directory"])
                for command in step["run"].splitlines():
                    args = command.split()
                    if args[:2] != ["cargo", "test"]:
                        continue
                    self.assertNotIn("if", step)
                    self.assertIn("--locked", args)
                    self.assertNotIn("--no-run", args)
                    manifest = cwd / (args[args.index("--manifest-path") + 1]
                                      if "--manifest-path" in args else "Cargo.toml")
                    self.assertTrue(manifest.is_file(), manifest)
                    fixture = manifest.parent.parent.name
                    if fixture == "observation":
                        self.assertIn("--all-features", args)
                    feature = args[args.index("--features") + 1] if "--features" in args else None
                    enabled.add((fixture, feature))
                    if fixture == "stream" and feature == "allocation-measurement":
                        controls = {args[i + 1] for i, token in enumerate(args) if token == "--test"}
                        self.assertLessEqual({"outcome", "ready_allocation_controls",
                                              "outcome_allocation_controls"}, controls)
        fixtures = ("counter", "stream", "timers", "observation", "keyed-policy")
        self.assertLessEqual({(fixture, None) for fixture in fixtures}
                             | {("counter", "allocation-measurement"), ("stream", "allocation-measurement")}, enabled)

    def test_actual_workflow_rejects_failed_skipped_and_cancelled_required_jobs(self):
        # Exercise the real gate, including its needs list, not a model of the verdict.
        jobs = self.jobs()
        job = jobs.pop("required")
        self.assertEqual(set(job["needs"]), jobs.keys())
        command = job["steps"][0]["run"]
        for mode, selected in [("full", set(job["needs"]) - {"task-fold-instructions"}),
                               ("docs", {"documentation", "scope", "supply-chain"}),
                               ("readme", {"documentation", "scope", "supply-chain", "packaged-downstream"})]:
            results = {name: {"result": "success" if name in selected else "skipped"} for name in job["needs"]}
            results["scope"]["outputs"] = {"mode": mode}

            def passed(profile="false"):
                env = os.environ | {"RESULTS": json.dumps(results), "PROFILE": profile}
                return subprocess.run(["bash", "-c", command], env=env, stdout=subprocess.DEVNULL).returncode == 0

            with self.subTest(mode=mode):
                self.assertTrue(passed())
                for name in selected:
                    for bad in ("failure", "cancelled", "skipped"):
                        results[name]["result"] = bad
                        self.assertFalse(passed(), (name, bad))
                    results[name]["result"] = "success"
                if mode == "full":
                    self.assertFalse(passed("true"))
                    results["task-fold-instructions"]["result"] = "success"
                    self.assertTrue(passed("true"))
                results["scope"]["outputs"] = {"mode": "unknown"}
                self.assertFalse(passed())


class ScopeTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "CI test")
        key = str(Path(".git/fixture-signer").resolve())
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
        for name, value in [("gpg.format", "ssh"), ("user.signingkey", key), ("commit.gpgSign", "true")]:
            self.git("config", name, value)
        self.base = self.commit("base", ("lib.rs", "pub fn work() {}"),
                                ("docs/usage/tasks.md", "initial guide"),
                                ("docs/development/benchmarking.md", "initial instructions"),
                                ("docs/support.md", "initial support"),
                                ("README.md", "initial example"),
                                ("plugins/rca/skills/rca/SKILL.md", "initial skill"))

    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self, title, *files):
        for name, contents in files:
            path = Path(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(contents)
        self.git("add", "-A")
        self.git("commit", "-qm", title)
        return self.git("rev-parse", "HEAD")

    def test_guide_and_skill_are_prose_but_root_readme_requires_real_consumers(self):
        prose = self.commit("guide", ("docs/usage/tasks.md", "guide"),
                            ("docs/development/benchmarking.md", "instructions"),
                            ("plugins/rca/skills/rca/SKILL.md", "skill"))
        self.assertEqual(scope.mode_between(self.base, prose), "docs")
        readme = self.commit("example", ("README.md", "example"), ("docs/support.md", "support"))
        self.assertEqual(scope.mode_between(prose, readme), "readme")
        mixed = self.commit("unknown", ("docs/development/limits.json", "{}"))
        self.assertEqual(scope.mode_between(self.base, mixed), "full")
        self.assertEqual(scope.mode_between(self.base, self.base), "full")

    def test_compiler_inputs_symlinks_and_renamed_code_are_not_docs(self):
        base = self.commit("input", ("lib.rs", 'const S: &str = include_str!("docs/usage/data.md");'),
                           ("docs/usage/data.md", "old"))
        edited = self.commit("change data", ("docs/usage/data.md", "new"))
        self.assertEqual(scope.mode_between(base, edited), "full")
        Path("lib.rs").rename("docs/example.md")
        rename = self.commit("rename code")
        self.assertEqual(scope.mode_between(edited, rename), "full")
        Path("docs/link.md").symlink_to("example.md")
        self.assertEqual(scope.mode_between(rename, self.commit("link")), "full")

    def test_only_recognised_publications_can_skip_runtime_checks(self):
        cases = [
            ("examples/composition/docs/authorisation.md", "docs"),
            ("new directory/Getting started.md", "full"),
            ("benches/compile/README.md", "docs"),
            ("docs/README.md", "docs"),
            ("docs/usage/fixtures/input.md", "full"),
            ("docs/fixtures/case.md", "full"),
            ("crates/rust-composable-architecture/README.md", "readme"),
            ("crates/rca-core/notes/cancellation.md", "full"),
            ("dependencies/rca-event-listener/tests/notes.md", "full"),
            ("LICENSE-MIT.md", "readme"),
        ]
        base = self.commit("linked guides", ("crates/rca/src/lib.rs",
                           '//! See `docs/README.md`.\n'
                           '#![doc = concat!("\\n[guides]: ", env!("CARGO_PKG_REPOSITORY"),\n'
                           '    "/blob/", env!("CARGO_PKG_VERSION"), "/docs/README.md")]\n'),
                           *((path, "original") for path, _ in cases))
        for name, expected in cases:
            with self.subTest(path=name):
                previous, base = base, self.commit("documentation", (name, "new text"))
                self.assertEqual(scope.mode_between(previous, base), expected)

    def test_publication_add_delete_rename_and_mode_changes_require_full_ci(self):
        path = Path("docs/usage/new-guide.md")
        added = self.commit("add guide", (str(path), "plain text"))
        self.assertEqual(scope.mode_between(self.base, added), "full")
        path.chmod(0o755)
        executable = self.commit("make executable")
        self.assertEqual(scope.mode_between(added, executable), "full")
        path.chmod(0o644)
        regular = self.commit("restore mode")
        renamed_path = path.with_name("other-guide.md")
        path.rename(renamed_path)
        renamed = self.commit("rename guide")
        self.assertEqual(scope.mode_between(regular, renamed), "full")
        renamed_path.unlink()
        self.assertEqual(scope.mode_between(renamed, self.commit("delete guide")), "full")

    def test_source_identity_only_ignores_regular_publication_contents(self):
        source = ci_publications.source_identity
        edited = self.commit("edit publication", ("README.md", "new link"))
        self.assertEqual(source(self.base), source(edited))
        for path, value in [("docs/usage/added.md", "new"), ("lib.rs", "fn changed() {}"),
                            (".hidden/tests/fixture.md", "input"), (".hidden/tests/fixture.md", "edited")]:
            with self.subTest(path=path, value=value):
                previous, edited = edited, self.commit("change inputs", (path, value))
                self.assertNotEqual(source(previous), source(edited))

    def test_markdown_read_by_code_is_not_just_documentation(self):
        for expression in ['include_str!(concat!("docs/usage/spec", ".md"))',
                           'include!(concat!("docs/usage/spec", ".md"))',
                           'include_bytes!("docs/usage/spec.md")',
                           'std::fs::read_to_string("docs/usage/spec.md").unwrap()']:
            with self.subTest(expression=expression):
                base = self.commit("input", ("lib.rs", f'fn spec() {{ let _ = {expression}; }}'),
                                   ("docs/usage/spec.md", "old"))
                head = self.commit("change input", ("docs/usage/spec.md", "new"))
                self.assertEqual(scope.mode_between(base, head), "full")

    def test_documentation_examples_and_runtime_fixtures_can_read_markdown(self):
        for code in ['//! ```rust\n//! std::fs::read("docs/usage/case.md").unwrap();\n//! ```',
                     '#![doc = concat!("```rust\\n", "std::fs::read(\\"docs/usage/case.md\\")", "\\n```")]']:
            with self.subTest(code=code):
                base = self.commit("doctest", ("lib.rs", code), ("docs/usage/case.md", "input"))
                head = self.commit("updated input", ("docs/usage/case.md", "changed"))
                self.assertEqual(scope.mode_between(base, head), "full")
        base = self.commit("runtime glob", ("lib.rs", "pub fn work() {}"))
        head = self.commit("new fixture", ("cases/new.md", "input"))
        self.assertEqual(scope.mode_between(base, head), "full")

    def test_cargo_distinguishes_package_documents_from_a_compiler_target(self):
        root = ("Cargo.toml", '[workspace.package]\nreadme = "docs/usage/start.md"\n')
        member = ("crate/Cargo.toml", '[package]\nreadme.workspace = true\n'
                  'license-file = "../docs/development/terms.md"\n[lib]\npath = "../docs/usage/source.md"\n')
        cases = [("docs/usage/start.md", "readme"), ("docs/development/terms.md", "readme"),
                 ("docs/usage/source.md", "full"), ("other/start.md", "full")]
        base = self.commit("manifest roles", root, member, *((path, "original") for path, _ in cases))
        for path, expected in cases:
            with self.subTest(path=path):
                previous, base = base, self.commit("document", (path, "contents"))
                self.assertEqual(scope.mode_between(previous, base), expected)

    def test_cargo_build_script_can_read_guides_without_naming_them(self):
        for path, value in [("crate/build.rs", "fn main() {}"),
                            ("crate/Cargo.toml", "[package]\nbuild = 'tools/generate.rs'")]:
            with self.subTest(path=path):
                base = self.commit("build script", (path, value))
                edit = self.commit("document", ("docs/usage/tasks.md", path))
                self.assertEqual(scope.mode_between(base, edit), "full")
                Path(path).unlink()
                self.commit("remove build script")

    def test_only_the_reviewed_migration_watcher_allows_unrelated_guide_edits(self):
        script = "tests/downstream-sqlite/build.rs"
        source = (Path(__file__).resolve().parents[2] / script).read_text()
        migration = "tests/downstream-sqlite/migrations/1_create/up.sql"
        base = self.commit("add migrations", (script, source), (migration, "SELECT 1;"))
        guide = self.commit("guide", ("docs/usage/tasks.md", "unrelated"))
        self.assertEqual(scope.mode_between(base, guide), "docs")
        edit = self.commit("migration", (migration, "SELECT 2;"))
        self.assertEqual(scope.mode_between(guide, edit), "full")
        for path, contents in ((script, 'fn main() { println!("cargo::rerun-if-changed=../../docs"); }'),
                               ("other/build.rs", source)):
            with self.subTest(path=path):
                base = self.commit("changed build inputs", (script, source), (path, contents))
                edit = self.commit("guide", ("docs/usage/tasks.md", path))
                self.assertEqual(scope.mode_between(base, edit), "full")

    def test_missing_failed_or_wrong_repo_or_base_runs_do_not_prove_previous_checks(self):
        run = {"id": 271, "head_sha": self.base, "conclusion": "success", "display_title": "PR 1 against old",
               "head_repository": {"full_name": "owner/rca"}}
        for override in (None, {}, {"conclusion": "failure"}, {"conclusion": None},
                         {"head_sha": "abc"}, {"head_repository": {"full_name": "elsewhere/rca"}}):
            runs = [] if override is None else [run | override]
            with self.subTest(override=override), patch.object(subprocess, "check_output",
                     return_value=json.dumps({"workflow_runs": runs}).encode()):
                self.assertIsNone(scope.green("ci.yml", "owner/rca", self.base, "pull_request", "topic", "PR 1 against new"))
                self.assertEqual(scope.green("ci.yml", "owner/rca", self.base, "pull_request", "topic",
                                             "PR 1 against old"), 271 if override == {} else None)

    def test_previous_green_merge_is_required_for_docs_followup_on_code_pr(self):
        self.git("checkout", "-q", "-b", "topic")
        previous = self.commit("behavior", ("lib.rs", "pub fn changed() {}"))
        head = self.commit("guide", ("docs/usage/tasks.md", "guide"))
        self.git("checkout", "-q", "main")
        self.git("merge", "--no-ff", "-qm", "GitHub test merge", head)
        checked = self.git("rev-parse", "HEAD")
        pr = {"base": {"sha": self.base, "ref": "main"},
              "head": {"sha": head, "ref": "topic", "repo": {"full_name": "owner/rca"}}}
        event = {"number": 2, "action": "synchronize", "before": previous, "pull_request": pr}
        evidence = Mock(return_value=True)

        def decide():
            return scope.select("ci.yml", "owner/rca", "pull_request", "refs/pull/2/merge",
                                event, checked, evidence=evidence)

        with patch.object(scope, "green", return_value=271) as green:
            self.assertEqual(decide(), ("docs", previous))
            green.assert_called_once_with("ci.yml", "owner/rca", previous, "pull_request", "topic",
                                          f"PR 2 against {self.base}")
            evidence.assert_called_once_with(271, checked, {"docs/usage/tasks.md"})
            evidence.return_value = False
            self.assertEqual(decide(), ("full", None))
        evidence.reset_mock()
        with patch.object(scope, "green", return_value=None):
            self.assertEqual(decide(), ("full", None))
        with patch.object(scope, "green", side_effect=AssertionError("fork cannot attest own prior checks")):
            pr["head"]["repo"]["full_name"] = "fork/rca"
            self.assertEqual(decide(), ("full", None))
        evidence.assert_not_called()

    def test_clean_docs_pr_reuses_exact_passing_target_branch(self):
        self.git("checkout", "-q", "-b", "topic")
        head = self.commit("guide", ("docs/support.md", "guide"))
        self.git("checkout", "-q", "main")
        self.git("merge", "--no-ff", "-qm", "GitHub test merge", head)
        checked = self.git("rev-parse", "HEAD")
        pr = {"base": {"sha": self.base, "ref": "main"}, "head": {"sha": head}}
        evidence = Mock(return_value=True)
        with patch.object(scope, "green", return_value=271) as green:
            self.assertEqual(scope.select("ci.yml", "owner/rca", "pull_request", "refs/pull/3/merge",
                                          {"action": "opened", "pull_request": pr}, checked, evidence=evidence),
                             ("docs", self.base))
            green.assert_called_once_with("ci.yml", "owner/rca", self.base, "push", "main", None)
            evidence.assert_called_once_with(271, checked, {"docs/support.md"})

    def test_performance_workflow_needs_the_ci_runs_inputs(self):
        head = self.commit("link", ("README.md", "updated link"))
        for ci_run, allowed, expected in [(81, True, ("readme", self.base)), (81, False, ("full", None)),
                                           (None, True, ("full", None))]:
            with self.subTest(ci_run=ci_run, allowed=allowed), patch.object(scope, "green", side_effect=[82, ci_run]):
                evidence = Mock(return_value=allowed)
                selected = scope.select("performance-feedback.yml", "owner/rca", "push", "refs/heads/main",
                                        {"before": self.base}, head, evidence=evidence)
                self.assertEqual(selected, expected)
                if ci_run:
                    evidence.assert_called_once_with(ci_run, head, {"README.md"})
                else:
                    evidence.assert_not_called()

    def test_tag_dispatch_and_unverified_branch_push_never_skip(self):
        head = self.commit("guide", ("docs/support.md", "prose"))
        event = {"before": self.base}
        with patch.object(scope, "green", return_value=None) as green:
            for kind, ref in [("push", "refs/tags/v1.2.3"), ("workflow_dispatch", "refs/heads/main")]:
                self.assertEqual(scope.select("ci.yml", "owner/rca", kind, ref, event, head), ("full", None))
            green.assert_not_called()
            self.assertEqual(scope.select("ci.yml", "owner/rca", "push", "refs/heads/main", event, head),
                             ("full", None))
            green.assert_called_once_with("ci.yml", "owner/rca", self.base, "push", "main", None)


if __name__ == "__main__":
    unittest.main()
