"""Coverage capture contracts; controlled commands never invoke Rust."""

import importlib.util
import gzip
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "capture_coverage.py"


class CaptureCoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if SCRIPT.exists():
            spec = importlib.util.spec_from_file_location("capture_coverage", SCRIPT)
            cls.capture = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(cls.capture)

    def setUp(self):
        self.assertTrue(SCRIPT.exists(), "coverage capture adapter is missing")
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()

    def test_written_production_witnesses_are_selected_for_capture(self):
        packages = {
            "rca-core": {
                "captured_modification", "composition", "keyed", "keyed_iterator_contracts",
                "stack", "owned_case_path", "shared_value", "shared_update", "application_clients",
                "dependency_fixture", "dependency_scope", "captured_graph", "lifecycle",
                "missing_children", "ephemeral", "stack_removed_child", "local_stack_removed_child",
                "local_runtime", "error_contracts", "issue_stubs", "issue_collector", "owned_snapshot",
                "command_port", "local_input_gate", "fold_views", "weak_scoped_store",
                "action_receipt_lifetime", "named_operation_tasks", "keyed_batch_position",
                "delayed_scope_retirement", "command_acquisition_admission",
                "on_change", "debounce_throttle", "fold", "fold_input_gate", "fold_keyed", "issues",
                "effect_send_lifetime",
            },
            "rca-test": {
                "dependency_defaults", "dependency_scope", "focused_receiving", "test_store",
                "typed_transactions", "fold_frontier", "local_runtime", "snapshot_compare",
                "mismatch_diagnostics",
            },
            "rca-persistence": {"staged_restoration", "shared_quiescence", "subscription_ownership_contracts"},
        }
        for package, expected in packages.items():
            selected = {name for group in self.capture.TARGETS.values()
                        if group.package == package for name in group.tests}
            with self.subTest(package=package):
                self.assertFalse(expected - selected, f"missing written witnesses: {sorted(expected - selected)}")
        for group in ("channel-overflow-std", "channel-overflow-nostd"):
            with self.subTest(group=group):
                self.assertEqual(set(self.capture.TARGETS[group].tests), {"bounded", "unbounded", "public_contracts"})

    def test_capture_groups_name_the_package_in_their_checkout_directory(self):
        for name, group in self.capture.TARGETS.items():
            with self.subTest(group=name):
                manifest = SCRIPT.parents[1] / group.directory / "Cargo.toml"
                with manifest.open("rb") as stream:
                    self.assertEqual(tomllib.load(stream)["package"]["name"], group.package)

    def test_group_commands_do_not_enable_rich_features_in_minimal(self):
        self.assertEqual(self.capture.group_arguments("core-minimal"), [
            "-p", "rca-core", "--no-default-features", "--features", "local",
            "--lib", "--test", "store_actor", "--test", "local_store",
            "--test", "command_port", "--test", "removed_child", "--test", "local_removed_child",
        ])
        rich = self.capture.group_arguments("core-rich")
        self.assertEqual(rich[:5], ["-p", "rca-core", "--features",
                                   "diagnostics,futures-stream,local,test-util", "--lib"])
        self.assertEqual(rich[6::2], ["structural_diagnostics", "mount_acquisition",
                                    "local_mount", "output_delivery", "local_output_delivery",
                                    "scoped_store", "keyed_operations", "shared_key_cache",
                                    "captured_modification", "composition", "owned_case_path",
                                    "keyed_iterator_contracts"])
        with self.assertRaises(ValueError):
            self.capture.group_arguments("all")

    def test_all_ordinary_test_store_hosts_are_explicitly_selected(self):
        expected = {path.stem for path in (SCRIPT.parents[1] / "crates/rca-test/tests").glob("*.rs")}
        expected -= {"compiler_contracts", "panic_subprocess"}
        self.assertEqual(len(expected), 86)
        selected = self.capture.TARGETS["test-store"]
        self.assertTrue(selected.include_library)
        self.assertEqual(selected.tests, tuple(sorted(expected)))
        self.assertEqual(self.capture.group_arguments("test-store"), [
            "-p", "rca-test", "--features", "local", "--lib",
            *[item for name in sorted(expected) for item in ("--test", name)],
        ])

    def test_persistence_capture_selects_private_library_fault_witnesses(self):
        self.assertTrue(self.capture.TARGETS["persistence-file"].include_library)
        self.assertEqual(self.capture.group_arguments("persistence-file"), [
            "-p", "rca-persistence", "--features", "file", "--lib",
            *[item for name in ("document", "file", "shared_document_session_replacement",
                               "shared_document", "shared_key_cache", "shared_subscription",
                               "staged_restoration", "shared_quiescence", "subscription_ownership_contracts")
              for item in ("--test", name)],
        ])

    def test_sqlite_captures_each_runtime_host_with_its_own_features(self):
        test_dir = SCRIPT.parents[1] / "crates/rca-sqlite/tests"
        all_hosts = {path.stem for path in test_dir.glob("*.rs")}
        json_hosts = {"json_edits", "json_groups", "json_paths"}
        self.assertLessEqual(json_hosts | {"json_rows"}, all_hosts)
        self.assertIn("rca_slots", all_hosts)
        for group, options, features, hosts in (
            ("sqlite-standalone", ["--no-default-features"], set(), all_hosts - {"rca_slots"} - json_hosts),
            ("sqlite-rca", ["--features", "rca"], {"default", "rca"}, all_hosts - json_hosts),
        ):
            with self.subTest(group=group):
                selected = self.capture.TARGETS[group]
                self.assertEqual(selected.features, features)
                self.assertEqual(self.capture.group_arguments(group), [
                    "-p", "rca-sqlite", *options, "--lib",
                    *[item for name in sorted(hosts) for item in ("--test", name)],
                ])
                self.assertEqual(self.capture.EXACT_CHILD_HOSTS[group, "live_queries"], 2)
                self.assertEqual(self.capture.EXACT_CHILD_HOSTS[group, "rca_sqlite"], 1)
                host = self.root / "live_queries-123"
                self.assertEqual(self.capture.host_arguments(group, ["test"], host),
                                 [str(host), "--nocapture", "--test-threads=1"])
                library = self.root / "rca_sqlite-123"
                self.assertEqual(self.capture.host_arguments(group, ["lib"], library),
                                 [str(library), "--nocapture", "--test-threads=1"])
        for group in ("sqlite-standalone", "sqlite-rca", "sqlite-derive"):
            self.assertEqual(self.capture.EXACT_CHILD_HOSTS[group, "database_cases"], 1)
            host = self.root / "database_cases-123"
            self.assertEqual(self.capture.host_arguments(group, ["test"], host),
                             [str(host), "--nocapture", "--test-threads=1"])
        self.assertEqual(self.capture.TARGETS["sqlite-json"].features, {"json"})
        self.assertEqual(self.capture.group_arguments("sqlite-json"), [
            "-p", "rca-sqlite", "--no-default-features", "--features", "json", "--lib",
            *[item for name in sorted(json_hosts) for item in ("--test", name)],
        ])
        self.assertEqual(self.capture.EXACT_CHILD_HOSTS["sqlite-json", "rca_sqlite"], 1)

    def test_diesel_sqlite_captures_owned_ast_passes_without_upstream_unit_tests(self):
        backend = "i-implement-a-third-party-backend-and-opt-into-breaking-changes"
        self.assertEqual(self.capture.group_arguments("diesel-sqlite"), [
            "-p", "rca-diesel", "--no-default-features", "--features", f"sqlite,{backend},libsqlite3-sys/bundled",
            "--test", "sqlite_ast_pass",
        ])
        self.assertEqual(self.capture.TARGETS["diesel-sqlite"].features,
                         {"__sqlite-shared", "sqlite", "std", backend})

    def fork_export_functions(self, package):
        return [{"name": f"_RNv_fixture{len(name)}{name}", "filenames": [
                    str(self.root / "dependencies" / package / "src" / relative)],
                 "regions": [[1, 1, 2, 1, 1, 0, 0, 0]]}
                for relative, names in self.capture.FORK_ROUTINES[package].items() for name in names]

    def test_fork_counters_must_execute_the_changed_definition(self):
        for package in ("rca-diesel", "rca-diesel-derives"):
            functions = self.fork_export_functions(package)
            def validate(items):
                self.capture.validate_fork_routines({"data": [{"functions": items}]}, self.root, package)
            validate(functions)
            for i, fn in enumerate(functions):
                for wrong in (dict(fn, regions=[[1, 1, 2, 1, 0, 0, 0, 0]]),
                              dict(fn, filenames=[str(self.root / "unrelated.rs")]),
                              dict(fn, regions=[[1, 1, 2, 1, 8, 0, 0, 1]])):
                    with self.subTest(package=package, fn=fn["name"], wrong=wrong), self.assertRaises(ValueError):
                        validate([*functions[:i], wrong, *functions[i + 1:]])

    def test_driver_name_coverage_includes_closures_and_both_branch_outcomes(self):
        package = "rca-diesel-derives"
        functions = self.fork_export_functions(package)
        resolver = next(fn for fn in functions if fn["name"].endswith("14renamed_diesel"))
        resolver["regions"] = [[10, 1, 10, 15, 5, 0, 0, 0], [20, 1, 20, 2, 5, 0, 0, 0]]
        child = {"name": "separate_closure", "filenames": resolver["filenames"],
                 "regions": [[14, 8, 14, 15, 0, 0, 0, 0]], "branches": [[15, 8, 15, 15, 1, 0, 0, 0, 4]]}
        def validate(*children):
            self.capture.validate_fork_routines({"data": [{"functions": functions + list(children)}]}, self.root, package)
        with self.assertRaisesRegex(ValueError, "14:8"):
            validate(child)
        child["regions"][0][4] = 1
        with self.assertRaisesRegex(ValueError, "15:8"):
            validate(child)
        # Multiple instantiations may cover different outcomes at the same source location.
        other_instance = dict(child, branches=[[15, 8, 15, 15, 0, 1, 0, 0, 4]])
        inherited = dict(child, name="upstream", regions=[[88, 35, 88, 44, 0, 0, 0, 0]],
                         branches=[[98, 45, 98, 50, 1, 0, 0, 0, 4]])
        validate(child, other_instance, inherited)

    def test_migrations_requires_the_nested_help_branch_not_just_display(self):
        root = SCRIPT.parents[1]
        source = root / "dependencies/rca-diesel-migrations/src/errors.rs"
        line = next(n for n, text in enumerate(source.read_text().splitlines(), 1) if "f.write_str(" in text)
        def validate(start, count, path):
            fn = {"name": "_RNv_fixture3fmt", "filenames": [str(path)],
                  "regions": [[start, 1, line + 3, 1, count, 0, 0, 0]]}
            self.capture.validate_migration_hint({"data": [{"functions": [fn]}]}, root)
        validate(line, 1, source)
        for start, count, path in ((line - 1, 8, source), (line, 0, source), (line, 3, self.root / "errors.rs")):
            with self.subTest(start=start, count=count, path=path), self.assertRaises(ValueError):
                validate(start, count, path)

    def test_sqlite_derive_captures_the_model_host_without_rca_or_default_features(self):
        self.assertEqual(self.capture.group_arguments("sqlite-derive"), [
            "-p", "rca-sqlite", "--no-default-features", "--features", "derive",
            "--test", "database_cases",
        ])
        host = self.artifact("database_cases", ["derive"], "sqlite-derive",
                             "crates/rca-sqlite", "rca_sqlite")
        host.update(package_id=f"path+file://{self.root / 'crates/rca-sqlite'}#0.1.0", fresh=False)
        target = self.root / "target/coverage/sqlite-derive"
        self.assertEqual(self.capture.parse_artifacts(json.dumps(host), self.root, target, "sqlite-derive"), [host])
        for wrong in ({"features": []}, {"features": ["default", "derive"]}, {"features": ["derive", "rca"]},
                      {"fresh": True}, {"package_id": "path+file:///foreign/rca-sqlite#0.1.0"}):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                self.capture.parse_artifacts(json.dumps(dict(host, **wrong)),
                                             self.root, target, "sqlite-derive")

    def test_only_native_file_host_includes_permission_qualification(self):
        for group, kind, name, expected in (
            ("persistence-file", ["test"], "file-123", ["--include-ignored"]),
            ("persistence-file", ["test"], "shared_document-123", []),
            ("persistence-file", ["lib"], "rca_persistence-123", []),
            ("core-minimal", ["test"], "file-123", []),
        ):
            executable = self.root / name
            with self.subTest(group=group, kind=kind, host=name):
                self.assertEqual(self.capture.host_arguments(group, kind, executable),
                                 [str(executable), *expected])

    def test_capture_rejects_missing_extra_or_misconfigured_test_hosts(self):
        for group, excluded in (("test-store", ("compiler_contracts", "panic_subprocess")),
                                ("persistence-file", ("allocation_controls",)),
                                ("sqlite-standalone", ("rca_slots",)),
                                ("sqlite-rca", ("live_query_costs",))):
            selected = self.capture.TARGETS[group]
            names = (selected.library, *selected.tests)
            rows = [self.artifact(name, features=sorted(selected.features), group=group,
                                  package=selected.directory, library=selected.library) for name in names]
            target = self.root / "target/coverage" / group
            with self.subTest(group=group):
                parsed = self.capture.parse_artifacts("\n".join(map(json.dumps, rows)), self.root, target, group)
                self.assertEqual([row["target"]["name"] for row in parsed], sorted(names))
                for bad in (rows[1:], rows + [rows[0]],
                            [dict(rows[0], features=["foreign-feature"]), *rows[1:]]):
                    with self.assertRaises(ValueError):
                        self.capture.parse_artifacts("\n".join(map(json.dumps, bad)), self.root, target, group)
                for name in excluded:
                    extra = self.artifact(name, features=sorted(selected.features), group=group,
                                          package=selected.directory, library=selected.library)
                    with self.subTest(excluded=name), self.assertRaises(ValueError):
                        self.capture.parse_artifacts("\n".join(map(json.dumps, [*rows, extra])), self.root, target, group)

    def test_environment_prevents_inherited_flags_profiles_wrappers_and_secret_dump(self):
        tools = {name: self.root / "toolchain/bin" / name for name in ("cargo", "rustc", "rustdoc")}
        env = self.capture.capture_environment({
            "PATH": "/usr/bin", "HOME": str(self.root), "RUSTFLAGS": "--cfg wrong",
            "CARGO_PROFILE_RELEASE_LTO": "true", "CARGO_ENCODED_RUSTFLAGS": "bad",
            "RUSTC_WRAPPER": "daemon", "LD_PRELOAD": "bad", "GITHUB_TOKEN": "secret",
        }, tools, self.root / "target")
        self.assertEqual(env["RUSTFLAGS"], "-C opt-level=s -C debuginfo=0 -C debug-assertions=yes -C overflow-checks=yes -C panic=unwind -C instrument-coverage -Z coverage-options=branch")
        self.assertEqual(env["RUSTC_WRAPPER"], "")
        self.assertEqual(env["CARGO_BUILD_JOBS"], "1")
        self.assertEqual(env["CARGO_PROFILE_TEST_OPT_LEVEL"], "0")
        self.assertEqual(env["CARGO_TARGET_DIR"], str(self.root / "target"))
        self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], str(self.root / "target"))
        for key in ("CARGO_PROFILE_RELEASE_LTO", "CARGO_ENCODED_RUSTFLAGS", "LD_PRELOAD", "GITHUB_TOKEN"):
            self.assertNotIn(key, env)

    def artifact(self, name, features=None, group="core-minimal", package="crates/rca-core", library="rca_core"):
        executable = self.root / "target/coverage" / group / "debug/deps" / (name + "-123")
        executable.parent.mkdir(parents=True, exist_ok=True)
        executable.write_text("object")
        return {"reason": "compiler-artifact", "package_id": f"path+file://repo/{package}#0.1.0",
                "manifest_path": str(self.root / package / "Cargo.toml"),
                "target": {"name": name, "kind": ["lib" if name == library else "test"]},
                "profile": {"test": True}, "features": ["local"] if features is None else features,
                "filenames": [str(executable)], "executable": str(executable)}

    def records(self):
        return [self.artifact(name) for name in
                ("rca_core", "store_actor", "local_store", "command_port", "removed_child", "local_removed_child")]

    def parse(self, rows):
        return self.capture.parse_artifacts("\n".join(map(json.dumps, rows)), self.root,
                                            self.root / "target/coverage/core-minimal", "core-minimal")

    def test_artifact_parser_binds_exact_core_package_features_and_hosts(self):
        hosts = self.parse(self.records())
        self.assertEqual([row["target"]["name"] for row in hosts],
                         ["command_port", "local_removed_child", "local_store", "rca_core", "removed_child", "store_actor"])
        for change in ("features", "manifest_path", "executable", "profile"):
            with self.subTest(change=change), self.assertRaises(ValueError):
                rows = self.records()
                rows[0][change] = {"features": ["local", "test-util"],
                                   "manifest_path": str(self.root / "crates/rca-test/Cargo.toml"),
                                   "executable": "/tmp/foreign-executable",
                                   "profile": {"test": False}}[change]
                self.parse(rows)

    def test_artifact_parser_rejects_missing_duplicate_extra_and_invalid_json(self):
        rows = self.records()
        for bad in (rows[:2], rows + [rows[0]], rows + [self.artifact("unselected")]):
            with self.subTest(count=len(bad)), self.assertRaises(ValueError):
                self.parse(bad)
        with self.assertRaises(ValueError):
            self.capture.parse_artifacts("not JSON", self.root, self.root / "target", "core-minimal")

    def test_artifact_parser_rejects_symlinked_cache_parent(self):
        rows = self.records()
        directory = self.root / "target/coverage/core-minimal/debug/deps"
        moved = directory.with_name("outside")
        directory.rename(moved)
        directory.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.parse(rows)

    def test_artifact_parser_uses_json_paths_in_configuration_directories(self):
        rows = self.records()
        target = self.root / "target/coverage/core-minimal"
        for row in rows:
            name = row["target"]["name"]
            executable = target / "debug/build" / (name + "-abc123") / name
            executable.parent.mkdir(parents=True)
            executable.write_bytes(b"selected test host")
            row.update(executable=str(executable), filenames=[str(executable)])
        self.assertEqual(len(self.parse(rows)), 6)

        foreign = self.root / "foreign-host"
        foreign.write_bytes(b"not in the declared build directory")
        for path in (foreign, target / ".." / ".." / ".." / "foreign-host"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.parse([dict(rows[0], executable=str(path), filenames=[str(path)]), *rows[1:]])

    def test_draft_self_selects_owned_engine_and_fork_diesel_rlibs(self):
        target = self.root / "target/coverage/sqlite-derive"
        target.mkdir(parents=True)
        index = "registry+https://github.com/rust-lang/crates.io-index"
        (self.root / "Cargo.lock").write_text(
            'version = 4\n\n[[package]]\nname = "rca-diesel"\nversion = "0.1.0"\n'
        )
        engine = target / "librca_sqlite-abc.rlib"
        diesel = target / "libdiesel-def.rlib"
        duplicate = target / "libdiesel-other.rlib"
        metadata = diesel.with_suffix(".rmeta")
        other = self.root / "libdiesel-foreign.rlib"
        link = target / "libdiesel-link.rlib"
        for path in (engine, diesel, duplicate, metadata, other):
            path.touch()
        link.symlink_to(diesel)
        package = self.root / "crates/rca-sqlite"
        engine_record = {
            "reason": "compiler-artifact", "package_id": f"path+file://{package}#0.1.0",
            "manifest_path": str(package / "Cargo.toml"),
            "target": {"name": "rca_sqlite", "kind": ["lib"], "crate_types": ["lib"]},
            "profile": {"test": False}, "features": ["derive"], "fresh": False,
            "filenames": [str(engine)], "executable": None,
        }
        driver = self.root / "dependencies/rca-diesel"
        diesel_record = dict(
            engine_record, package_id=f"path+{driver.as_uri()}#0.1.0",
            manifest_path=str(driver / "Cargo.toml"),
            target={"name": "diesel", "kind": ["lib"], "crate_types": ["lib"]},
            features=["sqlite"], fresh=True, filenames=[str(metadata), str(diesel)],
        )

        def parse(*records):
            return self.capture.draft_self_rlibs("\n".join(map(json.dumps, records)), self.root, target)

        self.assertEqual(parse(diesel_record, engine_record), {"rca_sqlite": engine, "upstream_diesel": diesel})
        for records in (
            (engine_record,), (diesel_record,), (engine_record, diesel_record, diesel_record),
            (dict(engine_record, features=["derive", "rca"]), diesel_record),
            (dict(engine_record, profile={"test": True}), diesel_record),
            (dict(engine_record, executable=str(engine)), diesel_record),
            (dict(engine_record, manifest_path=str(self.root / "foreign/Cargo.toml")), diesel_record),
            (dict(engine_record, package_id=f"path+file://{self.root}/foreign#0.1.0"), diesel_record),
            (engine_record, dict(diesel_record, package_id=f"path+file://{self.root}/diesel#0.0.0")),
            (engine_record, dict(diesel_record, package_id=f"path+{driver.as_uri()}#0.0.0")),
            (engine_record, dict(diesel_record, package_id=f"{index}#diesel@2.4.0")),
            (engine_record, dict(diesel_record, manifest_path=str(self.root / "foreign/Cargo.toml"))),
            (engine_record, dict(diesel_record, package_id="registry+https://elsewhere.invalid/index#diesel@2.4.0")),
            (engine_record, dict(diesel_record, package_id=f"{index}#diesel@2.3.0")),
            (engine_record, dict(diesel_record, features=[])),
            (engine_record, dict(diesel_record, filenames=[str(metadata)])),
            (engine_record, dict(diesel_record, filenames=[str(diesel), str(duplicate)])),
            (engine_record, dict(diesel_record, filenames=[str(other)])),
            (engine_record, dict(diesel_record, filenames=[str(link)])),
        ):
            with self.subTest(records=records), self.assertRaises(ValueError):
                parse(*records)

    def test_draft_self_requires_distinct_original_and_compiler_pid_profiles(self):
        old = "current-17-100_0.profraw"
        new = "current-42-100_0.profraw"
        other_module = "current-42-200_0.profraw"
        other_pid = "current-142-100_0.profraw"
        validate = self.capture.validate_draft_self_profiles
        validate({old, new}, {old}, {new, other_module}, 42)
        for selected, original, fresh in (
            ({new}, {old}, {new}),                       # No original expansion matched the ELF.
            ({old}, {old}, {new}),                       # No fresh profile matched the selected ELF.
            ({old, other_pid}, {old}, {other_pid}),       # A suffix match on the PID is not enough.
            ({old, new, other_module}, {old}, {new, other_module}),
            ({old, new}, {old, new}, {new}),             # A pre-existing profile is not fresh.
        ):
            with self.subTest(selected=selected, original=original, fresh=fresh), self.assertRaises(ValueError):
                validate(selected, original, fresh, 42)

    def test_macro_object_uses_json_path_without_filename_hash(self):
        target = self.root / "target/coverage/macros"
        dynamic = target / "debug/build/rca_macros-abc123/librca_macros.so"
        dynamic.parent.mkdir(parents=True)
        dynamic.write_bytes(b"instrumented macro object")
        record = {"reason": "compiler-artifact",
                  "package_id": f"path+file://{self.root / 'crates/rca-macros'}#0.1.0",
                  "manifest_path": str(self.root / "crates/rca-macros/Cargo.toml"),
                  "target": {"name": "rca_macros", "kind": ["proc-macro"],
                             "crate_types": ["proc-macro"]},
                  "profile": {"test": False}, "features": [], "fresh": False,
                  "filenames": [str(dynamic)], "executable": None}
        self.assertEqual(self.capture.parse_macro_object(json.dumps(record), self.root, target), record)
        sqlite = dict(record, features=["sqlite"])
        self.assertEqual(self.capture.parse_macro_object(json.dumps(sqlite), self.root, target, "sqlite-derive"), sqlite)
        json_macro = dict(record, features=["json"])
        self.assertEqual(self.capture.parse_macro_object(json.dumps(json_macro), self.root, target, "sqlite-json"), json_macro)
        for group, wrong in (("sqlite-derive", record), ("macros", sqlite), ("sqlite-json", sqlite),
                             ("sqlite-json", dict(record, features=["json", "sqlite"]))):
            with self.subTest(group=group), self.assertRaisesRegex(ValueError, "features"):
                self.capture.parse_macro_object(json.dumps(wrong), self.root, target, group)
        foreign = self.root / "librca_macros.so"
        foreign.write_bytes(b"foreign object")
        with self.assertRaises(ValueError):
            self.capture.parse_macro_object(json.dumps(dict(record, filenames=[str(foreign)])), self.root, target)

    def test_hashless_hosts_keep_required_serialisation(self):
        for group, name, extra in (
            ("macros", "reducer", ["--test-threads=1"]),
            ("core-terminal", "effects", ["--nocapture", "--test-threads=1"]),
            ("core-timers-rich", "lifecycle_registration_window", ["--nocapture", "--test-threads=1"]),
        ):
            path = self.root / name
            self.assertEqual(self.capture.host_arguments(group, ["test"], path), [str(path), *extra])

    def test_cold_registration_witnesses_use_the_rich_timer_configuration(self):
        names = {"lifecycle_registration_window", "listener_registration_window"}
        self.assertTrue(names.issubset(self.capture.TARGETS["core-timers-rich"].tests))
        self.assertTrue(names.isdisjoint(self.capture.TARGETS["core-timers-minimal"].tests))
        self.assertEqual(self.capture.host_arguments(
            "core-timers-rich", ["test"], Path("/tmp/listener_registration_window-123")),
            ["/tmp/listener_registration_window-123"])

    def test_added_groups_select_only_fixed_package_features_and_ordinary_hosts(self):
        expected = {
            "core-removal": (
                ["-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util"],
                ["removed_child", "local_removed_child", "stack_removed_child", "local_stack_removed_child",
                 "missing_children", "ephemeral"],
            ),
            "tokio": (
                ["-p", "rca-tokio"],
                ["rca_tokio", "async_cleanup_host", "client_clock", "panic_subprocess",
                 "synchronous_host", "thread_affine_host"],
            ),
            "listener-std": (
                ["-p", "rca-event-listener"],
                ["event_listener", "notify", "public_surface", "callback_contracts",
                 "first_use", "backend_contention", "notification_policy",
                 "panic_contracts", "blocking", "generic_contracts"],
            ),
            "listener-critical-section": (
                ["-p", "rca-event-listener", "--no-default-features", "--features", "critical-section"],
                ["event_listener", "notify", "public_surface", "callback_contracts",
                 "first_use", "backend_contention", "notification_policy", "panic_contracts"],
            ),
            "strategy-std": (
                ["-p", "rca-event-listener-strategy"],
                ["event_listener_strategy", "easy_wrapper", "public_contracts"],
            ),
        }
        for group, (prefix, names) in expected.items():
            with self.subTest(group=group):
                options = self.capture.group_arguments(group)
                self.assertEqual(options[:len(prefix)], prefix)
                suffix = options[len(prefix):]
                if group == "core-removal":
                    self.assertEqual(suffix, [item for name in names for item in ("--test", name)])
                else:
                    self.assertEqual(suffix, ["--lib", *[item for name in names[1:] for item in ("--test", name)]])
                self.assertNotIn("loom", options)

    def test_macro_and_timer_groups_select_fixed_existing_hosts(self):
        self.assertEqual(self.capture.group_arguments("core-reactions"), [
            "-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
            *[item for name in ("changed_reactions", "stack", "keyed", "keyed_batch_position", "shared_update", "on_change")
              for item in ("--test", name)],
        ])
        self.assertEqual(self.capture.group_arguments("macros"), [
            "-p", "rca-macros", "-p", "rust-composable-architecture",
            "--features", "rust-composable-architecture/macros", "--lib",
            *[item for name in ("action_paths", "aggregate_paths", "case_descriptors",
                               "dependency_client", "derive_dependency_key", "reducer",
                               "reducers", "snapshot_owned") for item in ("--test", name)],
        ])
        rich = ["-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util"]
        minimal = ["-p", "rca-core", "--no-default-features", "--features", "local"]
        self.assertEqual(self.capture.group_arguments("core-timers-rich"), [
            *rich, *[item for name in ("timers", "local_clock_timer", "named_operation_timers",
                                         "typed_transactions", "assertion_gate", "lifecycle_diagnostics",
                                         "delayed_scope_retirement", "named_operation_tasks", "local_runtime",
                                         "action_receipt_lifetime", "lifecycle_registration_window",
                                         "listener_registration_window")
                    for item in ("--test", name)],
        ])
        self.assertEqual(self.capture.group_arguments("core-timers-minimal"), [
            *minimal, *[item for name in ("timers", "local_clock_timer", "named_operation_timers",
                                            "typed_transactions") for item in ("--test", name)],
        ])

    def test_listener_gap_groups_select_one_host_without_library_or_loom(self):
        expected = {
            "listener-spin": ["-p", "rca-event-listener", "--no-default-features",
                              "--test", "backend_contention"],
            "listener-std-critical-section": ["-p", "rca-event-listener", "--features",
                                              "critical-section", "--test", "public_surface"],
        }
        for group, options in expected.items():
            with self.subTest(group=group):
                self.assertIn(group, self.capture.TARGETS)
                self.assertEqual(self.capture.group_arguments(group), options)
        with self.assertRaises(ValueError):
            self.capture.group_arguments("listener-unselected")

    def test_fold_command_group_selects_rich_unfiltered_integration_hosts(self):
        names = ("fold_local", "fold_gate", "fold_shape", "fold_terminal", "fold_selector_close",
                 "recipe_commands", "recipe_commands_local", "recipe_command_failures",
                 "command_port", "local_input_gate", "fold_views", "command_acquisition_admission",
                 "fold", "fold_input_gate", "fold_keyed")
        self.assertEqual(self.capture.group_arguments("core-fold-commands"), [
            "-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                self.assertEqual(self.capture.host_arguments("core-fold-commands", ["test"], executable),
                                 [str(executable)])

    def test_channel_overflow_groups_select_library_and_integration_hosts(self):
        executable = self.root / "async_channel-fixture"
        for group, options in (
            ("channel-overflow-std", ["-p", "rca-async-channel", "--lib"]),
            ("channel-overflow-nostd", ["-p", "rca-async-channel", "--no-default-features", "--lib"]),
        ):
            with self.subTest(group=group):
                self.assertIn(group, self.capture.TARGETS)
                self.assertEqual(self.capture.group_arguments(group), [
                    *options, *[item for name in ("bounded", "unbounded", "public_contracts")
                                for item in ("--test", name)],
                ])
                self.assertEqual(self.capture.host_arguments(group, ["lib"], executable),
                                 [str(executable), "--nocapture", "--test-threads=1"])
                self.assertEqual(self.capture.host_arguments(group, ["test"], executable), [str(executable)])
        self.assertEqual(self.capture.host_arguments("channel-overflow-other", ["lib"], executable),
                         [str(executable)])
        with self.assertRaises(ValueError):
            self.capture.group_arguments("channel-overflow-other")

    def test_observation_operation_group_selects_rich_unfiltered_integration_hosts(self):
        names = ("observation", "observation_adapters", "observation_scope_lifecycle",
                 "observation_waker_lifecycle", "observation_adapter_scopes", "named_operations",
                 "named_operation_races", "local_named_operations", "shared_value", "weak_scoped_store",
                 "captured_graph", "owned_snapshot")
        self.assertEqual(self.capture.group_arguments("core-observation-operations"), [
            "-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                self.assertEqual(self.capture.host_arguments("core-observation-operations", ["test"], executable),
                                 [str(executable)])

    def test_terminal_group_selects_rich_unfiltered_integration_hosts(self):
        names = ("clock_fixtures", "store_actor", "local_store", "effects", "terminal_unwind",
                 "lifecycle", "error_contracts", "debounce_throttle", "effect_send_lifetime")
        self.assertIn("core-terminal", self.capture.TARGETS)
        self.assertEqual(self.capture.group_arguments("core-terminal"), [
            "-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                expected = [str(executable)]
                if name == "effects":
                    expected.extend(("--nocapture", "--test-threads=1"))
                self.assertEqual(self.capture.host_arguments("core-terminal", ["test"], executable), expected)

    def test_test_store_group_selects_local_library_and_unfiltered_integration_hosts(self):
        names = sorted(path.stem for path in (SCRIPT.parents[1] / "crates/rca-test/tests").glob("*.rs")
                       if path.stem not in ("compiler_contracts", "panic_subprocess"))
        self.assertIn("test-store", self.capture.TARGETS)
        self.assertEqual(self.capture.group_arguments("test-store"), [
            "-p", "rca-test", "--features", "local", "--lib",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                self.assertEqual(self.capture.host_arguments("test-store", ["test"], executable),
                                 [str(executable)])
        executable = self.root / "rca_test-123"
        self.assertEqual(self.capture.host_arguments("test-store", ["lib"], executable),
                         [str(executable)])

    def test_services_group_selects_rich_unfiltered_integration_hosts(self):
        names = ("dependency_defaults", "dependency_preparation", "issue_operations", "issue_contexts",
                 "diagnostics", "diagnostics_checkpoint", "presentation", "fallible_effect", "fallible_effect_lifecycle",
                 "application_clients", "dependency_fixture", "dependency_scope", "issue_stubs", "issue_collector", "issues")
        self.assertIn("core-services", self.capture.TARGETS)
        self.assertEqual(self.capture.group_arguments("core-services"), [
            "-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                self.assertEqual(self.capture.host_arguments("core-services", ["test"], executable),
                                 [str(executable)])

    def test_persistence_file_group_selects_unfiltered_integration_hosts(self):
        names = ("document", "file", "shared_document_session_replacement",
                 "shared_document", "shared_key_cache", "shared_subscription", "staged_restoration",
                 "shared_quiescence", "subscription_ownership_contracts")
        self.assertIn("persistence-file", self.capture.TARGETS)
        self.assertEqual(self.capture.group_arguments("persistence-file"), [
            "-p", "rca-persistence", "--features", "file", "--lib",
            *[item for name in names for item in ("--test", name)],
        ])
        for name in names:
            executable = self.root / (name + "-123")
            with self.subTest(host=name):
                self.assertEqual(self.capture.host_arguments("persistence-file", ["test"], executable),
                                 [str(executable), *(["--include-ignored"] if name == "file" else [])])

    def test_macro_parser_requires_its_unit_executable_and_one_owned_dynamic_object(self):
        group = "macros"
        target = self.root / "target/coverage/macros"
        unit = self.artifact("rca_macros", [], group, "crates/rca-macros", "rca_macros")
        unit["target"]["kind"] = ["proc-macro"]
        unit["package_id"] = f"path+file://{self.root / 'crates/rca-macros'}#0.1.0"
        client_names = ("action_paths", "aggregate_paths", "case_descriptors",
                        "dependency_client", "derive_dependency_key", "reducer",
                        "reducers", "snapshot_owned")
        clients = [self.artifact(name, [], group, "crates/rca-macros", "rca_macros")
                   for name in client_names]
        for client in clients:
            client["package_id"] = unit["package_id"]
        facade = self.artifact("rust_composable_architecture", ["default", "macros"], group,
                               "crates/rust-composable-architecture", "rust_composable_architecture")
        facade["package_id"] = f"path+file://{self.root / 'crates/rust-composable-architecture'}#0.1.0"
        clients.append(facade)
        dynamic = target / "debug/deps/librca_macros-123abc.so"
        dynamic.write_bytes(b"instrumented macro object")
        macro = dict(unit, executable=None, filenames=[str(dynamic)],
                     profile={"test": False}, fresh=False,
                     target={"name": "rca_macros", "kind": ["proc-macro"],
                             "crate_types": ["proc-macro"]})

        def parse(rows):
            stream = "\n".join(map(json.dumps, rows))
            return (self.capture.parse_artifacts(stream, self.root, target, group),
                    self.capture.parse_macro_object(stream, self.root, target))

        hosts, owned = parse([unit, *clients, macro])
        self.assertEqual({row["target"]["name"] for row in hosts},
                         {"rca_macros", "rust_composable_architecture", *client_names})
        self.assertEqual(owned["filenames"], [str(dynamic)])
        for bad in (
            [unit, *clients[:-1], macro],
            [unit, *clients[:-1], dict(facade, features=["default"]), macro],
            [unit, *clients[:-1], dict(facade, package_id=unit["package_id"]), macro],
            [unit, *clients], [unit, *clients, macro, macro],
            [unit, *clients, dict(macro, manifest_path=str(self.root / "crates/rca-test/Cargo.toml"))],
            [unit, *clients, dict(macro, features=["test-util"])],
            [unit, *clients, dict(macro, package_id="path+file:///foreign/rca-macros#0.1.0")],
            [unit, *clients, dict(macro, filenames=[str(dynamic.with_suffix(".rlib"))])],
            [unit, *clients, dict(macro, profile={"test": True})],
            [unit, *clients, dict(macro, fresh=True)],
            [unit, *clients, {key: value for key, value in macro.items() if key != "fresh"}],
        ):
            with self.subTest(records=bad), self.assertRaises(ValueError):
                parse(bad)

    def test_macro_entry_validation_requires_each_owned_positive_body(self):
        source = str(self.root / "crates/rca-macros/src/lib.rs")
        entries = ("derive_snapshot", "reducer", "derive_case_descriptors", "standalone_dependency_key",
                   "derive_dependency_key", "derive_dependency_client", "derive_state_paths",
                   "derive_action_paths", "reducers",
                   "short_snapshot", "short_dependency_key", "short_state_paths", "short_action_paths",
                   "short_reducer", "short_reducers", "long_snapshot", "long_dependency_key",
                   "long_state_paths", "long_action_paths", "long_reducer", "long_reducers")
        functions = [{"name": f"_RNvCfixture_10rca_macros{len(name)}{name}",
                      "filenames": [source], "count": 0,
                      "regions": [[1, 1, 2, 1, 1, 0, 0, 0]]} for name in entries]
        data = {"data": [{"functions": functions}]}
        self.capture.validate_macro_entries(data, self.root)
        draft = dict(functions[0], name="_RNvCfixture_10rca_macros12derive_draft")
        self.capture.validate_macro_entries({"data": [{"functions": [draft]}]}, self.root, "sqlite-derive")
        json_fields = dict(draft, name="_RNvCfixture_10rca_macros18derive_json_fields")
        self.capture.validate_macro_entries({"data": [{"functions": [json_fields]}]}, self.root, "sqlite-json")
        with self.assertRaisesRegex(ValueError, "derive_json_fields"):
            self.capture.validate_macro_entries({"data": [{"functions": [draft]}]}, self.root, "sqlite-json")
        for missing in (functions, [dict(draft, regions=[[1, 1, 2, 1, 0, 0, 0, 0]])]):
            with self.assertRaisesRegex(ValueError, "derive_draft"):
                self.capture.validate_macro_entries({"data": [{"functions": missing}]}, self.root, "sqlite-derive")
        for i, entry in enumerate(entries):
            with self.subTest(missing=entry), self.assertRaisesRegex(ValueError, entry):
                self.capture.validate_macro_entries(
                    {"data": [{"functions": functions[:i] + functions[i + 1:]}]}, self.root)
        for bad in (
                    [*functions[:-1], dict(functions[-1], regions=[[1, 1, 2, 1, 0, 0, 0, 0]])],
                    [*functions[:-1], dict(functions[-1], filenames=[str(self.root / "foreign/lib.rs")])],
                    [*functions, functions[0]]):
            with self.subTest(functions=bad), self.assertRaises(ValueError):
                self.capture.validate_macro_entries({"data": [{"functions": bad}]}, self.root)

    def test_macro_reducer_requires_its_five_successful_nested_consumers(self):
        child_counts = (3, 3, 14, 1, 1)
        child = lambda passed: f"test result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
        parent = child(9)
        output = "".join(child(passed) for passed in child_counts) + parent
        self.assertEqual(self.capture.test_summary(output, macro_children=True)["macro_children"],
                         [dict(passed=passed, failed=0, ignored=0, measured=0, filtered_out=0)
                          for passed in child_counts])
        self.assertEqual(self.capture.host_arguments("macros", ["test"], Path("/tmp/reducer-abc")),
                         ["/tmp/reducer-abc", "--test-threads=1"])
        self.assertEqual(self.capture.host_arguments("macros", ["test"], Path("/tmp/action_paths-abc")),
                         ["/tmp/action_paths-abc"])
        for invalid in (
            "".join(child(passed) for passed in (3, 3, 13, 1, 1)) + parent,
            "".join(child(passed) for passed in (8, 8, 19, 1, 1)) + parent,
            "".join(child(passed) for passed in child_counts[:-1]) + parent,
            "".join(child(passed) for passed in (*child_counts[:-1], 2)) + parent,
            "".join(child(passed) for passed in (*child_counts, 1)) + parent,
            output.replace("3 passed; 0 failed", "3 passed; 1 failed", 1),
            "".join(child(passed) for passed in child_counts) + child(0),
            "".join(child(passed) for passed in child_counts) + child(8),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.capture.test_summary(invalid, macro_children=True)

    def test_added_group_artifacts_reject_foreign_package_features_and_hosts(self):
        cases = (
            ("core-removal", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["removed_child", "local_removed_child", "stack_removed_child", "local_stack_removed_child",
              "missing_children", "ephemeral"]),
            ("core-reactions", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["changed_reactions", "stack", "keyed", "keyed_batch_position", "shared_update", "on_change"]),
            ("core-fold-commands", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["fold_local", "fold_gate", "fold_shape", "fold_terminal", "fold_selector_close",
              "recipe_commands", "recipe_commands_local", "recipe_command_failures",
              "command_port", "local_input_gate", "fold_views", "command_acquisition_admission",
              "fold", "fold_input_gate", "fold_keyed"]),
            ("core-observation-operations", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["observation", "observation_adapters", "observation_scope_lifecycle",
              "observation_waker_lifecycle", "observation_adapter_scopes", "named_operations",
              "named_operation_races", "local_named_operations", "shared_value", "weak_scoped_store",
              "captured_graph", "owned_snapshot"]),
            ("core-terminal", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["clock_fixtures", "store_actor", "local_store", "effects", "terminal_unwind",
              "lifecycle", "error_contracts", "debounce_throttle", "effect_send_lifetime"]),
            ("core-services", "crates/rca-core", "rca_core", ["default", "diagnostics", "futures-stream", "local", "test-util"],
             ["dependency_defaults", "dependency_preparation", "issue_operations", "issue_contexts",
              "diagnostics", "diagnostics_checkpoint", "presentation", "fallible_effect", "fallible_effect_lifecycle",
              "application_clients", "dependency_fixture", "dependency_scope", "issue_stubs", "issue_collector", "issues"]),
            ("test-store", "crates/rca-test", "rca_test", ["local"],
             ["rca_test", *sorted(path.stem for path in (SCRIPT.parents[1] / "crates/rca-test/tests").glob("*.rs")
                                  if path.stem not in ("compiler_contracts", "panic_subprocess"))]),
            ("persistence-file", "crates/rca-persistence", "rca_persistence", ["default", "file"],
             ["rca_persistence", "document", "file", "shared_document_session_replacement",
              "shared_document", "shared_key_cache", "shared_subscription", "staged_restoration",
              "shared_quiescence", "subscription_ownership_contracts"]),
            ("tokio", "crates/rca-tokio", "rca_tokio", [],
             ["rca_tokio", "async_cleanup_host", "client_clock", "panic_subprocess", "synchronous_host", "thread_affine_host"]),
            ("listener-std", "dependencies/rca-event-listener", "event_listener", ["default", "parking", "std"],
             ["event_listener", "notify", "public_surface", "callback_contracts", "first_use", "backend_contention",
              "notification_policy", "panic_contracts", "blocking", "generic_contracts"]),
            ("listener-critical-section", "dependencies/rca-event-listener", "event_listener", ["critical-section"],
             ["event_listener", "notify", "public_surface", "callback_contracts", "first_use", "backend_contention",
              "notification_policy", "panic_contracts"]),
            ("listener-spin", "dependencies/rca-event-listener", "event_listener", [],
             ["backend_contention"]),
            ("listener-std-critical-section", "dependencies/rca-event-listener", "event_listener",
             ["critical-section", "default", "parking", "std"], ["public_surface"]),
            ("channel-overflow-std", "dependencies/rca-async-channel", "async_channel", ["default", "std"],
             ["async_channel", "bounded", "unbounded", "public_contracts"]),
            ("channel-overflow-nostd", "dependencies/rca-async-channel", "async_channel", [],
             ["async_channel", "bounded", "unbounded", "public_contracts"]),
            ("strategy-std", "dependencies/rca-event-listener-strategy", "event_listener_strategy", ["default", "std"],
             ["event_listener_strategy", "easy_wrapper", "public_contracts"]),
        )
        for group, package, library, features, names in cases:
            with self.subTest(group=group):
                self.assertIn(group, self.capture.TARGETS)
                rows = [self.artifact(name, features, group, package, library) for name in names]
                target = self.root / "target/coverage" / group

                def parse(records):
                    return self.capture.parse_artifacts("\n".join(map(json.dumps, records)), self.root, target, group)

                self.assertEqual({row["target"]["name"] for row in parse(rows)}, set(names))
                foreign_package = "crates/rca-core" if package == "crates/rca-test" else "crates/rca-test"
                for change, value in (("manifest_path", str(self.root / foreign_package / "Cargo.toml")),
                                      ("features", ["default", "test-util"]),
                                      ("target", {"name": names[0], "kind": ["test" if names[0] == library else "lib"]})):
                    invalid = [dict(row) for row in rows]
                    invalid[0][change] = value
                    with self.subTest(group=group, change=change), self.assertRaises(ValueError):
                        parse(invalid)
                with self.assertRaises(ValueError):
                    parse(rows[:-1])
                with self.assertRaises(ValueError):
                    parse([*rows, rows[0]])
                with self.assertRaises(ValueError):
                    parse([*rows, self.artifact("unselected", features, group, package, library)])
                if library not in names:
                    with self.assertRaises(ValueError):
                        parse([*rows, self.artifact(library, features, group, package, library)])
                if group == "core-services":
                    for wrong_features in ([name for name in features if name != "diagnostics"],
                                           [name for name in features if name != "test-util"],
                                           [*features, "allocation-measurement"]):
                        with self.subTest(group=group, features=wrong_features), self.assertRaises(ValueError):
                            parse([dict(rows[0], features=wrong_features), *rows[1:]])
                if group == "test-store":
                    with self.assertRaises(ValueError):
                        parse(rows[1:])
                    for wrong_features in ([], ["default", "local"], ["local", "test-util"]):
                        with self.subTest(group=group, features=wrong_features), self.assertRaises(ValueError):
                            parse([dict(rows[0], features=wrong_features), *rows[1:]])
                if group == "persistence-file":
                    for wrong_features in ([], ["default"], ["file"], ["default", "file", "local"]):
                        with self.subTest(group=group, features=wrong_features), self.assertRaises(ValueError):
                            parse([dict(rows[0], features=wrong_features), *rows[1:]])
                if group in ("listener-spin", "listener-std-critical-section"):
                    for wrong_features in (["default", "parking", "std"], ["critical-section"],
                                           [*features, "loom"], [*features, "portable-atomic"]):
                        with self.subTest(group=group, features=wrong_features), self.assertRaises(ValueError):
                            parse([dict(rows[0], features=wrong_features)])

    def test_snapshot_requires_clean_tracked_files_and_lock_and_detects_changes(self):
        def git(*args):
            return subprocess.run(["git", *args], cwd=self.root, check=True,
                                  capture_output=True, env=dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull))
        git("init", "-q")
        (self.root / "Cargo.lock").write_text("version = 4\n")
        (self.root / "source.rs").write_text("fn unchanged() {}\n")
        git("add", ".")
        git("-c", "user.name=Capture test", "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
        first = self.capture.source_snapshot(self.root)
        self.assertEqual(set(first["files"]), {"Cargo.lock", "source.rs"})
        self.assertEqual(first, self.capture.source_snapshot(self.root))
        (self.root / "source.rs").write_text("fn changed() {}\n")
        with self.assertRaises(ValueError):
            self.capture.source_snapshot(self.root)

    def test_command_retains_nonzero_stdout_stderr_and_status(self):
        prefix = self.root / "failed"
        with self.assertRaises(ValueError):
            self.capture.run_command([sys.executable, "-c", "import sys; print('kept'); print('error', file=sys.stderr); sys.exit(7)"],
                                     self.root, dict(os.environ), prefix, 10, minimum_free=0)
        self.assertEqual(prefix.with_suffix(".stdout").read_text(), "kept\n")
        self.assertEqual(prefix.with_suffix(".stderr").read_text(), "error\n")
        self.assertEqual(json.loads(prefix.with_suffix(".status.json").read_text())["returncode"], 7)

    def test_command_timeout_stops_and_preserves_failure(self):
        prefix = self.root / "timeout"
        with self.assertRaises(ValueError):
            self.capture.run_command([sys.executable, "-c", "import time; time.sleep(20)"],
                                     self.root, dict(os.environ), prefix, 0.05, minimum_free=0)
        self.assertEqual(json.loads(prefix.with_suffix(".status.json").read_text())["stop_reason"], "timeout")

    def test_command_low_disk_refuses_before_launch(self):
        prefix = self.root / "disk"
        with self.assertRaises(ValueError):
            self.capture.run_command([sys.executable, "-c", "raise SystemExit(0)"],
                                     self.root, dict(os.environ), prefix, 10, minimum_free=2**100)
        self.assertEqual(json.loads(prefix.with_suffix(".status.json").read_text())["stop_reason"], "low disk")

    def test_command_timeout_kills_descendant_even_when_parent_exits_on_term(self):
        ready = self.root / "child-ready"
        marker = self.root / "escaped-child"
        child = ("import signal,time; from pathlib import Path; "
                 "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                 f"Path({str(ready)!r}).write_text('ready'); time.sleep(1.3); "
                 f"Path({str(marker)!r}).write_text('escaped')")
        parent = ("import subprocess,sys,time; from pathlib import Path; "
                  f"subprocess.Popen([sys.executable, '-c', {child!r}]); "
                  "time.sleep(20)")
        with self.assertRaises(ValueError):
            self.capture.run_command([sys.executable, "-c", parent], self.root,
                                     dict(os.environ), self.root / "descendants", 1,
                                     minimum_free=0)
        self.assertTrue(ready.exists(), "child must install its signal handler before timeout")
        time.sleep(0.5)
        self.assertFalse(marker.exists(), "timed-out descendant escaped process-group cleanup")

    def test_command_rejects_successful_parent_with_live_descendant(self):
        marker = self.root / "late-profile"
        ready = self.root / "child-ready"
        release = self.root / "release-child"
        child = ("import signal,time; from pathlib import Path\n"
                 "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                 f"Path({str(ready)!r}).write_text('ready')\n"
                 f"release=Path({str(release)!r})\n"
                 "deadline=time.monotonic()+5\n"
                 "while time.monotonic()<deadline:\n"
                 " if release.exists():\n"
                 f"  Path({str(marker)!r}).write_text('late')\n"
                 "  break\n"
                 " time.sleep(0.01)\n")
        parent = ("import subprocess,sys,time; from pathlib import Path; "
                  f"subprocess.Popen([sys.executable, '-c', {child!r}])\n"
                  f"ready=Path({str(ready)!r})\n"
                  "for _ in range(500):\n"
                  " if ready.exists(): break\n"
                  " time.sleep(0.01)\n"
                  "else: raise RuntimeError('descendant did not become ready')\n")
        prefix = self.root / "residue"
        with self.assertRaises(ValueError):
            self.capture.run_command([sys.executable, "-c", parent], self.root,
                                     dict(os.environ), prefix, 10, minimum_free=0)
        self.assertTrue(ready.exists(), "child must ignore TERM before parent exits")
        self.assertEqual(json.loads(prefix.with_suffix(".status.json").read_text())["stop_reason"], "remaining descendants")
        release.write_text("release")
        time.sleep(0.6)
        self.assertFalse(marker.exists())

    def test_descendant_cleanup_oracle_rejects_an_escaped_child(self):
        real_killpg = os.killpg

        def leave_descendant_alive(group, sig):
            if sig in (signal.SIGTERM, signal.SIGKILL):
                return None
            return real_killpg(group, sig)

        with patch.object(self.capture.os, "killpg", side_effect=leave_descendant_alive):
            with self.assertRaises(AssertionError):
                self.test_command_rejects_successful_parent_with_live_descendant()
        self.assertTrue((self.root / "late-profile").exists())

    def test_tool_versions_reject_mixed_compiler_host_and_llvm_inputs(self):
        versions = {
            "rustc": "rustc 1.100.1 (fixture)\nrelease: 1.100.1\nhost: x86_64-unknown-linux-gnu\nLLVM version: 23.1.5\n",
            "cargo": "cargo 1.100.1 (fixture)\n", "rustdoc": "rustdoc 1.100.1 (fixture)\n",
            "llvm-profdata": "LLVM (http://llvm.org/):\n  LLVM version 23.1.5-rust-1.100.1-stable\n  Optimized build.\n",
            "llvm-cov": "LLVM (http://llvm.org/):\n  LLVM version 23.1.5-rust-1.100.1-stable\n  Optimized build.\n",
            "llvm-readobj": "LLVM (http://llvm.org/):\n  LLVM version 23.1.5-rust-1.100.1-stable\n  Optimized build.\n",
        }
        self.assertTrue(hasattr(self.capture, "validate_tool_versions"), "tool-version validation is missing")
        self.capture.validate_tool_versions(versions)
        for name, value in [
            ("rustc", versions["rustc"].replace("1.100.1", "1.99.0")),
            ("rustc", versions["rustc"].replace("x86_64-unknown-linux-gnu", "aarch64-apple-darwin")),
            ("cargo", "cargo 1.98.0\n"), ("rustdoc", "rustdoc 1.98.0\n"),
            ("llvm-profdata", versions["llvm-profdata"].replace("23.1.5", "23.1.1")),
            ("llvm-cov", versions["llvm-cov"].replace("1.100.1-stable", "1.99.0-stable")),
            ("llvm-readobj", versions["llvm-readobj"].replace("23.1.5", "23.1.4")),
        ]:
            with self.subTest(tool=name), self.assertRaises(ValueError):
                self.capture.validate_tool_versions(dict(versions, **{name: value}))

    def capture_fixture(self, mode="success", group="core-minimal"):
        package, package_name, library = "crates/rca-core", "rca-core", "rca_core"
        names = ["rca_core", "store_actor", "local_store", "command_port", "removed_child", "local_removed_child"]
        features = ["local"]
        options = ["-p", "rca-core", "--no-default-features", "--features", "local",
                   "--lib", *[item for name in names[1:] for item in ("--test", name)]]
        if group == "core-rich":
            names = [library, *self.capture.TARGETS[group].tests]
            features = sorted(self.capture.TARGETS[group].features)
            options = self.capture.group_arguments(group)
        if group == "test-store":
            package, package_name, library = "crates/rca-test", "rca-test", "rca_test"
            ordinary = {path.stem for path in (SCRIPT.parents[1] / "crates/rca-test/tests").glob("*.rs")}
            names = [library, *sorted(ordinary - {"compiler_contracts", "panic_subprocess"})]
            features = ["local"]
            options = ["-p", package_name, "--features", "local", "--lib",
                       *[item for name in names[1:] for item in ("--test", name)]]
        if group == "persistence-file":
            package, package_name, library = "crates/rca-persistence", "rca-persistence", "rca_persistence"
            names = [library, "document", "file", "shared_document_session_replacement", "shared_document",
                     "shared_key_cache", "shared_subscription", "staged_restoration", "shared_quiescence",
                     "subscription_ownership_contracts"]
            features = ["default", "file"]
            options = ["-p", package_name, "--features", "file", "--lib",
                       *[item for name in names[1:] for item in ("--test", name)]]
        if group == "core-terminal":
            names = ["clock_fixtures", "store_actor", "local_store", "effects", "terminal_unwind",
                     "lifecycle", "error_contracts", "debounce_throttle", "effect_send_lifetime"]
            features = ["default", "diagnostics", "futures-stream", "local", "test-util"]
            options = ["-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
                       *[item for name in names for item in ("--test", name)]]
        if group == "core-timers-rich":
            names = ["timers", "local_clock_timer", "named_operation_timers", "typed_transactions",
                     "assertion_gate", "lifecycle_diagnostics", "delayed_scope_retirement",
                     "named_operation_tasks", "local_runtime", "action_receipt_lifetime",
                     "lifecycle_registration_window", "listener_registration_window"]
            features = ["default", "diagnostics", "futures-stream", "local", "test-util"]
            options = ["-p", "rca-core", "--features", "diagnostics,futures-stream,local,test-util",
                       *[item for name in names for item in ("--test", name)]]
        if group in ("listener-spin", "listener-std-critical-section"):
            package, package_name, library = "dependencies/rca-event-listener", "rca-event-listener", "event_listener"
            if group == "listener-spin":
                names, features = ["backend_contention"], []
                options = ["-p", "rca-event-listener", "--no-default-features", "--test", "backend_contention"]
            else:
                names, features = ["public_surface"], ["critical-section", "default", "parking", "std"]
                options = ["-p", "rca-event-listener", "--features", "critical-section", "--test", "public_surface"]
        if group in ("channel-overflow-std", "channel-overflow-nostd"):
            package, package_name, library = "dependencies/rca-async-channel", "rca-async-channel", "async_channel"
            names = ["async_channel", "bounded", "unbounded", "public_contracts"]
            features = ["default", "std"] if group == "channel-overflow-std" else []
            options = ["-p", "rca-async-channel"]
            if group == "channel-overflow-nostd":
                options.append("--no-default-features")
            options.append("--lib")
            options.extend(item for name in names[1:] for item in ("--test", name))
        files = {".gitignore": "target/\n.tools/\n", "Cargo.lock": "version = 4\n",
                 "rust-toolchain.toml": '[toolchain]\nchannel = "1.100.1"\n',
                 "Cargo.toml": f'[workspace]\nmembers = ["{package}"]\n',
                 f"{package}/Cargo.toml": f'[package]\nname = "{package_name}"\nversion = "0.1.0"\n',
                 f"{package}/src/lib.rs": "pub fn fixture() {}\n"}
        for name, text in files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        for args in [("init", "-q"), ("add", "."), ("-c", "user.name=Capture test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")]:
            subprocess.run(["git", *args], cwd=self.root, env=env, check=True, capture_output=True)
        directory = self.root / ".tools"
        directory.mkdir()
        (directory / "mode").write_text(mode)
        host_code = f'''#!{sys.executable}
import os, subprocess, sys
from pathlib import Path
root = Path({str(self.root)!r})
assert Path.cwd() == root / {package!r}
assert os.environ["CARGO_MANIFEST_DIR"] == str(root / {package!r})
assert "LD_LIBRARY_PATH" in os.environ
raw = Path(os.environ["LLVM_PROFILE_FILE"].replace("%p", str(os.getpid())).replace("%m", "fixture").replace("%c", ""))
raw.parent.mkdir(parents=True, exist_ok=True)
raw.write_bytes(b"runtime profile")
mode = (root / ".tools/mode").read_text()
listener = {group!r} in ("listener-spin", "listener-std-critical-section")
channel_group = {group!r} in ("channel-overflow-std", "channel-overflow-nostd")
channel = channel_group and Path(__file__).name.startswith("async_channel-")
effects = {group!r} == "core-terminal" and Path(__file__).name.startswith("effects-")
lifecycle = {group!r} == "core-timers-rich" and Path(__file__).name.startswith("lifecycle_registration_window-")
persistence_library = {group!r} == "persistence-file" and Path(__file__).name.startswith("rca_persistence-")
if persistence_library:
    assert sys.argv[1:] == []
    (raw.parent / "current-child-fixture.profraw").write_bytes(b"runtime profile")
    if mode == "unexpected-persistence-child-summary":
        print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out")
if effects:
    assert sys.argv[1:] == ["--nocapture", "--test-threads=1"]
    children = 17 if mode == "missing-effect-child" else (19 if mode == "extra-effect-child" else 18)
    for index in range(children):
        if mode != "missing-effect-profile" or index != 17:
            (raw.parent / f"current-child-{{index}}-fixture.profraw").write_bytes(b"runtime profile")
        passed = 0 if mode == "empty-effect-child" and index == 0 else 1
        print(f"test result: ok. {{passed}} passed; 0 failed; 0 ignored; 0 measured; 33 filtered out")
    if mode == "extra-effect-profile":
        (raw.parent / "current-extra-fixture.profraw").write_bytes(b"runtime profile")
if lifecycle:
    assert sys.argv[1:] == ["--nocapture", "--test-threads=1"]
    children = 1 if mode == "missing-lifecycle-child" else (3 if mode == "extra-lifecycle-child" else 2)
    for index in range(children):
        if mode != "missing-lifecycle-profile" or index != 1:
            (raw.parent / f"current-child-{{index}}-fixture.profraw").write_bytes(b"runtime profile")
        passed = 0 if mode == "empty-lifecycle-child" and index == 0 else 1
        failed = 1 if mode == "failed-lifecycle-child" and index == 0 else 0
        filtered = 0 if mode == "unfiltered-lifecycle-child" else 4
        print(f"test result: ok. {{passed}} passed; {{failed}} failed; 0 ignored; 0 measured; {{filtered}} filtered out")
    if mode == "extra-lifecycle-profile":
        (raw.parent / "current-extra-fixture.profraw").write_bytes(b"runtime profile")
if channel:
    assert sys.argv[1:] == ["--nocapture", "--test-threads=1"]
    assert Path(os.environ["LLVM_PROFILE_FILE"]).name == "current-%p%c.profraw"
    assert os.environ["RUSTFLAGS"] == {self.capture.RUSTFLAGS!r} + " -C llvm-args=-runtime-counter-relocation"
    for index, previous in enumerate((0, 9223372036854775806, 9223372036854775807, 9223372036854775808, 18446744073709551615)):
        if mode != "missing-abort-profile" or index != 4:
            (raw.parent / f"current-{{os.getpid() + index + 1}}.profraw").write_bytes(b"runtime profile")
        status = "exit status: 0" if index < 3 else "signal: 6 (SIGABRT)"
        print(f"previous={{previous}}: {{status}}; stderr=", file=sys.stderr)
elif channel_group:
    assert sys.argv[1:] == []
    assert Path(os.environ["LLVM_PROFILE_FILE"]).name == "current-%p%c.profraw"
    assert os.environ["RUSTFLAGS"] == {self.capture.RUSTFLAGS!r} + " -C llvm-args=-runtime-counter-relocation"
if listener and not os.environ.get("CAPTURE_FIXTURE_CHILD"):
    assert sys.argv[1:] == ["--test-threads=1"]
    subprocess.run([sys.executable, __file__], env=dict(os.environ, CAPTURE_FIXTURE_CHILD="1"), check=True)
if mode == "source-change":
    (root / "crates/rca-core/src/lib.rs").write_text("pub fn changed() {{}}\\n")
if mode == "tool-change":
    with (root / ".tools/cc").open("a") as stream:
        stream.write("\\n# changed\\n")
if mode != "missing-summary":
    passed = 34 if effects else (5 if lifecycle else (0 if mode == "zero-tests" else 1))
    ignored = 0 if listener or channel or effects or lifecycle or {group!r} in ("test-store", "persistence-file") else 1
    if lifecycle and mode == "ignored-lifecycle-parent":
        passed, ignored = 4, 1
    print(f"test result: ok. {{passed}} passed; 0 failed; {{ignored}} ignored; 0 measured; 0 filtered out")
'''
        tool_code = f'''#!{sys.executable}
import json, os, sys
from pathlib import Path
root = Path({str(self.root)!r})
name = Path(sys.argv[0]).name
if name == "cargo":
    assert sys.argv[1:] == ["test", "--locked", "-j1", "--message-format=json-render-diagnostics", *{options!r}, "--no-run"]
    expected_flags = {self.capture.RUSTFLAGS!r}
    if {group!r} in ("channel-overflow-std", "channel-overflow-nostd"):
        expected_flags += " -C llvm-args=-runtime-counter-relocation"
    assert os.environ["RUSTFLAGS"] == expected_flags
    if (root / ".tools/mode").read_text() == "profiling-warning":
        print("LLVM Profile Warning: fixture build warning", file=sys.stderr)
    target = Path(os.environ["CARGO_TARGET_DIR"]) / "debug/deps"
    target.mkdir(parents=True, exist_ok=True)
    for host in {names!r}:
        executable = target / (host + "-fixture")
        executable.write_text({host_code!r})
        executable.chmod(0o755)
        print(json.dumps({{"reason": "compiler-artifact", "package_id": "path+file://fixture/{package_name}#0.1.0", "manifest_path": str(root / {package!r} / "Cargo.toml"), "target": {{"name": host, "kind": ["lib" if host == {library!r} else "test"]}}, "profile": {{"test": True}}, "features": {features!r}, "filenames": [str(executable)], "executable": str(executable)}}))
    raw = Path(os.environ["LLVM_PROFILE_FILE"].replace("%p", str(os.getpid())).replace("%m", "build"))
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(b"compiler profile must not merge")
elif name == "llvm-profdata":
    assert sys.argv[1:3] == ["merge", "-sparse"]
    profiles = sys.argv[3:sys.argv.index("-o")]
    assert profiles and all(Path(path).read_bytes() == b"runtime profile" for path in profiles)
    Path(sys.argv[sys.argv.index("-o") + 1]).write_bytes(b"merged runtime profile")
elif name == "llvm-cov":
    assert sys.argv[1:3] == ["export", "-format=text"]
    if (root / ".tools/mode").read_text() == "warning":
        print("warning: profile mismatch", file=sys.stderr)
    print(json.dumps({{"type": "llvm.coverage.json.export", "version": "2.0.1", "data": [{{"functions": [{{"name": "unwitnessed", "count": 0, "filenames": [str(root / {package!r} / "src/lib.rs")], "regions": [[1, 1, 1, 8, 0, 0, 0, 0]], "branches": [[1, 1, 1, 8, 0, 0, 0, 0, 4]], "mcdc_records": []}}]}}]}}))
'''
        tools = {}
        for name in ("cargo", "rustc", "rustdoc", "llvm-profdata", "llvm-cov", "llvm-readobj", "cc", "ld"):
            tools[name] = directory / name
            tools[name].write_text(tool_code)
            tools[name].chmod(0o755)
        return tools, self.root / "target/coverage-evidence" / group

    def run_capture_fixture(self, tools, output, platform="linux", group="core-minimal",
                            rustc_host="x86_64-unknown-linux-gnu"):
        self.assertTrue(hasattr(self.capture, "capture"), "capture orchestration is missing")
        def discover_tools(_root, destination):
            if group in ("channel-overflow-std", "channel-overflow-nostd"):
                (destination / "version-rustc.stdout").write_text(f"rustc 1.100.1 (fixture)\nhost: {rustc_host}\n")
            return tools
        with patch.object(self.capture, "discover_tools", side_effect=discover_tools), patch.object(self.capture.sys, "platform", platform), patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
            return self.capture.capture(self.root, group, output)

    def test_channel_std_capture_retains_continuous_profiles_and_checked_outcomes(self):
        self.check_channel_capture("channel-overflow-std")

    def test_test_store_capture_runs_its_complete_ordinary_roster(self):
        group = "test-store"
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        expected = {"rca_test", *self.capture.TARGETS[group].tests}
        self.assertEqual({host.name for host in (output / "hosts").iterdir()}, expected)
        self.assertEqual(len(expected), 87)
        for name in expected:
            host = output / "hosts" / name
            self.assertEqual(json.loads((host / "test-summary.json").read_text()),
                             dict(passed=1, failed=0, ignored=0, measured=0, filtered_out=0))
            self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 1)
        self.assertTrue(json.loads((output / "capture.json").read_text())["capture_complete"])

    def test_persistence_library_capture_merges_silent_child_profiles_without_relaxing_summaries(self):
        group = "persistence-file"
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        host = output / "hosts/rca_persistence"
        self.assertEqual(json.loads((host / "run.argv.json").read_text()),
                         [json.loads((host / "object.json").read_text())["retained"]])
        self.assertEqual(json.loads((host / "test-summary.json").read_text()),
                         dict(passed=1, failed=0, ignored=0, measured=0, filtered_out=0))
        self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 2)
        self.assertEqual((host / "runtime.profdata").read_bytes(), b"merged runtime profile")
        self.assertTrue(json.loads((output / "capture.json").read_text())["capture_complete"])

    def test_persistence_library_capture_rejects_unexpected_child_summaries(self):
        group = "persistence-file"
        tools, output = self.capture_fixture("unexpected-persistence-child-summary", group)
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, group=group)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertFalse(receipt["capture_complete"])
        self.assertIn("Expected one successful libtest summary", receipt["error"])

    def test_effect_capture_requires_all_eighteen_children_and_parent_profiles(self):
        group = "core-terminal"
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        host = output / "hosts/effects"
        summary = json.loads((host / "test-summary.json").read_text())
        self.assertEqual(summary["passed"], 34)
        self.assertEqual(len(summary["exact_children"]), 18)
        self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 19)
        self.assertTrue(json.loads((output / "capture.json").read_text())["capture_complete"])

    def test_effect_capture_rejects_missing_or_empty_children_and_missing_profiles(self):
        group = "core-terminal"
        errors = {
            "missing-effect-child": "effects host must report 18 successful exact-filtered children",
            "extra-effect-child": "effects host must report 18 successful exact-filtered children",
            "empty-effect-child": "Child did not finish one exact-filtered test",
            "missing-effect-profile": "effects host must retain 19 parent and child profiles",
            "extra-effect-profile": "effects host must retain 19 parent and child profiles",
        }
        for mode, expected_error in errors.items():
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                original_root = self.root
                self.root = Path(directory).resolve()
                try:
                    tools, output = self.capture_fixture(mode, group=group)
                    with self.assertRaises(ValueError):
                        self.run_capture_fixture(tools, output, group=group)
                    receipt = json.loads((output / "capture.json").read_text())
                    self.assertFalse(receipt["capture_complete"])
                    self.assertEqual(receipt["error"], expected_error)
                finally:
                    self.root = original_root

    def test_channel_nostd_capture_retains_continuous_profiles_and_checked_outcomes(self):
        self.check_channel_capture("channel-overflow-nostd")

    def test_lifecycle_capture_requires_both_children_and_three_same_object_profiles(self):
        group = "core-timers-rich"
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        host = output / "hosts/lifecycle_registration_window"
        summary = json.loads((host / "test-summary.json").read_text())
        self.assertEqual(summary["passed"], 5)
        self.assertEqual(summary["failed"], 0)
        self.assertEqual(summary["ignored"], 0)
        self.assertEqual(len(summary["exact_children"]), 2)
        for child in summary["exact_children"]:
            self.assertEqual(child, dict(passed=1, failed=0, ignored=0, measured=0, filtered_out=4))
        self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 3)
        obj = json.loads((host / "object.json").read_text())
        self.assertEqual(json.loads((host / "run.argv.json").read_text()),
                         [obj["retained"], "--nocapture", "--test-threads=1"])
        self.assertEqual(json.loads((host / "export.argv.json").read_text())[-2:],
                         ["-object", obj["retained"]])
        self.assertTrue(json.loads((output / "capture.json").read_text())["capture_complete"])

    def test_lifecycle_capture_rejects_missing_extra_or_invalid_children_and_profiles(self):
        group = "core-timers-rich"
        errors = {
            "missing-lifecycle-child": "lifecycle_registration_window host must report 2 successful exact-filtered children",
            "extra-lifecycle-child": "lifecycle_registration_window host must report 2 successful exact-filtered children",
            "empty-lifecycle-child": "Child did not finish one exact-filtered test",
            "failed-lifecycle-child": "Child did not finish one exact-filtered test",
            "unfiltered-lifecycle-child": "Child did not finish one exact-filtered test",
            "ignored-lifecycle-parent": "lifecycle_registration_window host must run its complete parent test cohort",
            "missing-lifecycle-profile": "lifecycle_registration_window host must retain 3 parent and child profiles",
            "extra-lifecycle-profile": "lifecycle_registration_window host must retain 3 parent and child profiles",
        }
        for mode, expected_error in errors.items():
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                original_root = self.root
                self.root = Path(directory).resolve()
                try:
                    tools, output = self.capture_fixture(mode, group=group)
                    with self.assertRaises(ValueError):
                        self.run_capture_fixture(tools, output, group=group)
                    receipt = json.loads((output / "capture.json").read_text())
                    self.assertFalse(receipt["capture_complete"])
                    self.assertEqual(receipt["error"], expected_error)
                    self.assertFalse((output / "hosts/lifecycle_registration_window/runtime.profdata").exists())
                finally:
                    self.root = original_root

    def check_channel_capture(self, group):
        self.assertIn(group, self.capture.TARGETS)
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        host = output / "hosts/async_channel"
        receipt = json.loads((output / "capture.json").read_text())
        self.assertTrue(receipt["capture_complete"])
        self.assertFalse(receipt["coverage_complete"])
        self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 6)
        self.assertEqual(len(json.loads((host / "overflow-outcomes.json").read_text())), 5)
        self.assertNotIn("exact_children", json.loads((host / "test-summary.json").read_text()))
        for name in ("bounded", "unbounded", "public_contracts"):
            integration = output / "hosts" / name
            self.assertEqual(len(json.loads((integration / "raw-sha256.json").read_text())), 1)
            self.assertFalse((integration / "overflow-outcomes.json").exists())
            self.assertEqual(json.loads((integration / "test-summary.json").read_text())["passed"], 1)
        record = json.loads(gzip.decompress((host / "export.json.gz").read_bytes()))["data"][0]["functions"][0]
        self.assertEqual(record["regions"][0][4], 0)
        self.assertEqual(record["branches"][0][4:6], [0, 0])

    def test_channel_capture_rejects_a_missing_aborted_child_profile(self):
        group = "channel-overflow-nostd"
        self.assertIn(group, self.capture.TARGETS)
        tools, output = self.capture_fixture("missing-abort-profile", group)
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, group=group)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertFalse((output / "hosts/async_channel/runtime.profdata").exists())

    def test_channel_capture_rejects_an_unqualified_host_before_building(self):
        group = "channel-overflow-std"
        self.assertIn(group, self.capture.TARGETS)
        tools, output = self.capture_fixture(group=group)
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, group=group, rustc_host="aarch64-unknown-linux-gnu")
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertFalse((output / "build.argv.json").exists())

    def test_channel_capture_rejects_build_stage_profiling_diagnostics(self):
        group = "channel-overflow-std"
        tools, output = self.capture_fixture("profiling-warning", group)
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, group=group)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertFalse(receipt["capture_complete"])
        self.assertIn("LLVM profiling diagnostics", receipt["error"])
        self.assertTrue((output / "hosts/async_channel/export.json.gz").exists())

    def test_listener_spin_capture_retains_exact_child_and_parent_profiles(self):
        self.check_listener_capture("listener-spin", "backend_contention")

    def test_listener_std_critical_capture_retains_exact_child_and_parent_profiles(self):
        self.check_listener_capture("listener-std-critical-section", "public_surface")

    def check_listener_capture(self, group, name):
        self.assertIn(group, self.capture.TARGETS)
        tools, output = self.capture_fixture(group=group)
        self.run_capture_fixture(tools, output, group=group)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertTrue(receipt["capture_complete"])
        self.assertFalse(receipt["coverage_complete"])
        self.assertEqual([host.name for host in (output / "hosts").iterdir()], [name])
        host = output / "hosts" / name
        self.assertEqual(len(json.loads((host / "raw-sha256.json").read_text())), 2)
        self.assertEqual(json.loads((host / "test-summary.json").read_text()),
                         {"passed": 1, "failed": 0, "ignored": 0, "measured": 0, "filtered_out": 0,
                          "exact_children": [{"passed": 1, "failed": 0, "ignored": 0,
                                              "measured": 0, "filtered_out": 0}]})

    def test_capture_retains_runtime_only_profiles_zeros_and_immutable_objects(self):
        tools, output = self.capture_fixture()
        self.run_capture_fixture(tools, output)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertTrue(receipt["capture_complete"])
        self.assertFalse(receipt["coverage_complete"])
        for prefix in ("source", "tools"):
            self.assertEqual(json.loads((output / f"{prefix}-before.json").read_text()), json.loads((output / f"{prefix}-after.json").read_text()))
        for name in ("rca_core", "store_actor", "local_store"):
            host = output / "hosts" / name
            self.assertTrue(list((host / "raw").glob("*.profraw")))
            self.assertEqual((host / "runtime.profdata").read_bytes(), b"merged runtime profile")
            record = json.loads(gzip.decompress((host / "export.json.gz").read_bytes()))["data"][0]["functions"][0]
            self.assertEqual(record["regions"][0][4], 0)
            self.assertEqual(record["branches"][0][4:6], [0, 0])
            self.assertEqual(json.loads((host / "run.status.json").read_text())["returncode"], 0)
            self.assertEqual(json.loads((host / "test-summary.json").read_text()),
                             {"passed": 1, "failed": 0, "ignored": 1, "measured": 0, "filtered_out": 0})
            retained = output / "objects" / (name + "-fixture")
            original = retained.read_bytes()
            (self.root / "target/coverage/core-minimal/debug/deps" / retained.name).write_bytes(b"cache changed")
            self.assertEqual(retained.read_bytes(), original)

    def test_channel_outcomes_require_exact_continuous_flags_profiles_and_boundaries(self):
        self.assertTrue(hasattr(self.capture, "channel_overflow_outcomes"))
        profiles = [self.root / f"current-{pid}.profraw" for pid in range(1, 7)]
        env = {"RUSTFLAGS": self.capture.RUSTFLAGS + " -C llvm-args=-runtime-counter-relocation",
               "LLVM_PROFILE_FILE": str(self.root / "current-%p%c.profraw")}
        rows = ["previous=0: exit status: 0; stderr=",
                "previous=9223372036854775806: exit status: 0; stderr=",
                "previous=9223372036854775807: exit status: 0; stderr=",
                "previous=9223372036854775808: signal: 6 (SIGABRT); stderr=",
                "previous=18446744073709551615: signal: 6 (SIGABRT) (core dumped); stderr=panic trace"]
        stderr = "\n".join(rows) + "\nadditional panic trace\n"
        expected = [{"previous": value, "exit_code": 0} for value in (0, 9223372036854775806, 9223372036854775807)]
        expected += [{"previous": value, "signal": 6} for value in (9223372036854775808, 18446744073709551615)]
        self.assertEqual(self.capture.channel_overflow_outcomes("", stderr, env, profiles), expected)
        invalid = [
            ("", stderr, dict(env, RUSTFLAGS=self.capture.RUSTFLAGS), profiles),
            ("", stderr, dict(env, RUSTFLAGS=env["RUSTFLAGS"] + " --cfg loom"), profiles),
            ("", stderr, dict(env, LLVM_PROFILE_FILE=str(self.root / "current-%p-%m.profraw")), profiles),
            ("", stderr, env, profiles[:-1]), ("", stderr, env, [*profiles, self.root / "current-7.profraw"]),
            ("", stderr, env, [*profiles[:-1], self.root / "current-6-fixture.profraw"]),
            ("", stderr, env, [*profiles[:-1], profiles[0]]),
            ("", "\n".join(rows[:-1]), env, profiles),
            ("", stderr + rows[0] + "\n", env, profiles),
            ("", stderr.replace("9223372036854775807", "9223372036854775805"), env, profiles),
            ("", stderr.replace("signal: 6 (SIGABRT)", "exit status: 0"), env, profiles),
            ("", stderr.replace("exit status: 0", "exit status: 1", 1), env, profiles),
            ("", "\n".join(reversed(rows)), env, profiles),
            (rows[0], stderr, env, profiles),
            ("LLVM Profile Error: broken\n", stderr, env, profiles),
            ("", stderr + "LLVM Profile Warning: broken\n", env, profiles),
        ]
        for stdout, err, environment, raw in invalid:
            with self.subTest(stdout=stdout, stderr=err, env=environment, profiles=raw), self.assertRaises(ValueError):
                self.capture.channel_overflow_outcomes(stdout, err, environment, raw)

    def test_capture_refuses_existing_evidence_and_non_linux_without_overwrite(self):
        tools, output = self.capture_fixture()
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, platform="darwin")
        output.mkdir(parents=True, exist_ok=True)
        sentinel = output / "retained-failure"
        sentinel.write_bytes(b"do not replace")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertEqual(sentinel.read_bytes(), b"do not replace")

    def test_capture_refuses_evidence_inside_reusable_target(self):
        tools, _ = self.capture_fixture()
        for relative in ("target/coverage/core-minimal/evidence",
                         "target/coverage-evidence/../coverage/core-minimal/evidence"):
            output = self.root / relative
            with self.subTest(path=relative), self.assertRaises(ValueError):
                self.run_capture_fixture(tools, output)
            self.assertFalse(output.exists())

    def test_capture_rejects_llvm_warning_and_retains_failed_evidence(self):
        tools, output = self.capture_fixture("warning")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertTrue(any("profile mismatch" in path.read_text() for path in output.rglob("*.stderr")))

    def test_capture_rejects_missing_libtest_summary_despite_successful_exit(self):
        tools, output = self.capture_fixture("missing-summary")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertEqual(json.loads((output / "hosts/command_port/run.status.json").read_text())["returncode"], 0)

    def test_capture_rejects_zero_tests_despite_successful_exit(self):
        tools, output = self.capture_fixture("zero-tests")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])

    def test_core_rich_rejects_a_successful_scoped_store_without_runtime_tests(self):
        group = "core-rich"
        tools, output = self.capture_fixture(group=group)
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output, group=group)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertFalse(receipt["capture_complete"])
        self.assertIn("scoped_store must pass runtime_contracts::", receipt["error"])

    def test_scoped_store_requires_each_runtime_contract_to_pass_once(self):
        names = (
            "manual::finite_wait_advances_shared_time_without_blocking",
            "manual::maximum_clock_wait_remains_pending",
            "manual::queued_future_drop_releases_the_queue_lock",
            "threaded::cancelling_an_unpolled_wait_does_not_advance_time",
            "threaded::elapsed_deadline_completes_on_first_poll",
            "threaded::finite_wait_advances_shared_time_then_yields",
            "threaded::join_all_joins_tasks_spawned_while_joining_a_parent",
            "threaded::maximum_deadline_does_not_complete_early",
        )
        lines = [f"test runtime_contracts::{name} ... ok" for name in names]
        validate = self.capture.validate_runtime_contracts
        validate("\n".join(reversed(lines)))
        for name, line in zip(names, lines):
            for replacement in ("", line.replace(" ... ok", " ... ignored"),
                                line + "\n" + line, line.replace(name, name + "_other")):
                with self.subTest(name=name, replacement=replacement), self.assertRaisesRegex(ValueError, name):
                    validate("\n".join(lines).replace(line, replacement))

    def test_libtest_summary_rejects_failed_filtered_or_ambiguous_runs(self):
        self.assertTrue(hasattr(self.capture, "test_summary"), "libtest summary validation is missing")
        good = "test result: ok. 2 passed; 0 failed; 3 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
        self.assertEqual(self.capture.test_summary(good)["ignored"], 3)
        for bad in (good.replace("0 failed", "1 failed"),
                    good.replace("0 filtered out", "1 filtered out"), good + good):
            with self.subTest(summary=bad), self.assertRaises(ValueError):
                self.capture.test_summary(bad)

    def test_listener_summary_accepts_only_successful_exact_children_before_parent(self):
        child = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out\n"
        parent = "test result: ok. 9 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out\n"
        with self.assertRaises(ValueError):
            self.capture.test_summary(child + parent)
        self.assertEqual(self.capture.test_summary(child + child + parent, allow_exact_children=True),
                         {"passed": 9, "failed": 0, "ignored": 1, "measured": 0,
                          "filtered_out": 0, "exact_children": [{"passed": 1, "failed": 0,
                          "ignored": 0, "measured": 0, "filtered_out": 9}] * 2})
        single = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
        self.assertEqual(self.capture.test_summary(single + single, allow_exact_children=True)["exact_children"],
                         [{"passed": 1, "failed": 0, "ignored": 0, "measured": 0, "filtered_out": 0}])
        for bad in (
            parent + parent,
            child,
            child.replace("1 passed", "0 passed") + parent,
            child.replace("9 filtered out", "8 filtered out") + parent,
            child.replace("0 ignored", "1 ignored") + parent,
            child.replace("test result: ok", "test result: FAILED") + parent,
            child + parent.replace("0 filtered out", "1 filtered out"),
            single * 3,
        ):
            with self.subTest(summary=bad), self.assertRaises(ValueError):
                self.capture.test_summary(bad, allow_exact_children=True)

    def test_only_listener_integration_parents_run_serial_libtest_threads(self):
        executable = self.root / "listener-fixture"
        for group in ("listener-std", "listener-critical-section", "listener-spin", "listener-std-critical-section"):
            with self.subTest(group=group):
                self.assertEqual(self.capture.host_arguments(group, ["test"], executable),
                                 [str(executable), "--test-threads=1"])
                self.assertEqual(self.capture.host_arguments(group, ["lib"], executable),
                                 [str(executable)])
        for group in ("core-minimal", "core-rich", "core-removal", "tokio", "strategy-std", "listener-unselected"):
            with self.subTest(group=group):
                self.assertEqual(self.capture.host_arguments(group, ["test"], executable),
                                 [str(executable)])

    def test_capture_detects_tool_change_after_host_execution(self):
        tools, output = self.capture_fixture("tool-change")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertNotEqual(json.loads((output / "tools-before.json").read_text()), json.loads((output / "tools-after.json").read_text()))

    def test_capture_detects_source_change_after_host_execution(self):
        tools, output = self.capture_fixture("source-change")
        with self.assertRaises(ValueError):
            self.run_capture_fixture(tools, output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertNotEqual((self.root / "crates/rca-core/src/lib.rs").read_text(), "pub fn fixture() {}\n")

    def macro_capture_fixture(self, positive=True, warning=False, foreign_id="bb", group="macros",
                              object_ids=("cc",), rejection_id="cc", draft_self_id="cc", renamed_id="ff",
                              transitive_id="ff", driver_error_id="ff"):
        """Supply Cargo records and separate fake compiler and runtime profiles."""
        tools, _ = self.capture_fixture()
        rejection_spec = importlib.util.spec_from_file_location(
            "fixture_macro_rejections", SCRIPT.with_name("capture_macro_rejections.py"))
        rejections = importlib.util.module_from_spec(rejection_spec)
        rejection_spec.loader.exec_module(rejections)
        cases = rejections.GROUP_CASES[group]
        for _, source, manifest, _ in cases:
            for relative in (source, manifest + "/Cargo.toml"):
                destination = self.root / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes((SCRIPT.parents[1] / relative).read_bytes())
        macro_source = self.root / "crates/rca-macros/src/lib.rs"
        macro_source.parent.mkdir(parents=True, exist_ok=True)
        macro_source.write_text("pub fn fixture() {}\n")
        (self.root / "crates/rca-macros/Cargo.toml").write_text(
            '[package]\nname = "rca-macros"\nversion = "0.1.0"\n')
        env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        manifests = sorted({manifest + "/Cargo.toml" for _, _, manifest, _ in cases})
        if group == "sqlite-derive":
            fixture = Path("crates/rca-macros/tests/fixtures/diesel-self")
            for name in ("Cargo.toml", "src/lib.rs", "caller.rs", "direct/Cargo.toml", "direct/lib.rs",
                         "renamed/Cargo.toml", "renamed/lib.rs", "transitive/Cargo.toml", "transitive/lib.rs"):
                destination = self.root / fixture / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes((SCRIPT.parents[1] / fixture / name).read_bytes())
            for name in ("fail_driver_alias.rs", "fail_driver_table.rs"):
                relative = Path("crates/rca-macros/tests/ui/sqlite") / name
                (self.root / relative).write_bytes((SCRIPT.parents[1] / relative).read_bytes())
            manifest = fixture.parent / "manifest-reading/reserved-driver/Cargo.toml"
            (self.root / manifest).parent.mkdir(parents=True, exist_ok=True)
            (self.root / manifest).write_bytes((SCRIPT.parents[1] / manifest).read_bytes())
            (self.root / "Cargo.lock").write_bytes((SCRIPT.parents[1] / "Cargo.lock").read_bytes())
            manifests.append("Cargo.lock")
        subprocess.run(["git", "add", "--", "crates/rca-macros", *manifests], cwd=self.root, env=env, check=True)
        subprocess.run(["git", "-c", "user.name=Capture test", "-c", "user.email=test@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "-qm", "macro fixture"],
                       cwd=self.root, env=env, check=True)

        def fake_run(argv, cwd, command_env, prefix, _timeout, minimum_free=0):
            self.capture.write_json(prefix.with_suffix(".argv.json"), list(map(str, argv)))
            name = prefix.name
            output = b""
            stderr = b""
            returncode = 0
            pid = 22
            if name == "build":
                self.assertEqual(argv[1:-1], ["test", "--locked", "-j1",
                                                "--message-format=json-render-diagnostics",
                                                *self.capture.group_arguments(group)])
                target = Path(command_env["CARGO_TARGET_DIR"]) / "debug/deps"
                target.mkdir(parents=True)
                if group.startswith("sqlite-"):
                    hosts = [(name, "rca-sqlite", "test", [group.removeprefix("sqlite-")])
                             for name in self.capture.TARGETS[group].tests]
                    if group == "sqlite-json":
                        hosts.append(("rca_sqlite", "rca-sqlite", "lib", ["json"]))
                else:
                    hosts = [("rca_macros", "rca-macros", "proc-macro", []),
                             *((name, "rca-macros", "test", []) for name in self.capture.TARGETS[group].tests),
                             ("rust_composable_architecture", "rust-composable-architecture", "lib", ["default", "macros"])]
                records = []
                for selected, package, kind, features in hosts:
                    executable = target / (selected + "-123abc")
                    executable.write_bytes(b"libtest object")
                    package_path = self.root / "crates" / package
                    records.append({"reason": "compiler-artifact",
                                    "package_id": f"path+file://{package_path}#0.1.0",
                                    "manifest_path": str(package_path / "Cargo.toml"),
                                    "target": {"name": selected, "kind": [kind]},
                                    "profile": {"test": True}, "features": features, "fresh": False,
                                    "filenames": [str(executable)], "executable": str(executable)})
                if group == "sqlite-derive":
                    # Cargo may isolate each package's compiler outputs instead of using one deps directory.
                    transitive = target.parent / "build/diesel_derives/93517481c6e9578d/out"
                    transitive.mkdir(parents=True)
                    derives = transitive / "libdiesel_derives-93517481c6e9578d.so"
                    derives.write_bytes(b"diesel derive object")
                    fork = self.root / "dependencies/rca-diesel-derives"
                    records.append({"reason": "compiler-artifact", "target": {"name": "diesel_derives",
                                    "kind": ["proc-macro"], "crate_types": ["proc-macro"]}, "filenames": [str(derives)],
                                    "package_id": f"path+{fork.as_uri()}#0.1.0", "fresh": False,
                                    "manifest_path": str(fork / "Cargo.toml"), "features": ["default", "sqlite"],
                                    "profile": {"test": False}, "executable": None})
                    for selected, pkg_id, manifest, features in (
                        ("rca_sqlite", f"path+file://{self.root / 'crates/rca-sqlite'}#0.1.0",
                         self.root / "crates/rca-sqlite/Cargo.toml", ["derive"]),
                        ("diesel", f"path+{(self.root / 'dependencies/rca-diesel').as_uri()}#0.1.0",
                         self.root / "dependencies/rca-diesel/Cargo.toml", ["sqlite"]),
                    ):
                        library = target / f"lib{selected}-fixture.rlib"
                        library.write_bytes(b"caller dependency")
                        records.append({
                            "reason": "compiler-artifact", "package_id": pkg_id, "manifest_path": str(manifest),
                            "target": {"name": selected, "kind": ["lib"], "crate_types": ["lib"]},
                            "profile": {"test": False}, "features": features, "fresh": False,
                            "filenames": [str(library)], "executable": None,
                        })
                library = target / "librca_macros-123abc.so"
                library.write_bytes(b"macro dynamic object")
                records.append({"reason": "compiler-artifact",
                                "package_id": f"path+file://{self.root / 'crates/rca-macros'}#0.1.0",
                                "manifest_path": str(self.root / "crates/rca-macros/Cargo.toml"),
                                "target": {"name": "rca_macros", "kind": ["proc-macro"],
                                           "crate_types": ["proc-macro"]},
                                "profile": {"test": False}, "features": self.capture.COMPILER_MACROS[group][0],
                                "fresh": False,
                                "filenames": [str(library)], "executable": None})
                output = "\n".join(map(json.dumps, records)).encode()
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", "1").replace("%m", "777_0"))
                raw.write_bytes(b"compiler profile")
                if group == "sqlite-derive":
                    (raw.parent / "current-2-888_0.profraw").write_bytes(b"foreign build script")
                    (raw.parent / "current-1-999_0.profraw").write_bytes(b"diesel derive profile")
            elif name in {case[0] for case in cases}:
                index, case = next((index, case) for index, case in enumerate(cases)
                                   if case[0] == name)
                self.assertEqual(Path(argv[-1]), self.root / case[1])
                self.assertIn("--emit=metadata", argv)
                self.assertEqual(command_env["CARGO_MANIFEST_DIR"], str(self.root / case[2]))
                summary = ("aborting due to 1 previous error" if len(case[3]) == 1
                           else f"aborting due to {len(case[3])} previous errors")
                diagnostics = [{"$message_type": "diagnostic", "level": "error", "message": message}
                               for message in (*case[3], summary)]
                stderr = ("\n".join(map(json.dumps, diagnostics)) + "\n").encode()
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", str(index + 11))
                           .replace("%m", "777_0"))
                raw.write_bytes(b"compiler profile")
                returncode = 1
            elif name == "draft-self":
                self.assertEqual(argv[0], str(tools["rustc"]))
                for option in ("--crate-name=diesel", "--crate-type=lib", "--edition=2024", "--emit=metadata"):
                    self.assertIn(option, argv)
                self.assertNotIn("CARGO_TARGET_TMPDIR", command_env)
                fixture = self.root / "crates/rca-macros/tests/fixtures/diesel-self"
                self.assertEqual(command_env["CARGO_PKG_NAME"], "rca-diesel")
                self.assertEqual(command_env["CARGO_CRATE_NAME"], "diesel")
                self.assertEqual(Path(command_env["CARGO_MANIFEST_DIR"]), fixture)
                self.assertEqual(Path(argv[-1]), fixture / "src/lib.rs")
                deps = Path(command_env["CARGO_TARGET_DIR"]) / "debug/deps"
                self.assertEqual({argv[i + 1] for i, flag in enumerate(argv) if flag == "--extern"},
                                 {f"rca_macros={deps}/librca_macros-123abc.so",
                                  f"upstream_diesel={deps}/libdiesel-fixture.rlib"})
                self.assertEqual(sorted(argv[i + 1] for i, flag in enumerate(argv) if flag == "-L"), [
                    f"dependency={deps.parent}/build/diesel_derives/93517481c6e9578d/out",
                    f"dependency={deps}",
                ])
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", "22").replace("%m", "777_0"))
                raw.write_bytes(b"compiler profile")
                (Path(argv[argv.index("--out-dir") + 1]) / "libdiesel.rmeta").write_bytes(b"caller metadata")
            elif name in ("draft-direct", "draft-renamed"):
                case = name.removeprefix("draft-")
                crate = name.replace("-", "_")
                alias, pid = ("diesel", 41) if case == "direct" else ("engine", 42)
                self.assertEqual(cwd, self.root / "crates/rca-macros/tests/fixtures/diesel-self" / case)
                self.assertEqual((command_env["CARGO_MANIFEST_DIR"], command_env["CARGO_PKG_NAME"],
                                  command_env["CARGO_CRATE_NAME"]), (str(cwd), name, crate))
                self.assertEqual(Path(argv[-1]), cwd / "lib.rs")
                self.assertIn(f"--crate-name={crate}", argv)
                deps = Path(command_env["CARGO_TARGET_DIR"]) / "debug/deps"
                self.assertEqual({argv[i + 1] for i, flag in enumerate(argv) if flag == "--extern"},
                                 {f"rca_macros={deps}/librca_macros-123abc.so",
                                  f"{alias}={deps}/libdiesel-fixture.rlib"})
                for label, contents in (("777_0", b"compiler profile"), ("999_0", b"diesel derive profile")):
                    Path(command_env["LLVM_PROFILE_FILE"].replace("%p", str(pid)).replace("%m", label)).write_bytes(contents)
                (Path(argv[argv.index("--out-dir") + 1]) / f"lib{crate}.rmeta").write_bytes(b"caller metadata")
            elif name == "merge":
                profiles = [Path(item) for item in argv[3:argv.index("-o")]]
                expected = b"compiler profile" if prefix.parent.name in ("macro-object", "rejections") else b"runtime profile"
                if prefix.parent.name == "diesel-derives-object":
                    expected = b"diesel derive profile"
                self.assertTrue(profiles)
                self.assertTrue(all(item.read_bytes() == expected for item in profiles))
                Path(argv[-1]).write_bytes(b"merged " + expected)
            elif name == "downstream":
                self.assertEqual(cwd, self.root / "tests/downstream-sqlite-dsl")
                self.assertEqual(Path(argv[-1]), cwd / "tests/expressions.rs")
                self.assertIn("--test", argv)
                self.assertEqual(command_env["CARGO_MANIFEST_DIR"], str(cwd))
                self.assertEqual(argv.count("--extern"), 1)
                deps = Path(command_env["CARGO_TARGET_DIR"]) / "debug/deps"
                self.assertEqual(argv[argv.index("--extern") + 1], f"gen={deps}/librca_sqlite-fixture.rlib")
                Path(argv[argv.index("-o") + 1]).touch()
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", "22").replace("%m", "999_0"))
                raw.write_bytes(b"diesel derive profile")
            elif name == "transitive":
                caller = self.root / "crates/rca-macros/tests/fixtures/diesel-self/transitive"
                self.assertEqual(cwd, caller)
                self.assertEqual(Path(argv[-1]), caller / "lib.rs")
                self.assertEqual(command_env["CARGO_PKG_NAME"], "query-transitive")
                self.assertNotIn("CARGO_TARGET_TMPDIR", command_env)
                self.assertEqual(argv.count("--extern"), 1)
                bridge = prefix.parent.parent / "macro-object/libdraft_direct.rmeta"
                self.assertEqual(bridge.read_bytes(), b"caller metadata")
                self.assertEqual(argv[argv.index("--extern") + 1], f"app_db={bridge}")
                Path(argv[argv.index("-o") + 1]).write_bytes(b"transitive caller metadata")
                pid = 43
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", str(pid)).replace("%m", "999_0"))
                raw.write_bytes(b"diesel derive profile")
            elif name in rejections.DRIVER_ERRORS:
                expected = rejections.DRIVER_ERRORS[name]
                pid, manifest, source = {
                    "driver-alias": (44, "manifest-reading/reserved-driver", "fail_driver_alias.rs"),
                    "facade-alias": (45, "manifest-reading/reserved-sqlite", "fail_driver_alias.rs"),
                    "table-errors": (46, "diesel-self/transitive", "fail_driver_table.rs"),
                }[name]
                self.assertEqual(cwd, self.root / "crates/rca-macros/tests/fixtures" / manifest)
                self.assertEqual(command_env["CARGO_MANIFEST_DIR"], str(cwd))
                self.assertEqual(Path(argv[-1]), self.root / "crates/rca-macros/tests/ui/sqlite" / source)
                self.assertIn("--error-format=json", argv)
                self.assertEqual(argv[argv.index("--extern") + 1],
                                 f"app_db={prefix.parent.parent / 'macro-object/libdraft_direct.rmeta'}")
                diagnostics = [{"$message_type": "diagnostic", "level": "error", "message": message}
                               for message in (*expected, f"aborting due to {len(expected)} previous errors")]
                stderr = ("\n".join(map(json.dumps, diagnostics)) + "\n").encode()
                returncode = 1
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", str(pid)).replace("%m", "999_0"))
                raw.write_bytes(b"diesel derive profile")
            elif argv[1:2] == ["--notes"]:
                driver = prefix.parent.name == "diesel-derives-object"
                self.assertEqual(Path(argv[2]).read_bytes(), b"diesel derive object" if driver else b"macro dynamic object")
                output = "".join(f"        Build ID: {value}\n" for value in (("ff",) if driver else object_ids)).encode()
            elif argv[1:3] == ["show", "--binary-ids"]:
                profile = Path(argv[-1])
                build_id = {b"child compiler profile": foreign_id, b"compiler profile": "cc",
                            b"foreign build script": "dd", b"runtime profile": "aa",
                            b"diesel derive profile": "ff"}[profile.read_bytes()]
                if profile.name == "current-11-777_0.profraw":
                    build_id = rejection_id
                if profile.name == "current-22-777_0.profraw":
                    build_id = draft_self_id
                if profile.name == "current-22-999_0.profraw":
                    build_id = renamed_id
                if profile.name == "current-43-999_0.profraw":
                    build_id = transitive_id
                if profile.name == "current-44-999_0.profraw":
                    build_id = driver_error_id
                output = f"Instrumentation level: Front-end\nBinary IDs: \n{build_id}\n".encode()
            elif name == "export":
                if prefix.parent.name in ("macro-object", "rejections"):
                    self.assertIn("--check-binary-ids", argv)
                    self.assertTrue(argv[-1].endswith(".so"))
                    self.assertEqual(Path(argv[-1]).read_bytes(), b"macro dynamic object")
                    functions = [{"name": f"_RNvCfixture_10rca_macros{len(entry)}{entry}",
                                  "filenames": [str(macro_source)], "count": 0,
                                  "regions": [[1, 1, 2, 1, int(positive or prefix.parent.name == "rejections"
                                                                or entry not in ("reducers", "derive_draft")), 0, 0, 0]]}
                                 for entry in self.capture.COMPILER_MACROS[group][1]]
                    stderr = b"warning: profile mismatch\n" if warning else b""
                elif prefix.parent.name == "diesel-derives-object":
                    self.assertIn("--check-binary-ids", argv)
                    self.assertEqual(Path(argv[-1]).read_bytes(), b"diesel derive object")
                    functions = self.fork_export_functions("rca-diesel-derives")
                else:
                    self.assertFalse(argv[-1].endswith(".so"))
                    functions = [{"name": "runtime", "filenames": [str(macro_source)],
                                  "count": 0, "regions": [[1, 1, 2, 1, 0, 0, 0, 0]]}]
                output = json.dumps({"data": [{"functions": functions}]}).encode()
            elif name == "run":
                raw = Path(command_env["LLVM_PROFILE_FILE"].replace("%p", "22").replace("%m", "111_0"))
                raw.write_bytes(b"runtime profile")
                if prefix.parent.name == "reducer":
                    (raw.parent / "current-20-222_0.profraw").write_bytes(b"child compiler profile")
                    (raw.parent / "current-24-111_0.profraw").write_bytes(b"runtime profile")
                    output = b"".join(
                        f"test result: ok. {count} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n".encode()
                        for count in (3, 3, 14, 1, 1, 9)
                    )
                elif prefix.parent.name in ("database_cases", "rca_sqlite"):
                    (raw.parent / "current-24-111_0.profraw").write_bytes(b"runtime profile")
                    output = (b"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out\n"
                              b"test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n")
                else:
                    output = b"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
            else:
                self.fail(f"Unexpected capture command: {prefix}")
            prefix.with_suffix(".stdout").write_bytes(output)
            prefix.with_suffix(".stderr").write_bytes(stderr)
            self.capture.write_json(prefix.with_suffix(".status.json"),
                                    {"returncode": returncode, "stop_reason": None, "pid": pid})
            if returncode:
                raise ValueError(f"Command failed; see {prefix}.status.json")

        return tools, fake_run, self.root / "target/coverage-evidence" / group

    def test_sqlite_derive_runtime_success_cannot_replace_compiler_evidence(self):
        tools, fake_run, output = self.macro_capture_fixture(positive=False, group="sqlite-derive")
        with patch.object(self.capture, "discover_tools", return_value=tools), \
                patch.object(self.capture, "run_command", side_effect=fake_run), \
                patch.object(self.capture.sys, "platform", "linux"), \
                patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)), \
                self.assertRaises(ValueError):
            self.capture.capture(self.root, "sqlite-derive", output)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertFalse(receipt["capture_complete"])
        self.assertIn("no positive owned region: derive_draft", receipt["error"])
        rejection = json.loads((output / "macro-object/rejections/receipt.json").read_text())
        self.assertEqual([r["case"] for r in rejection["invocations"]],
                         ["draft", "draft-dependency", "draft-alias", "draft-facade-alias"])
        self.assertEqual(json.loads((output / "hosts/database_cases/test-summary.json").read_text())["passed"], 2)

    def test_draft_self_compiler_must_load_the_original_macro_elf(self):
        for build_id in ("cc", "ee"):
            with self.subTest(build_id=build_id), tempfile.TemporaryDirectory() as directory:
                self.root = Path(directory).resolve()
                tools, runner, output = self.macro_capture_fixture(group="sqlite-derive", draft_self_id=build_id)
                with patch.object(self.capture, "discover_tools", return_value=tools), \
                        patch.object(self.capture, "run_command", side_effect=runner), \
                        patch.object(self.capture.sys, "platform", "linux"), \
                        patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
                    if build_id == "cc":
                        self.capture.capture(self.root, "sqlite-derive", output)
                    else:
                        with self.assertRaises(ValueError):
                            self.capture.capture(self.root, "sqlite-derive", output)
                receipt = json.loads((output / "capture.json").read_text())
                self.assertEqual(receipt["capture_complete"], build_id == "cc")
                if build_id != "cc":
                    self.assertIn("Draft self-package compiler profile", receipt["error"])
                self.assertEqual(json.loads((output / "macro-object/draft-self.status.json").read_text())["returncode"], 0)
                for name in ("direct", "renamed"):
                    self.assertEqual(json.loads((output / f"macro-object/draft-{name}.status.json").read_text())["returncode"], 0)

    def test_earlier_diesel_derive_profiles_cannot_qualify_the_renamed_caller(self):
        tools, runner, output = self.macro_capture_fixture(group="sqlite-derive", renamed_id="ee")
        with patch.object(self.capture, "discover_tools", return_value=tools), \
                patch.object(self.capture, "run_command", side_effect=runner), \
                patch.object(self.capture.sys, "platform", "linux"), \
                patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)), \
                self.assertRaises(ValueError):
            self.capture.capture(self.root, "sqlite-derive", output)
        receipt = json.loads((output / "capture.json").read_text())
        self.assertFalse(receipt["capture_complete"])
        self.assertIn("Renamed caller did not load", receipt["error"])

    def test_earlier_diesel_profiles_cannot_qualify_a_new_success_or_rejection(self):
        for option, case in (("transitive_id", "Transitive"), ("driver_error_id", "Driver-alias")):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                self.root = Path(directory).resolve()
                tools, runner, output = self.macro_capture_fixture(group="sqlite-derive", **{option: "ee"})
                with patch.object(self.capture, "discover_tools", return_value=tools), \
                        patch.object(self.capture, "run_command", side_effect=runner), \
                        patch.object(self.capture.sys, "platform", "linux"), \
                        patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)), \
                        self.assertRaisesRegex(ValueError, "Coverage capture failed"):
                    self.capture.capture(self.root, "sqlite-derive", output)
                receipt = json.loads((output / "capture.json").read_text())
                self.assertIn(f"{case} caller did not load", receipt["error"])

    def test_compiler_capture_rejects_an_ambiguous_or_unmatched_object_build_id(self):
        for ids in ((), ("cc", "cc"), ("ee",)):
            with self.subTest(ids=ids), tempfile.TemporaryDirectory() as directory:
                self.root = Path(directory).resolve()
                tools, fake_run, output = self.macro_capture_fixture(group="sqlite-derive", object_ids=ids)
                with patch.object(self.capture, "discover_tools", return_value=tools), \
                        patch.object(self.capture, "run_command", side_effect=fake_run), \
                        patch.object(self.capture.sys, "platform", "linux"), \
                        patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)), \
                        self.assertRaises(ValueError):
                    self.capture.capture(self.root, "sqlite-derive", output)
                self.assertIn("build ID", json.loads((output / "capture.json").read_text())["error"])

    def test_sqlite_json_requires_its_own_rejection_profile_even_if_the_build_succeeded(self):
        for build_id in ("cc", "ee"):
            with self.subTest(build_id=build_id), tempfile.TemporaryDirectory() as directory:
                self.root = Path(directory).resolve()
                tools, runner, output = self.macro_capture_fixture(group="sqlite-json", rejection_id=build_id)
                with patch.object(self.capture, "discover_tools", return_value=tools), \
                        patch.object(self.capture, "run_command", side_effect=runner), \
                        patch.object(self.capture.sys, "platform", "linux"), \
                        patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
                    if build_id == "ee":
                        with self.assertRaises(ValueError):
                            self.capture.capture(self.root, "sqlite-json", output)
                        self.assertIn("each rejection must profile", json.loads((output / "capture.json").read_text())["error"])
                        continue
                    self.capture.capture(self.root, "sqlite-json", output)
                macro = output / "macro-object"
                for folder, raw in ((macro, ["current-1-777_0.profraw"]),
                                    (macro / "rejections", ["current-11-777_0.profraw", "current-12-777_0.profraw"])):
                    merge = json.loads((folder / "merge.argv.json").read_text())
                    self.assertEqual([Path(p).name for p in merge[3:merge.index("-o")]], raw)

    def test_macro_capture_keeps_compiler_and_child_configurations_separate(self):
        tools, fake_run, output = self.macro_capture_fixture()
        with patch.object(self.capture, "discover_tools", return_value=tools), \
                patch.object(self.capture, "run_command", side_effect=fake_run), \
                patch.object(self.capture.sys, "platform", "linux"), \
                patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
            self.capture.capture(self.root, "macros", output)
        self.assertTrue(json.loads((output / "capture.json").read_text())["capture_complete"])
        macro = output / "macro-object"
        self.assertEqual((macro / "build.profdata").read_bytes(), b"merged compiler profile")
        self.assertEqual(len(json.loads((macro / "raw-sha256.json").read_text())), 4)
        rejection = json.loads((macro / "rejections/receipt.json").read_text())
        self.assertTrue(rejection["capture_complete"])
        self.assertEqual(len(rejection["invocations"]), 3)
        self.assertTrue(all(record["status"]["returncode"] == 1 for record in rejection["invocations"]))
        self.assertEqual((output / "objects/librca_macros-123abc.so").read_bytes(), b"macro dynamic object")
        self.assertEqual(len(list((output / "hosts").iterdir())), 10)
        reducer = output / "hosts/reducer"
        self.assertEqual(set(json.loads((reducer / "raw-sha256.json").read_text())),
                         {"current-20-222_0.profraw", "current-22-111_0.profraw", "current-24-111_0.profraw"})
        merge = json.loads((reducer / "merge.argv.json").read_text())
        self.assertEqual([Path(value).name for value in merge[3:merge.index("-o")]],
                         ["current-22-111_0.profraw", "current-24-111_0.profraw"])
        self.assertIn("--check-binary-ids", json.loads((reducer / "export.argv.json").read_text()))
        build_environment = json.loads((output / "environment.json").read_text())
        self.assertEqual(build_environment["RUSTC_BOOTSTRAP"], "1")
        self.assertIn("-Z coverage-options=branch", build_environment["RUSTFLAGS"])
        for host in (output / "hosts").iterdir():
            self.assertEqual((host / "runtime.profdata").read_bytes(), b"merged runtime profile")
            child_environment = json.loads((host / "environment.json").read_text())
            self.assertNotIn("RUSTC_BOOTSTRAP", child_environment)
            self.assertEqual(child_environment["RUSTFLAGS"],
                             "-C opt-level=s -C debuginfo=0 -C debug-assertions=yes "
                             "-C overflow-checks=yes -C panic=unwind -C instrument-coverage")
        self.assertEqual(len(json.loads(gzip.decompress((macro / "export.json.gz").read_bytes()))
                             ["data"][0]["functions"]), len(self.capture.MACRO_ENTRIES))

    def test_macro_capture_retains_zero_entry_failure(self):
        tools, fake_run, output = self.macro_capture_fixture(positive=False)
        with patch.object(self.capture, "discover_tools", return_value=tools), \
                patch.object(self.capture, "run_command", side_effect=fake_run), \
                patch.object(self.capture.sys, "platform", "linux"), \
                patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
            with self.assertRaises(ValueError):
                self.capture.capture(self.root, "macros", output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertTrue((output / "macro-object/export.status.json").exists())
        self.assertTrue((output / "macro-object/export.json.gz").exists())

    def test_macro_capture_rejects_unattributable_child_profiles(self):
        for bad in ("", "nothex", "aa\nbb"):
            with self.subTest(identity=bad), tempfile.TemporaryDirectory() as tmp:
                with patch.object(self, "root", Path(tmp).resolve()):
                    tools, fake_run, output = self.macro_capture_fixture(foreign_id=bad)
                    with patch.object(self.capture, "discover_tools", return_value=tools), \
                            patch.object(self.capture, "run_command", side_effect=fake_run), \
                            patch.object(self.capture.sys, "platform", "linux"):
                        with self.assertRaisesRegex(ValueError, "Coverage capture failed"):
                            self.capture.capture(self.root, "macros", output)
                    receipt = json.loads((output / "capture.json").read_text())
                    self.assertIn("binary ID", receipt["error"])
                    self.assertFalse(receipt["capture_complete"])

    def test_macro_profile_selection_requires_valid_process_names_and_one_parent(self):
        self.capture.write_json(self.root / "run.status.json", {"pid": 22})
        for names in (["current-20-11_0.profraw"], ["current-22-11_0.profraw", "current-22-12_0.profraw"],
                      ["current-22-11_0.profraw", "current-20.bad.profraw"]):
            with self.subTest(names=names), self.assertRaisesRegex(ValueError, "profile"):
                self.capture.macro_runtime_profiles(self.root, [self.root / name for name in names],
                                                    Path("/unused"), self.root, {})

    def test_macro_capture_rejects_llvm_warning(self):
        tools, fake_run, output = self.macro_capture_fixture(warning=True)
        with patch.object(self.capture, "discover_tools", return_value=tools), \
                patch.object(self.capture, "run_command", side_effect=fake_run), \
                patch.object(self.capture.sys, "platform", "linux"), \
                patch.object(self.capture.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024 ** 3)):
            with self.assertRaises(ValueError):
                self.capture.capture(self.root, "macros", output)
        self.assertFalse(json.loads((output / "capture.json").read_text())["capture_complete"])
        self.assertTrue((output / "macro-object/export.status.json").exists())
        self.assertIn("warning", (output / "macro-object/export.stderr").read_text())


if __name__ == "__main__":
    unittest.main()
