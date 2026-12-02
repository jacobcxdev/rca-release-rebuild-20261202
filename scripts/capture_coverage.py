#!/usr/bin/env python3
"""Retain selected native coverage evidence on an isolated Linux runner.

Use a clean checkout and a new output directory outside the group's Cargo target.
The output volume needs 12 GiB free at the start. During a command, less than 2 GiB free there stops the process group.
The runner must supply the memory limit. A completed capture does not establish a production coverage percentage.
"""

import argparse
from dataclasses import dataclass
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
import tomllib


TOOLCHAIN = "1.100.1"
RUSTFLAGS = "-C opt-level=s -C debuginfo=0 -C debug-assertions=yes -C overflow-checks=yes -C panic=unwind -C instrument-coverage -Z coverage-options=branch"


@dataclass(frozen=True)
class CaptureGroup:
    """Describe the primary package, Cargo options and test executables for a capture group."""

    package: str
    directory: str
    library: str
    features: frozenset[str]
    cargo_options: tuple[str, ...]
    tests: tuple[str, ...]
    include_library: bool = True


TARGETS = {
    "core-minimal": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core", frozenset({"local"}),
        ("--no-default-features", "--features", "local"),
        ("store_actor", "local_store", "command_port", "removed_child", "local_removed_child"),
    ),
    "core-rich": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("structural_diagnostics", "mount_acquisition", "local_mount",
         "output_delivery", "local_output_delivery", "scoped_store",
         "keyed_operations", "shared_key_cache", "captured_modification", "composition",
         "owned_case_path", "keyed_iterator_contracts"),
    ),
    "core-removal": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("removed_child", "local_removed_child", "stack_removed_child", "local_stack_removed_child",
         "missing_children", "ephemeral"), include_library=False,
    ),
    "core-timers-rich": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("timers", "local_clock_timer", "named_operation_timers", "typed_transactions",
         "assertion_gate", "lifecycle_diagnostics", "delayed_scope_retirement",
         "named_operation_tasks", "local_runtime", "action_receipt_lifetime",
         "lifecycle_registration_window", "listener_registration_window"), include_library=False,
    ),
    "core-timers-minimal": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core", frozenset({"local"}),
        ("--no-default-features", "--features", "local"),
        ("timers", "local_clock_timer", "named_operation_timers", "typed_transactions"),
        include_library=False,
    ),
    "core-reactions": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("changed_reactions", "stack", "keyed", "keyed_batch_position", "shared_update", "on_change"),
        include_library=False,
    ),
    "core-fold-commands": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("fold_local", "fold_gate", "fold_shape", "fold_terminal", "fold_selector_close",
         "recipe_commands", "recipe_commands_local", "recipe_command_failures",
         "command_port", "local_input_gate", "fold_views", "command_acquisition_admission",
         "fold", "fold_input_gate", "fold_keyed"),
        include_library=False,
    ),
    "core-observation-operations": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("observation", "observation_adapters", "observation_scope_lifecycle",
         "observation_waker_lifecycle", "observation_adapter_scopes", "named_operations",
         "named_operation_races", "local_named_operations", "shared_value", "weak_scoped_store",
         "captured_graph", "owned_snapshot"), include_library=False,
    ),
    "core-terminal": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("clock_fixtures", "store_actor", "local_store", "effects", "terminal_unwind",
         "lifecycle", "error_contracts", "debounce_throttle", "effect_send_lifetime"), include_library=False,
    ),
    "core-services": CaptureGroup(
        "rca-core", "crates/rca-core", "rca_core",
        frozenset({"default", "diagnostics", "futures-stream", "local", "test-util"}),
        ("--features", "diagnostics,futures-stream,local,test-util"),
        ("dependency_defaults", "dependency_preparation", "issue_operations", "issue_contexts",
         "diagnostics", "diagnostics_checkpoint", "presentation", "fallible_effect", "fallible_effect_lifecycle",
         "application_clients", "dependency_fixture", "dependency_scope", "issue_stubs", "issue_collector", "issues"),
        include_library=False,
    ),
    "sharing": CaptureGroup(
        "rca-sharing", "crates/rca-sharing", "rca_sharing", frozenset(),
        ("--no-default-features",), (),
    ),
    "macros": CaptureGroup(
        "rca-macros", "crates/rca-macros", "rca_macros", frozenset(),
        ("-p", "rust-composable-architecture", "--features", "rust-composable-architecture/macros"),
        ("action_paths", "aggregate_paths", "case_descriptors", "dependency_client",
         "derive_dependency_key", "reducer", "reducers", "snapshot_owned"),
    ),
    "test-store": CaptureGroup(
        "rca-test", "crates/rca-test", "rca_test", frozenset({"local"}),
        ("--features", "local"),
        # Compiler-contract and intentional panic-process hosts have separate qualification.
        ("absolute_scheduling", "action_task_guard", "actor_cooperative_budget", "admission_ownership_contracts",
         "api_child_lifetimes", "borrowed_assertions", "bounded_jobs", "cancellation_handoff",
         "cancellation_key_laws", "capture_costs", "captured_graph", "case_assertions",
         "changed_reaction_frontier", "client_clock", "clock_provider", "command_frontier",
         "composition", "conformance_deterministic", "conformance_test_store", "controlled_stream_child_lifetimes",
         "controlled_stream_contract", "controls", "deadline_draining", "delayed_effects",
         "dependency_defaults", "dependency_scope", "diagnostic_state", "direct_future", "effect_map",
         "ephemeral_scopes", "ergonomic_reducers", "error_contracts", "exhaustivity", "external_clients",
         "focused_outputs", "focused_receiving", "fold_frontier", "host_teardown", "issue_expectations",
         "issues", "keyed_policy", "local_removal_origin", "local_runtime",
         "local_test_store", "mismatch_diagnostics", "missing_children", "mixed_frontier", "mount_startup",
         "mounted_frontier", "optional_dependencies", "output_delivery", "owned_actions", "owned_snapshots",
         "owned_timer", "persistence_coordination", "predicate_wait_scopes", "projected_feature_mount",
         "property_runtime", "reducer_feature_parity", "refresh_all", "removal_origin", "request_deadlines",
         "runtime_snapshot_compatibility",
         "scoped_owned_snapshots", "semantic_checks", "session_client_refresh", "shared_composition",
         "shared_key_cache_scopes", "shared_keyed_composition", "shared_namespaces", "shared_obligations",
         "shared_parent", "shared_value_scopes", "snapshot_compare", "snapshot_contracts", "snapshot_strategies",
         "stack_ephemeral_scopes", "stack_predicate_wait", "stack_scopes", "stack_shared_key_cache",
         "stack_shared_obligations", "state_extraction", "terminal_frontier", "test_store", "throttled_actions",
         "typed_transactions"),
    ),
    "persistence-file": CaptureGroup(
        "rca-persistence", "crates/rca-persistence", "rca_persistence", frozenset({"default", "file"}),
        ("--features", "file"),
        ("document", "file", "shared_document_session_replacement",
         "shared_document", "shared_key_cache", "shared_subscription", "staged_restoration",
         "shared_quiescence", "subscription_ownership_contracts"),
    ),
    "diesel-sqlite": CaptureGroup(
        "rca-diesel", "dependencies/rca-diesel", "diesel",
        frozenset({"__sqlite-shared", "sqlite", "std", "i-implement-a-third-party-backend-and-opt-into-breaking-changes"}),
        ("--no-default-features", "--features",
         "sqlite,i-implement-a-third-party-backend-and-opt-into-breaking-changes,libsqlite3-sys/bundled"),
        ("sqlite_ast_pass",), include_library=False,
    ),
    "sqlite-standalone": CaptureGroup(
        "rca-sqlite", "crates/rca-sqlite", "rca_sqlite", frozenset(),
        ("--no-default-features",),
        ("by_key", "database_cases", "fts_maintenance", "fts_queries", "json_rows", "live_queries",
         "transactions", "typed_origin", "updated_shape", "workers"),
    ),
    "sqlite-rca": CaptureGroup(
        "rca-sqlite", "crates/rca-sqlite", "rca_sqlite", frozenset({"default", "rca"}),
        ("--features", "rca"),
        ("by_key", "database_cases", "fts_maintenance", "fts_queries", "json_rows", "live_queries",
         "rca_slots", "transactions", "typed_origin", "updated_shape", "workers"),
    ),
    "sqlite-derive": CaptureGroup(
        "rca-sqlite", "crates/rca-sqlite", "rca_sqlite", frozenset({"derive"}),
        ("--no-default-features", "--features", "derive"), ("database_cases",), include_library=False,
    ),
    "sqlite-json": CaptureGroup(
        "rca-sqlite", "crates/rca-sqlite", "rca_sqlite", frozenset({"json"}),
        ("--no-default-features", "--features", "json"), ("json_edits", "json_groups", "json_paths"),
    ),
    "tokio": CaptureGroup(
        "rca-tokio", "crates/rca-tokio", "rca_tokio", frozenset(), (),
        ("async_cleanup_host", "client_clock", "panic_subprocess",
         "synchronous_host", "thread_affine_host"),
    ),
    "listener-std": CaptureGroup(
        "rca-event-listener", "dependencies/rca-event-listener", "event_listener",
        frozenset({"default", "parking", "std"}), (),
        ("notify", "public_surface", "callback_contracts", "first_use",
         "backend_contention", "notification_policy", "panic_contracts",
         "blocking", "generic_contracts"),
    ),
    "listener-critical-section": CaptureGroup(
        "rca-event-listener", "dependencies/rca-event-listener", "event_listener",
        frozenset({"critical-section"}),
        ("--no-default-features", "--features", "critical-section"),
        ("notify", "public_surface", "callback_contracts", "first_use",
         "backend_contention", "notification_policy", "panic_contracts"),
    ),
    "listener-spin": CaptureGroup(
        "rca-event-listener", "dependencies/rca-event-listener", "event_listener",
        frozenset(), ("--no-default-features",),
        ("backend_contention",), include_library=False,
    ),
    "listener-std-critical-section": CaptureGroup(
        "rca-event-listener", "dependencies/rca-event-listener", "event_listener",
        frozenset({"critical-section", "default", "parking", "std"}),
        ("--features", "critical-section"),
        ("public_surface",), include_library=False,
    ),
    "strategy-std": CaptureGroup(
        "rca-event-listener-strategy", "dependencies/rca-event-listener-strategy",
        "event_listener_strategy", frozenset({"default", "std"}), (),
        ("easy_wrapper", "public_contracts"),
    ),
    "channel-overflow-std": CaptureGroup(
        "rca-async-channel", "dependencies/rca-async-channel", "async_channel",
        frozenset({"default", "std"}), (), ("bounded", "unbounded", "public_contracts"),
    ),
    "channel-overflow-nostd": CaptureGroup(
        "rca-async-channel", "dependencies/rca-async-channel", "async_channel",
        frozenset(), ("--no-default-features",), ("bounded", "unbounded", "public_contracts"),
    ),
}
GIB = 1024 ** 3
EXACT_CHILD_HOSTS = {
    ("core-terminal", "effects"): 18,
    ("core-timers-rich", "lifecycle_registration_window"): 2,
    ("sqlite-standalone", "rca_sqlite"): 1,
    ("sqlite-rca", "rca_sqlite"): 1,
    ("sqlite-json", "rca_sqlite"): 1,
    ("sqlite-standalone", "database_cases"): 1,
    ("sqlite-rca", "database_cases"): 1,
    ("sqlite-derive", "database_cases"): 1,
    ("sqlite-standalone", "live_queries"): 2,
    ("sqlite-rca", "live_queries"): 2,
}


def group_arguments(group):
    """Build Cargo arguments for the group's packages, features and test targets."""
    if group not in TARGETS:
        raise ValueError(f"Unsupported coverage group: {group}")
    selected = TARGETS[group]
    options = ["-p", selected.package, *selected.cargo_options]
    if selected.include_library:
        options.append("--lib")
    return options + [item for name in selected.tests for item in ("--test", name)]


def host_arguments(group, kind, executable):
    """Serialize parents that inherit child output without filtering tests."""
    args = [str(executable)]
    if group in ("listener-std", "listener-critical-section", "listener-spin",
                 "listener-std-critical-section") and kind == ["test"]:
        args.append("--test-threads=1")
    if group == "macros" and (executable.name == "reducer" or executable.name.startswith("reducer-")):
        args.append("--test-threads=1")
    if kind in (["lib"], ["test"]) and any(
        group == expected_group and (executable.name == name or executable.name.startswith(name + "-"))
        for expected_group, name in EXACT_CHILD_HOSTS
    ):
        args.extend(("--nocapture", "--test-threads=1"))
    if group in ("channel-overflow-std", "channel-overflow-nostd") and kind == ["lib"]:
        args.extend(("--nocapture", "--test-threads=1"))
    if group == "persistence-file" and kind == ["test"] and (
        executable.name == "file" or executable.name.startswith("file-")
    ):
        # This Linux-only capture requires real permission denial, not a skipped witness.
        args.append("--include-ignored")
    return args


def digest(path):
    """Hash large objects without loading them into memory."""
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


def capture_environment(inherited, tools, target):
    """Inherit only paths to tools, home directories and scratch space. Set compiler and profile options here."""
    env = {key: inherited[key] for key in ("PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME", "TMPDIR") if key in inherited}
    env.update(PATH=str(tools["cargo"].parent) + os.pathsep + env.get("PATH", os.defpath),
               RUSTC=str(tools["rustc"]), RUSTDOC=str(tools["rustdoc"]),
               RUSTC_WRAPPER="", RUSTC_WORKSPACE_WRAPPER="", RUSTDOCFLAGS="",
               RUSTFLAGS=RUSTFLAGS, RUSTC_BOOTSTRAP="1", CARGO_BUILD_JOBS="1",
               CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(target), CARGO_BUILD_BUILD_DIR=str(target),
               CARGO_TERM_COLOR="never", LC_ALL="C", TZ="UTC")
    for profile in ("DEV", "TEST"):
        for setting, value in (("OPT_LEVEL", "0"), ("DEBUG", "0"),
                               ("DEBUG_ASSERTIONS", "true"), ("OVERFLOW_CHECKS", "true")):
            env[f"CARGO_PROFILE_{profile}_{setting}"] = value
    return env


def source_snapshot(root):
    """Bind the actual clean Git checkout, including every tracked lockfile."""
    env = {key: os.environ[key] for key in ("PATH", "HOME") if key in os.environ}
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, env=env, timeout=30)
    if git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("Capture requires a clean Git checkout")
    names = [os.fsdecode(name) for name in git("ls-files", "-z").split(b"\0") if name]
    if "Cargo.lock" not in names:
        raise ValueError("Tracked Cargo.lock is required")
    files = {}
    for name in names:
        path = root / name
        if not path.is_file() or any(part.is_symlink() for part in (path, *path.parents)):
            raise ValueError(f"Tracked source is not a regular non-symlink file: {name}")
        files[name] = digest(path)
    return {"head": git("rev-parse", "HEAD").decode().strip(),
            "tree": git("rev-parse", "HEAD^{tree}").decode().strip(), "files": files}


def owned_artifact(path, target):
    """Bind a Cargo JSON path to the declared build directory, not its layout."""
    return (path.is_absolute() and path.is_file()
            and path.resolve().is_relative_to(target.resolve())
            and not any(part.is_symlink() for part in (path, *path.parents)))


def parse_artifacts(text, root, target, group):
    """Check that Cargo reported exactly the expected test executables, manifests and feature sets."""
    selected = TARGETS[group]
    expected = {name: (selected.directory, selected.features, ["test"]) for name in selected.tests}
    if selected.include_library:
        kind = ["proc-macro"] if group == "macros" else ["lib"]
        expected[selected.library] = selected.directory, selected.features, kind
    if group == "macros":
        # The long facade's library test exercises both public macro paths.
        expected["rust_composable_architecture"] = "crates/rust-composable-architecture", {"default", "macros"}, ["lib"]
    hosts = {}
    for line in text.splitlines():
        record = json.loads(line)
        if record.get("reason") != "compiler-artifact" or record.get("executable") is None:
            continue
        name = record["target"]["name"]
        executable = Path(record["executable"])
        if name not in expected or name in hosts:
            raise ValueError("Cargo artifact does not match the selected configuration")
        directory, features, kind = expected[name]
        if (record["manifest_path"] != str(root / directory / "Cargo.toml")
                or set(record["features"]) != features or not record["profile"]["test"]
                or record["target"]["kind"] != kind
                or (group in COMPILER_MACROS and not record["package_id"].startswith(
                    f"path+file://{root / directory}#"))
                or (group in ("sqlite-derive", "sqlite-json") and record.get("fresh") is not False)
                or not owned_artifact(executable, target)
                or str(executable) not in record["filenames"]):
            raise ValueError("Cargo artifact does not match the selected configuration")
        hosts[name] = record
    if hosts.keys() != expected.keys():
        raise ValueError("Missing selected test executables")
    return [hosts[name] for name in sorted(hosts)]


def parse_macro_object(text, root, target, group="macros"):
    """Select the proc-macro dynamic object, not its libtest executable."""
    if group == "diesel-derives":
        library, package, features = "diesel_derives", root / "dependencies/rca-diesel-derives", ["default", "sqlite"]
    else:
        library, package, features = "rca_macros", root / "crates/rca-macros", COMPILER_MACROS[group][0]
    records = [json.loads(line) for line in text.splitlines()]
    candidates = [record for record in records
                  if record.get("reason") == "compiler-artifact"
                  and record.get("target", {}).get("name") == library
                  and record.get("executable") is None]
    if len(candidates) != 1:
        raise ValueError("Expected one owned proc-macro dynamic object")
    record = candidates[0]
    filenames = record.get("filenames", [])
    if len(filenames) != 1:
        raise ValueError("Expected one proc-macro dynamic object path")
    path = Path(filenames[0])
    if (record.get("manifest_path") != str(package / "Cargo.toml")
            or not record.get("package_id", "").startswith(f"path+{package.as_uri()}#")
            or record.get("features") != features or record.get("fresh") is not False
            or record.get("profile", {}).get("test") is not False
            or record.get("target", {}).get("kind") != ["proc-macro"]
            or record["target"].get("crate_types") != ["proc-macro"]
            or path.suffix != ".so" or not owned_artifact(path, target)):
        raise ValueError("Proc-macro object does not match the selected package and features")
    return record


def draft_self_rlibs(build_output, root, target):
    """Select the SQLite and driver rlibs from Cargo's build for the compile-only callers."""
    sqlite = root / "crates/rca-sqlite"
    driver = root / "dependencies/rca-diesel"
    diesel_ids = {f"path+{driver.as_uri()}#{package['version']}"
                  for package in tomllib.loads((root / "Cargo.lock").read_text())["package"]
                  if package["name"] == "rca-diesel" and "source" not in package}
    result = {}
    for line in build_output.splitlines():
        record = json.loads(line)
        name = record.get("target", {}).get("name")
        if (record.get("reason") != "compiler-artifact" or name not in ("rca_sqlite", "diesel")
                or record.get("executable") is not None):
            continue
        alias = "upstream_diesel" if name == "diesel" else name
        package = record["package_id"]
        paths = [Path(path) for path in record["filenames"] if Path(path).suffix == ".rlib"]
        if (alias in result or record["target"]["kind"] != ["lib"]
                or record["profile"]["test"] is not False or len(paths) != 1
                or not owned_artifact(paths[0], target)
                or (name == "diesel" and (package not in diesel_ids
                    or record["manifest_path"] != str(driver / "Cargo.toml")
                    or "sqlite" not in record["features"]))
                or (name == "rca_sqlite" and (not package.startswith(f"path+file://{sqlite}#")
                    or record["manifest_path"] != str(sqlite / "Cargo.toml")
                    or record["features"] != ["derive"]))):
            raise ValueError("Unexpected Cargo library for the Draft self-package fixture")
        result[alias] = paths[0]
    if result.keys() != {"rca_sqlite", "upstream_diesel"}:
        raise ValueError("Missing Cargo library for the Draft self-package fixture")
    return result


def draft_self_dependency_dirs(build_output, target):
    """Find transitive Rust libraries even when Cargo isolates each crate's output."""
    directories = set()
    for line in build_output.splitlines():
        record = json.loads(line)
        if (record.get("reason") != "compiler-artifact" or record.get("executable") is not None
                or record["target"]["kind"] not in (["lib"], ["proc-macro"])):
            continue
        suffix = ".so" if record["target"]["kind"] == ["proc-macro"] else ".rlib"
        libraries = [Path(name) for name in record["filenames"] if Path(name).suffix == suffix]
        if len(libraries) != 1 or not owned_artifact(libraries[0], target):
            raise ValueError("Unexpected Cargo dependency library for the Draft self-package fixture")
        directories.add(libraries[0].parent)
    return sorted(directories)


def validate_draft_self_profiles(selected, original, fresh, pid):
    """Require a matching profile from Cargo's build and a fresh one from this caller's compiler PID."""
    owned = selected & fresh
    if (original & fresh or not selected & original or len(owned) != 1
            or not re.fullmatch(rf"current-{pid}-\d+_\d+[.]profraw", next(iter(owned)))):
        raise ValueError("Missing or ambiguous Draft self-package compiler profile for the retained build ID")


MACRO_ENTRIES = ("derive_snapshot", "reducer", "derive_case_descriptors", "standalone_dependency_key",
                 "derive_dependency_key", "derive_dependency_client", "derive_state_paths",
                 "derive_action_paths", "reducers",
                 *(f"{facade}_{name}" for facade in ("short", "long")
                   for name in ("snapshot", "dependency_key", "state_paths", "action_paths", "reducer", "reducers")))
# Bind each compiler-stage export to the macro library's Cargo features and applicable entries.
COMPILER_MACROS = {
    "macros": ([], MACRO_ENTRIES),
    "sqlite-derive": (["sqlite"], ("derive_draft",)),
    "sqlite-json": (["json"], ("derive_json_fields",)),
}


def validate_macro_entries(data, root, group="macros"):
    """Require a positive owned region in each compiler-stage macro entry body."""
    source = str(root / "crates/rca-macros/src/lib.rs")
    functions = [function for group in data.get("data", []) for function in group.get("functions", [])]
    for entry in COMPILER_MACROS[group][1]:
        suffix = f"_10rca_macros{len(entry)}{entry}"
        matches = [function for function in functions if function.get("name", "").endswith(suffix)]
        if len(matches) != 1:
            raise ValueError(f"Missing or duplicate proc-macro entry: {entry}")
        function = matches[0]
        filenames = function.get("filenames", [])
        if not any(len(region) >= 8 and region[4] > 0 and region[7] == 0
                   and isinstance(region[5], int) and 0 <= region[5] < len(filenames)
                   and filenames[region[5]] == source for region in function.get("regions", [])):
            raise ValueError(f"Proc-macro entry has no positive owned region: {entry}")


FORK_ROUTINES = {
    "rca-diesel": {
        "query_builder/ast_pass.rs": ("push_sqlite_identifier", "push_sqlite_text"),
        "sqlite/connection/bind_collector.rs": ("push_borrowed_text",),
        "sqlite/query_builder/mod.rs": ("push_quoted_identifier", "push_identifier"),
    },
    "rca-diesel-derives": {
        "allow_tables_to_appear_in_same_query.rs": ("expand",),
        "lib.rs": ("auto_type_inner",),
        "sql_function.rs": ("expand_nonvariadic",),
        "table.rs": ("query_source_macro", "expand"),
        "util.rs": ("renamed_diesel", "diesel_path", "diesel_import", "wrap_in_dummy_mod"),
    },
}


def validate_fork_routines(data, root, package):
    """Require each adapted routine's own counter, not a neighbour or generated caller."""
    functions = [fn for unit in data.get("data", []) for fn in unit.get("functions", [])]
    for relative, names in FORK_ROUTINES[package].items():
        source = str(root / "dependencies" / package / "src" / relative)
        mapped = [fn for fn in functions if source in fn["filenames"]]
        ranges = []
        for name in names:
            regions = [r for fn in mapped if fn["name"].endswith(f"{len(name)}{name}") for r in fn["regions"]
                       if len(r) >= 8 and r[7] == 0 and 0 <= r[5] < len(fn["filenames"]) and fn["filenames"][r[5]] == source]
            if not any(r[4] > 0 for r in regions):
                raise ValueError(f"No positive owned counter for {package}/{relative}: {name}")
            ranges.append((min(r[0] for r in regions), max(r[2] for r in regions)))
        if package == "rca-diesel-derives" and relative == "util.rs":
            # These helpers belong to the fork in full. LLVM emits their closures separately.
            # Other adapted routines contain upstream code outside the scope of this check.
            counts = {}
            for fn in mapped:
                for field, kind, file_id, sides in (("regions", 0, 5, (4,)), ("branches", 4, 6, (4, 5))):
                    for row in fn.get(field, []):
                        if (len(row) != file_id + 3 or row[-1] != kind or not 0 <= row[file_id] < len(fn["filenames"])
                                or fn["filenames"][row[file_id]] != source or not any(lo <= row[0] <= hi for lo, hi in ranges)):
                            continue
                        for side in sides:
                            key = (tuple(row[:4]), field, side)
                            counts[key] = counts.get(key, 0) + row[side]
            for (span, field, side), count in sorted(counts.items()):
                if not count:
                    what = "region" if field == "regions" else ("true branch" if side == 4 else "false branch")
                    raise ValueError(f"Uncovered driver name {what} at {relative}:{span[0]}:{span[1]}")


def validate_migration_hint(data, root):
    """An arbitrary Display invocation cannot qualify the fork's conditional transaction help."""
    source = root / "dependencies/rca-diesel-migrations/src/errors.rs"
    lines = source.read_text().splitlines()
    hint = "https://docs.diesel.rs/2.4.x/diesel_migrations/struct.FileBasedMigrations.html#transactions"
    matches = [i for i, line in enumerate(lines) if hint in line and i and lines[i - 1].strip() == "f.write_str("]
    if len(matches) != 1:
        raise ValueError("Could not locate the migration transaction help expression")
    # The call starts on the preceding line; LLVM locations are one-based.
    start = matches[0]
    if not any(
        len(region) >= 8 and start <= region[0] <= start + 1 and region[4] > 0 and region[7] == 0
        and 0 <= region[5] < len(fn["filenames"]) and fn["filenames"][region[5]] == str(source)
        for unit in data.get("data", []) for fn in unit.get("functions", [])
        if fn["name"].endswith("3fmt") for region in fn["regions"]
    ):
        raise ValueError("No positive owned counter for the migration transaction help")


def test_summary(text, allow_exact_children=False, macro_children=False):
    """Check the unfiltered parent summary and the child summaries required for this host."""
    matches = re.findall(
        r"^test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored; "
        r"(\d+) measured; (\d+) filtered out(?:; finished in [^\n]+)?$", text, re.MULTILINE)
    if not matches or (not allow_exact_children and not macro_children and len(matches) != 1):
        raise ValueError("Expected one successful libtest summary")
    summaries = [dict(zip(("passed", "failed", "ignored", "measured", "filtered_out"), map(int, match)))
                 for match in matches]
    summary = summaries[-1]
    if summary["passed"] == 0 or summary["failed"] != 0 or summary["filtered_out"] != 0:
        raise ValueError("Selected host did not run its positive, unfiltered test cohort")
    if macro_children:
        # Shared runtime tests run once in core-rich's scoped_store host.
        counts = (3, 3, 14, 1, 1)
        children = summaries[:-1]
        summary_lines = re.findall(r"^test result: [^\n]+$", text, re.MULTILINE)
        if (summary != dict(passed=9, failed=0, ignored=0, measured=0, filtered_out=0)
                or len(summary_lines) != len(summaries) or len(children) != len(counts)
                or any(child != dict(passed=passed, failed=0, ignored=0, measured=0,
                                     filtered_out=0) for child, passed in zip(children, counts))):
            raise ValueError("Macro reducer nested consumers did not finish their exact tests")
        return dict(summary, macro_children=children)
    if allow_exact_children:
        summary_lines = re.findall(r"^test result: [^\n]+$", text, re.MULTILINE)
        total_tests = summary["passed"] + summary["ignored"] + summary["measured"]
        children = summaries[:-1]
        if (len(summary_lines) != len(summaries) or len(children) > summary["passed"]
                or any(child["passed"] != 1 or child["failed"] != 0
                       or child["ignored"] != 0 or child["measured"] != 0
                       or child["filtered_out"] != total_tests - 1 for child in children)):
            raise ValueError("Child did not finish one exact-filtered test")
        return dict(summary, exact_children=children)
    return summary


def validate_runtime_contracts(text):
    """Require the shared runtime tests in their single owning libtest host."""
    required = (
        "manual::finite_wait_advances_shared_time_without_blocking",
        "manual::maximum_clock_wait_remains_pending",
        "manual::queued_future_drop_releases_the_queue_lock",
        "threaded::cancelling_an_unpolled_wait_does_not_advance_time",
        "threaded::elapsed_deadline_completes_on_first_poll",
        "threaded::finite_wait_advances_shared_time_then_yields",
        "threaded::join_all_joins_tasks_spawned_while_joining_a_parent",
        "threaded::maximum_deadline_does_not_complete_early",
    )
    results = re.findall(r"^test runtime_contracts::(\S+) \.\.\. (.+)$", text, re.MULTILINE)
    for name in required:
        if [status for test, status in results if test == name] != ["ok"]:
            raise ValueError(f"scoped_store must pass runtime_contracts::{name} exactly once")


def channel_overflow_outcomes(stdout, stderr, env, profiles):
    """Check the five overflow outcomes and six continuous profiles, including the parent's profile."""
    if (env.get("RUSTFLAGS") != RUSTFLAGS + " -C llvm-args=-runtime-counter-relocation"
            or len(profiles) != 6 or len(set(profiles)) != 6
            or any(not re.fullmatch(r"current-[1-9]\d*\.profraw", path.name) for path in profiles)
            or any(str(path.parent / "current-%p%c.profraw") != env.get("LLVM_PROFILE_FILE")
                   for path in profiles)):
        raise ValueError("Channel overflow requires exact continuous flags and six per-process profiles")
    if re.search(r"LLVM Profile (?:Error|Warning)", stdout + stderr):
        raise ValueError("LLVM profiling diagnostics invalidate channel overflow evidence")
    lines = re.findall(r"^previous=.*$", stderr, re.MULTILINE)
    if len(lines) != 5 or "previous=" in stdout:
        raise ValueError("Expected five channel overflow outcomes on stderr")
    limit = (1 << 63) - 1
    expected = ((0, False), (limit - 1, False), (limit, False), (limit + 1, True), ((1 << 64) - 1, True))
    outcomes = []
    for line, (previous, aborts) in zip(lines, expected):
        status = r"signal: 6 \(SIGABRT\)(?: \(core dumped\))?" if aborts else "exit status: 0"
        if not re.fullmatch(rf"previous={previous}: {status}; stderr=.*", line):
            raise ValueError("Channel overflow outcome differs from its previous-count boundary")
        outcomes.append(dict(previous=previous, **({"signal": 6} if aborts else {"exit_code": 0})))
    return outcomes


def run_command(argv, cwd, env, prefix, timeout, minimum_free=2 * GIB):
    """Record the command and its exit status. Stop the process group on timeout, low disk space, or surviving descendants."""
    write_json(prefix.with_suffix(".argv.json"), list(map(str, argv)))
    status = {"started": time.time(), "returncode": None, "stop_reason": None}
    process = None
    try:
        if shutil.disk_usage(prefix.parent).free < minimum_free:
            status["stop_reason"] = "low disk"
            raise ValueError("Insufficient free disk space")
        with prefix.with_suffix(".stdout").open("wb") as stdout, prefix.with_suffix(".stderr").open("wb") as stderr:
            process = subprocess.Popen(argv, cwd=cwd, env=env, stdout=stdout, stderr=stderr, start_new_session=True)
            status["pid"] = process.pid
            deadline = time.monotonic() + timeout
            while process.poll() is None:
                if shutil.disk_usage(prefix.parent).free < minimum_free:
                    status["stop_reason"] = "low disk"
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    status["stop_reason"] = "timeout"
                    break
                try:
                    process.wait(timeout=min(1, remaining))
                except subprocess.TimeoutExpired:
                    pass
    finally:
        if process is not None:
            cleanup = process.poll() is None
            if not cleanup:
                try:
                    os.killpg(process.pid, 0)
                except ProcessLookupError:
                    pass
                else:
                    status["stop_reason"] = status["stop_reason"] or "remaining descendants"
                    cleanup = True
            if cleanup:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
                # The leader can exit on TERM while a descendant ignores it.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
            status["returncode"] = process.returncode
        status["finished"] = time.time()
        write_json(prefix.with_suffix(".status.json"), status)
    if status["stop_reason"] or status["returncode"] != 0:
        raise ValueError(f"Command failed; see {prefix}.status.json")


def macro_runtime_profiles(host, profiles, profdata, cwd, env):
    """Select profiles with the same binary ID as the launched host, including children that use the same binary."""
    pid = json.loads((host / "run.status.json").read_text())["pid"]
    parents = []
    for path in profiles:
        name = re.fullmatch(r"current-([1-9][0-9]*)-[0-9]+_[0-9]+\.profraw", path.name)
        if not name:
            raise ValueError(f"Invalid macro runtime profile name: {path.name}")
        if int(name[1]) == pid:
            parents.append(path)
    if len(parents) != 1:
        raise ValueError("Expected one macro host profile for the launched PID")
    ids = profile_ids(host, profiles, profdata, cwd, env)
    return [path for path in profiles if ids[path] == ids[parents[0]]]


def profile_ids(directory, profiles, profdata, cwd, env):
    """Read each raw profile's unique binary ID and retain LLVM's evidence."""
    evidence = directory / "profile-identities"
    evidence.mkdir()
    ids = {}
    for path in profiles:
        prefix = evidence / path.stem
        run_command([str(profdata), "show", "--binary-ids", str(path)], cwd, env, prefix, 30)
        if prefix.with_suffix(".stderr").stat().st_size:
            raise ValueError("LLVM emitted diagnostics while reading a macro profile")
        match = re.search(r"^Binary IDs:[ \t]*\n((?:[0-9a-f]{2})+)\n?\Z",
                          prefix.with_suffix(".stdout").read_text(), re.MULTILINE)
        if not match:
            raise ValueError(f"Expected one binary ID in macro profile {path.name}")
        ids[path] = match[1]
    return ids


def compiler_profiles(macro, retained, profiles, tools, cwd, env, raw_ids):
    """Select profiles that match the retained macro library's ELF build ID. Other build steps can produce profiles here."""
    prefix = macro / "object-notes"
    run_command([str(tools["llvm-readobj"]), "--notes", str(retained)], cwd, env, prefix, 30)
    ids = re.findall(r"^\s*Build ID: ((?:[0-9a-f]{2})+)$", prefix.with_suffix(".stdout").read_text(), re.MULTILINE)
    if len(ids) != 1 or prefix.with_suffix(".stderr").stat().st_size:
        raise ValueError("Expected one ELF build ID for the retained proc-macro object")
    selected = [path for path in profiles if raw_ids[path] == ids[0]]
    if not selected:
        raise ValueError("No compiler profile matched the proc-macro object's build ID")
    return selected


def export_macro_profiles(directory, profiles, retained, tools, package, env, *, source_filter=()):
    """Merge the selected profiles and export their counters against the retained macro library."""
    run_command([str(tools["llvm-profdata"]), "merge", "-sparse", *map(str, profiles),
                 "-o", str(directory / "build.profdata")], package, env, directory / "merge", 120)
    run_command([str(tools["llvm-cov"]), "export", "-format=text", "--check-binary-ids", *source_filter,
                 "-instr-profile=" + str(directory / "build.profdata"), "-object", str(retained)],
                package, env, directory / "export", 120)
    if (directory / "merge.stderr").stat().st_size or (directory / "export.stderr").stat().st_size:
        raise ValueError("LLVM emitted proc-macro diagnostics; native evidence is not admitted")
    with (directory / "export.stdout").open("rb") as stream:
        data = json.load(stream)
        if not isinstance(data.get("data"), list) or not data["data"]:
            raise ValueError("LLVM proc-macro export has no coverage data")
    with (directory / "export.stdout").open("rb") as stream, (directory / "export.json.gz").open("wb") as destination:
        with gzip.GzipFile(filename="", mode="wb", fileobj=destination, mtime=0) as compressed:
            shutil.copyfileobj(stream, compressed)
    (directory / "export.stdout").unlink()


def validate_tool_versions(versions):
    """Require one pinned Rust release and its matching branch-coverage tools."""
    fields = dict(line.split(": ", 1) for line in versions["rustc"].splitlines() if ": " in line)
    if (not versions["rustc"].startswith(f"rustc {TOOLCHAIN} ")
            or fields.get("release") != TOOLCHAIN
            or not fields.get("host", "").endswith("-unknown-linux-gnu")
            or fields.get("LLVM version") != "23.1.5"
            or not versions["cargo"].startswith(f"cargo {TOOLCHAIN} ")
            or not versions["rustdoc"].startswith(f"rustdoc {TOOLCHAIN} ")
            or any(f"LLVM version 23.1.5-rust-{TOOLCHAIN}-stable" not in versions[name]
                   for name in ("llvm-profdata", "llvm-cov", "llvm-readobj"))):
        raise ValueError(f"Coverage requires Rust {TOOLCHAIN} Linux GNU and its LLVM 23.1.5 tools")


def discover_tools(root, output):
    """Locate the pinned Rust and LLVM tools. Find the system C compiler and linker on PATH."""
    env = {key: os.environ[key] for key in ("PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME") if key in os.environ}
    rustup = shutil.which("rustup", path=env.get("PATH"))
    if rustup is None:
        raise ValueError("rustup is required")
    tools = {"rustup": Path(rustup).resolve()}
    versions = {}
    for name in ("cargo", "rustc", "rustdoc"):
        run_command([rustup, "which", "--toolchain", TOOLCHAIN, name], root, env, output / ("which-" + name), 30)
        tools[name] = Path((output / ("which-" + name + ".stdout")).read_text().strip())
        if not tools[name].is_absolute() or not tools[name].is_file():
            raise ValueError("rustup returned a missing tool")
        run_command([str(tools[name]), "-Vv" if name == "rustc" else "--version"], root, env, output / ("version-" + name), 30)
        versions[name] = (output / ("version-" + name + ".stdout")).read_text()
    if len({tools[name].parent for name in ("cargo", "rustc", "rustdoc")}) != 1:
        raise ValueError("Rust tools came from different installations")
    fields = dict(line.split(": ", 1) for line in versions["rustc"].splitlines() if ": " in line)
    host = fields.get("host", "")
    if not host.endswith("-unknown-linux-gnu") or "/" in host:
        raise ValueError("Unsupported Rust host")
    llvm = tools["rustc"].parent.parent / "lib/rustlib" / host / "bin"
    for name in ("llvm-profdata", "llvm-cov", "llvm-readobj", "cc", "ld"):
        path = llvm / name if name.startswith("llvm-") else Path(shutil.which(name, path=env.get("PATH")) or "/missing")
        if not path.is_file():
            raise ValueError(f"Missing required tool: {name}")
        tools[name] = path
        run_command([str(path), "--version"], root, env, output / ("version-" + name), 30)
        versions[name] = (output / ("version-" + name + ".stdout")).read_text()
    validate_tool_versions(versions)
    return tools


def capture(root, group, output):
    """Capture a fixed cohort; leave partial evidence on failure."""
    if sys.platform != "linux":
        raise ValueError("Coverage capture is restricted to isolated Linux runners")
    options = group_arguments(group)
    channel_overflow = group in ("channel-overflow-std", "channel-overflow-nostd")
    root = root.resolve()
    output = output if output.is_absolute() else root / output
    target = root / "target/coverage" / group
    for path in (output, target):
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise ValueError("Coverage paths must not traverse symlinks")
    output = output.resolve()
    if output.is_relative_to(target) or target.is_relative_to(output):
        raise ValueError("Evidence must be separate from the reusable Cargo target")
    if output.exists():
        raise ValueError("Coverage output must be a fresh directory")
    output.mkdir(parents=True)
    receipt = {"group": group, "capture_complete": False, "coverage_complete": False,
               "target": str(target), "started": time.time(),
               "metadata": {key: os.environ[key] for key in (
                   "GITHUB_SHA", "GITHUB_HEAD_REF", "RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion") if key in os.environ}}
    before = tools = identities = None
    failure = None
    try:
        receipt["initial_free_bytes"] = shutil.disk_usage(output).free
        if receipt["initial_free_bytes"] < 12 * GIB:
            raise ValueError("Coverage requires 12 GiB free for target and retained evidence")
        before = source_snapshot(root)
        write_json(output / "source-before.json", before)
        if tomllib.loads((root / "rust-toolchain.toml").read_text())["toolchain"]["channel"] != TOOLCHAIN:
            raise ValueError("Repository toolchain differs from the coverage toolchain")
        tools = discover_tools(root, output)
        if channel_overflow and "host: x86_64-unknown-linux-gnu" not in (output / "version-rustc.stdout").read_text().splitlines():
            raise ValueError("Continuous channel overflow capture requires x86_64-unknown-linux-gnu")
        identities = {name: {"path": str(path), "resolved": str(path.resolve()), "sha256": digest(path)} for name, path in tools.items()}
        write_json(output / "tools-before.json", identities)
        target.mkdir(parents=True, exist_ok=True)
        env = capture_environment(os.environ, tools, target)
        if channel_overflow:
            env["RUSTFLAGS"] += " -C llvm-args=-runtime-counter-relocation"
        write_json(output / "environment.json", env)
        # Capture external Cargo configuration identities, never their contents.
        configs = {path for parent in (root, *root.parents) for path in (parent / ".cargo/config", parent / ".cargo/config.toml")}
        cargo_home = Path(env.get("CARGO_HOME", str(Path(env["HOME"]) / ".cargo")))
        configs.update((cargo_home / "config", cargo_home / "config.toml"))
        config_before = {str(path): digest(path) for path in configs if path.is_file()}
        write_json(output / "cargo-config-before.json", config_before)
        build_raw = output / "build-raw"
        build_raw.mkdir()
        env["LLVM_PROFILE_FILE"] = str(build_raw / "current-%p-%m.profraw")
        run_command([str(tools["cargo"]), "test", "--locked", "-j1", "--message-format=json-render-diagnostics",
                     *options, "--no-run"], root, env, output / "build", 1800)
        build_output = (output / "build.stdout").read_text()
        hosts = parse_artifacts(build_output, root, target, group)
        write_json(output / "compiler-artifacts.json", hosts)
        objects = output / "objects"
        objects.mkdir()
        if group in COMPILER_MACROS:
            macro_record = parse_macro_object(build_output, root, target, group)
            macro = output / "macro-object"
            macro.mkdir()
            original = Path(macro_record["filenames"][0])
            retained = objects / original.name
            shutil.copy2(original, retained)
            if digest(original) != digest(retained):
                raise ValueError("Retained proc-macro object differs from Cargo artifact")
            write_json(macro / "object.json", {"artifact": macro_record, "original": str(original),
                                                "retained": str(retained), "sha256": digest(retained)})
            if group == "sqlite-derive":
                # Compile three fixture libraries: one named like the driver, one with a direct driver dependency,
                # and one with a renamed dependency. Reuse Cargo's instrumented libraries and emit metadata only.
                fixture = root / "crates/rca-macros/tests/fixtures/diesel-self"
                externs = draft_self_rlibs(build_output, root, target)
                dependency_dirs = draft_self_dependency_dirs(build_output, target)
                cargo_profiles = {p.name for p in build_raw.glob("*.profraw")}
                caller_profiles = {}
                self_profiles = set()
                for case, caller, source, package_name, crate, alias in (
                    ("self", fixture, "src/lib.rs", "rca-diesel", "diesel", "upstream_diesel"),
                    ("direct", fixture / "direct", "lib.rs", "draft-direct", "draft_direct", "diesel"),
                    ("renamed", fixture / "renamed", "lib.rs", "draft-renamed", "draft_renamed", "engine"),
                ):
                    preceding_profiles = cargo_profiles | self_profiles
                    prefix = macro / f"draft-{case}"
                    run_command([str(tools["rustc"]), *shlex.split(env["RUSTFLAGS"]), f"--crate-name={crate}",
                                 "--crate-type=lib", "--edition=2024", "--emit=metadata",
                                 "--extern", f"rca_macros={original}",
                                 "--extern", f"{alias}={externs['upstream_diesel']}",
                                 *(arg for path in dependency_dirs for arg in ("-L", f"dependency={path}")),
                                 "--out-dir", str(macro), str(caller / source)], caller,
                                dict(env, CARGO_MANIFEST_DIR=str(caller), CARGO_PKG_NAME=package_name,
                                     CARGO_CRATE_NAME=crate), prefix, 120)
                    metadata = macro / f"lib{crate}.rmeta"
                    if not metadata.is_file() or not metadata.stat().st_size or prefix.with_suffix(".stderr").stat().st_size:
                        raise ValueError(f"Draft {case} library did not compile cleanly")
                    if case != "direct":
                        metadata.unlink()
                    pid = json.loads(prefix.with_suffix(".status.json").read_text())["pid"]
                    fresh = {p.name for p in build_raw.glob("*.profraw")} - preceding_profiles
                    caller_profiles[case] = (fresh, pid)
                    self_profiles.update(fresh)
            rejection_spec = importlib.util.spec_from_file_location(
                "capture_macro_rejections", Path(__file__).with_name("capture_macro_rejections.py"))
            rejections = importlib.util.module_from_spec(rejection_spec)
            rejection_spec.loader.exec_module(rejections)
            receipt_rejections = rejections.capture_macro_rejections(
                root, macro, retained, original.parent, tools, env, run_command, group)
            profiles = sorted(build_raw.glob("*.profraw"))
            if not profiles or set(build_raw.iterdir()) != set(profiles) or any(path.is_symlink() for path in profiles):
                raise ValueError("Missing or unexpected compiler-stage profiles")
            write_json(macro / "raw-sha256.json", {path.name: digest(path) for path in profiles})
            package = root / "crates/rca-macros"
            raw_ids = profile_ids(macro, profiles, tools["llvm-profdata"], package, env)
            profiles = compiler_profiles(macro, retained, profiles, tools, package, env, raw_ids)
            selected = {p.name for p in profiles}
            if group == "sqlite-derive":
                for fresh, pid in caller_profiles.values():
                    validate_draft_self_profiles(selected, cargo_profiles, fresh, pid)
            if (not selected.intersection(receipt_rejections["profiles_before"])
                    or any(row["new_profile"] not in selected for row in receipt_rejections["invocations"])):
                raise ValueError("Successful expansion and each rejection must profile the retained macro build ID")
            if group != "macros":
                # SQLite checks successful and rejected expansions in separate exports.
                # The general macros group uses one export for both.
                rejected = [p for p in profiles if p.name not in receipt_rejections["profiles_before"]]
                profiles = [p for p in profiles if p.name in receipt_rejections["profiles_before"]]
                source = "draft" if group == "sqlite-derive" else "json_fields"
                export_macro_profiles(macro / "rejections", rejected, retained, tools, package, env,
                                      source_filter=(f"-include-filename-regex=/crates/rca-macros/src/(lib|{source})[.]rs$",))
                with gzip.open(macro / "rejections/export.json.gz", "rt") as stream:
                    validate_macro_entries(json.load(stream), root, group)
            export_macro_profiles(macro, profiles, retained, tools, package, env)
            if group == "sqlite-derive":
                # The driver derives run in the compiler, not in database_cases at runtime.
                record = parse_macro_object(build_output, root, target, "diesel-derives")
                original = Path(record["filenames"][0])
                retained = objects / original.name
                shutil.copy2(original, retained)
                fork = output / "diesel-derives-object"
                fork.mkdir()
                if digest(original) != digest(retained):
                    raise ValueError("Retained Diesel derives object differs from Cargo artifact")
                write_json(fork / "object.json", {"artifact": record, "original": str(original),
                           "retained": str(retained), "sha256": digest(retained)})
                # Compile the two valid callers without running them. The other three must report their expected errors.
                # The downstream test uses the SQLite facade. The four library cases use the direct caller's re-export.
                bridge = macro / "libdraft_direct.rmeta"
                driver_callers = {}
                ui = root / "crates/rca-macros/tests/ui/sqlite"
                manifests = fixture.parent / "manifest-reading"
                for case, caller, source, package_name, crate, kind, dependency in (
                    ("downstream", root / "tests/downstream-sqlite-dsl", "tests/expressions.rs",
                     "rca-sqlite-dsl-downstream", "expressions", "--test", f"gen={externs['rca_sqlite']}"),
                    ("transitive", fixture / "transitive", "lib.rs", "query-transitive",
                     "query_transitive", "--crate-type=lib", f"app_db={bridge}"),
                    ("driver-alias", manifests / "reserved-driver", ui / "fail_driver_alias.rs", "driver-alias",
                     "driver_alias", "--crate-type=lib", f"app_db={bridge}"),
                    ("facade-alias", manifests / "reserved-sqlite", ui / "fail_driver_alias.rs", "facade-alias",
                     "facade_alias", "--crate-type=lib", f"app_db={bridge}"),
                    ("table-errors", fixture / "transitive", ui / "fail_driver_table.rs", "query-transitive",
                     "table_errors", "--crate-type=lib", f"app_db={bridge}"),
                ):
                    errors = rejections.DRIVER_ERRORS.get(case, ())
                    previous = {p.name for p in build_raw.glob("*.profraw")}
                    metadata = fork / f"{crate}.rmeta"
                    prefix = fork / case
                    caller_env = dict(env, CARGO_MANIFEST_DIR=str(caller), CARGO_PKG_NAME=package_name, CARGO_CRATE_NAME=crate)
                    if kind == "--test":
                        caller_env["CARGO_TARGET_TMPDIR"] = str(target / "tmp")
                    try:
                        run_command([str(tools["rustc"]), *shlex.split(env["RUSTFLAGS"]), kind,
                                     f"--crate-name={crate}", "--edition=2024", "--emit=metadata",
                                     *(["--error-format=json"] if errors else []), "--extern", dependency,
                                     *(arg for path in dependency_dirs for arg in ("-L", f"dependency={path}")),
                                     "-o", str(metadata), str(caller / source)], caller, caller_env, prefix, 120)
                    except ValueError:
                        status = json.loads(prefix.with_suffix(".status.json").read_text())
                        if not errors or status["returncode"] != 1 or status["stop_reason"]:
                            raise
                        rejections.diagnostic_errors(prefix.with_suffix(".stderr").read_text(), errors)
                    else:
                        if (errors or not metadata.is_file() or (kind != "--test" and not metadata.stat().st_size)
                                or prefix.with_suffix(".stderr").stat().st_size):
                            raise ValueError(f"Unexpected compiler outcome for {case}")
                        metadata.unlink()  # Test metadata may legitimately be empty.
                    pid = json.loads(prefix.with_suffix(".status.json").read_text())["pid"]
                    driver_callers[case] = ({p.name for p in build_raw.glob("*.profraw")} - previous, pid)
                bridge.unlink()
                driver_profiles = set().union(*(names for names, _ in driver_callers.values()))
                fresh = [build_raw / name for name in sorted(driver_profiles)]
                if not fresh or any(p.is_symlink() or not p.is_file() or not p.stat().st_size for p in fresh):
                    raise ValueError("Missing or unexpected renamed caller compiler profiles")
                raw_ids.update(profile_ids(fork, fresh, tools["llvm-profdata"], package, env))
                all_profiles = [build_raw / name for name in sorted(cargo_profiles | self_profiles | driver_profiles)]
                selected = compiler_profiles(fork, retained, all_profiles, tools, package, env, raw_ids)
                for case in ("direct", "renamed"):
                    fresh_names, caller_pid = caller_profiles[case]
                    if not any(p.name in fresh_names and p.name.startswith(f"current-{caller_pid}-") for p in selected):
                        raise ValueError(f"Draft {case} caller did not load the selected Diesel derives object")
                for case, (fresh_names, caller_pid) in driver_callers.items():
                    if not any(p.name in fresh_names and p.name.startswith(f"current-{caller_pid}-") for p in selected):
                        name = "Renamed" if case == "downstream" else case.capitalize()
                        raise ValueError(f"{name} caller did not load the selected Diesel derives object")
                write_json(fork / "raw-sha256.json", {p.name: digest(p) for p in selected})
                export_macro_profiles(fork, selected, retained, tools, package, env,
                                      source_filter=("-include-filename-regex=/dependencies/rca-diesel-derives/src/",))
                with gzip.open(fork / "export.json.gz", "rt") as stream:
                    validate_fork_routines(json.load(stream), root, "rca-diesel-derives")
        for record in hosts:
            host = output / "hosts" / record["target"]["name"]
            raw = host / "raw"
            raw.mkdir(parents=True)
            original = Path(record["executable"])
            retained = objects / original.name
            shutil.copy2(original, retained)
            if digest(original) != digest(retained):
                raise ValueError("Retained object differs from Cargo executable")
            write_json(host / "object.json", {"original": str(original), "retained": str(retained), "sha256": digest(retained)})
            package = Path(record["manifest_path"]).parent
            host_env = dict(env, CARGO_MANIFEST_DIR=str(package),
                            LLVM_PROFILE_FILE=str(raw / ("current-%p%c.profraw" if channel_overflow else "current-%p-%m.profraw")),
                            LD_LIBRARY_PATH=os.pathsep.join((str(tools["llvm-cov"].parent.parent / "lib"), str(tools["rustc"].parent.parent / "lib"))))
            if group == "macros":
                # Child compilers use stable flags for diagnostics. The parent binary retains its branch instrumentation.
                del host_env["RUSTC_BOOTSTRAP"]
                host_env["RUSTFLAGS"] = RUSTFLAGS.removesuffix(" -Z coverage-options=branch")
            write_json(host / "environment.json", host_env)
            run_command(host_arguments(group, record["target"]["kind"], retained),
                        package, host_env, host / "run", 600)
            listener_child = (group in ("listener-std", "listener-critical-section", "listener-spin",
                                        "listener-std-critical-section")
                              and record["target"]["kind"] == ["test"])
            macro_child = group == "macros" and record["target"]["name"] == "reducer"
            exact_children = EXACT_CHILD_HOSTS.get((group, record["target"]["name"]))
            stdout = (host / "run.stdout").read_text()
            summary = test_summary(stdout, listener_child or exact_children is not None, macro_child)
            if (group, record["target"]["name"]) == ("core-rich", "scoped_store"):
                validate_runtime_contracts(stdout)
            if exact_children is not None:
                if len(summary["exact_children"]) != exact_children:
                    raise ValueError(f"{record['target']['name']} host must report {exact_children} successful exact-filtered children")
                if summary["ignored"] != 0 or summary["measured"] != 0:
                    raise ValueError(f"{record['target']['name']} host must run its complete parent test cohort")
            write_json(host / "test-summary.json", summary)
            profiles = sorted(raw.glob("*.profraw"))
            if not profiles or set(raw.iterdir()) != set(profiles) or any(path.is_symlink() for path in profiles):
                raise ValueError("Missing or unexpected runtime profiles")
            if exact_children is not None and len(profiles) != exact_children + 1:
                raise ValueError(f"{record['target']['name']} host must retain {exact_children + 1} parent and child profiles")
            write_json(host / "raw-sha256.json", {path.name: digest(path) for path in profiles})
            if group == "macros":
                profiles = macro_runtime_profiles(host, profiles, tools["llvm-profdata"], package, env)
            if channel_overflow and record["target"]["kind"] == ["lib"]:
                write_json(host / "overflow-outcomes.json",
                           channel_overflow_outcomes((host / "run.stdout").read_text(),
                                                     (host / "run.stderr").read_text(), host_env, profiles))
            run_command([str(tools["llvm-profdata"]), "merge", "-sparse", *map(str, profiles), "-o", str(host / "runtime.profdata")],
                        package, env, host / "merge", 120)
            run_command([str(tools["llvm-cov"]), "export", "-format=text", *(["--check-binary-ids"] if group == "macros" else []),
                         "-instr-profile=" + str(host / "runtime.profdata"), "-object", str(retained)],
                        package, env, host / "export", 120)
            if (host / "merge.stderr").stat().st_size or (host / "export.stderr").stat().st_size:
                raise ValueError("LLVM emitted diagnostics; native evidence is not admitted")
            with (host / "export.stdout").open("rb") as stream:
                data = json.load(stream)
                if not isinstance(data.get("data"), list) or not data["data"]:
                    raise ValueError("LLVM export has no coverage data")
                if group == "diesel-sqlite":
                    validate_fork_routines(data, root, "rca-diesel")
                if (group, record["target"]["name"]) == ("sqlite-standalone", "database_cases"):
                    validate_migration_hint(data, root)
            with (host / "export.stdout").open("rb") as stream, (host / "export.json.gz").open("wb") as destination:
                with gzip.GzipFile(filename="", mode="wb", fileobj=destination, mtime=0) as compressed:
                    shutil.copyfileobj(stream, compressed)
            (host / "export.stdout").unlink()  # Full bytes remain in export.json.gz.
        if group in COMPILER_MACROS:
            with gzip.open(macro / "export.json.gz", "rt") as stream:
                validate_macro_entries(json.load(stream), root, group)
        if channel_overflow and any(re.search(r"LLVM Profile (?:Error|Warning)", path.read_text())
                                    for suffix in ("*.stdout", "*.stderr") for path in output.rglob(suffix)):
            raise ValueError("LLVM profiling diagnostics invalidate channel overflow evidence")
        config_after = {str(path): digest(path) for path in configs if path.is_file()}
        write_json(output / "cargo-config-after.json", config_after)
        if config_before != config_after:
            raise ValueError("Cargo configuration changed during capture")
    except (Exception, KeyboardInterrupt) as error:
        failure = error
    finally:
        try:
            if before is not None:
                after = source_snapshot(root)
                write_json(output / "source-after.json", after)
                if after != before:
                    raise ValueError("Tracked source changed during capture")
            if tools is not None and identities is not None:
                after_tools = {name: {"path": str(path), "resolved": str(path.resolve()), "sha256": digest(path)} for name, path in tools.items()}
                write_json(output / "tools-after.json", after_tools)
                if after_tools != identities:
                    raise ValueError("Tool identity changed during capture")
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            receipt["postcheck_error"] = str(error)
            failure = failure or error
        receipt.update(finished=time.time(), capture_complete=failure is None)
        if failure is not None:
            receipt["error"] = str(failure)
        write_json(output / "capture.json", receipt)
        write_json(output / "sha256.json", {str(path.relative_to(output)): digest(path) for path in sorted(output.rglob("*")) if path.is_file()})
    if failure is not None:
        raise ValueError(f"Coverage capture failed; see {output / 'capture.json'}") from failure
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", required=True, choices=TARGETS)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    capture(root, args.group, args.output)
    print("Native evidence retained; production coverage has not been adjudicated.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
