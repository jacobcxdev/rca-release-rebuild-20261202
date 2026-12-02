#!/usr/bin/env python3
"""Capture fixed paired workloads with Windows process counters.

This script consumes eight existing binaries and their source/build receipt.
Use --allocation-counts --help for separate, opt-in preparation and checks.
Native rows use default-Core binaries; deterministic rows use test-runtime
binaries. A pass needs all 54 scenarios in one set of paired runs. With jq,
the default capture stops if a workload cannot pass. Use --keep-going to
collect the remaining rows for diagnosis. The rank modes can also stop sampling
a workload once its result is certain. A numerical pass alone does not qualify
a release.
PeakWorkingSetSize measures peak resident working-set bytes. PeakPagefileUsage
measures peak process commit charge, not physical memory or macOS footprint.
QueryProcessCycleTime includes user and kernel cycles across process threads.
Instructions are unsupported and remain null. Counter definitions:
https://learn.microsoft.com/windows/win32/api/psapi/ns-psapi-process_memory_counters
https://learn.microsoft.com/windows/win32/api/realtimeapiset/nf-realtimeapiset-queryprocesscycletime
"""

import argparse
import copy
import ctypes
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
import sys
import uuid


ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "benches/performance/scenarios.txt"
PROVIDER = "win32-process-v1"
CONFIGURATION = "split-native-deterministic-v1"
FOUNDATION_PACKAGES = ("rca-dependencies", "rca-sharing")
BINARY_ROLES = {
    f"{role}_{'deterministic_' if configuration == 'deterministic' else ''}{mode}": (role, configuration, mode)
    for role in ("candidate", "reference") for configuration in ("native", "deterministic")
    for mode in ("normal", "allocation")
}
SHUTDOWN_LIVE_LIMITS = {
    "shutdown/abortive/live/1": 1,
    "shutdown/abortive/live/8": 8,
    "shutdown/abortive/burst/8": 8,
    "shutdown/abortive/burst/64": 64,
}
RANK_PROTOCOL = "windows-native-rank-experiment-v2"
SHORT_BUDGET_PROTOCOL = "windows-native-rank-short-budget-v3"
TIMING_DECISION = "ordered-median-bounds-v2"
CONTROL_FAILURE = "same-source measurement failed: repeatability control exceeded"


class PrefixStopped(ValueError):
    """No remaining observations can change this non-passing decision."""

    def __init__(self, decision, message):
        super().__init__(message)
        self.decision = decision


class FileTime(ctypes.Structure):
    """Keep the Windows FILETIME layout independent of host C-long width."""

    _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]

    def ticks(self):
        """Return the original count of 100-nanosecond units."""
        return self.dwLowDateTime | (self.dwHighDateTime << 32)


class ProcessMemoryCounters(ctypes.Structure):
    """Match the documented PROCESS_MEMORY_COUNTERS structure."""

    _fields_ = [("cb", ctypes.c_uint32), ("PageFaultCount", ctypes.c_uint32)] + [
        (name, ctypes.c_size_t) for name in (
            "PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage",
            "QuotaPagedPoolUsage", "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage",
            "PagefileUsage", "PeakPagefileUsage")]


class WindowsCounters:
    """Read process-lifetime counters before the retained handle closes."""

    def __init__(self, kernel32=None, psapi=None):
        if kernel32 is None:
            if sys.platform != "win32":
                raise OSError("Windows capture requires Windows")
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            psapi = ctypes.WinDLL("psapi", use_last_error=True)
        self.kernel32, self.psapi = kernel32, psapi
        kernel32.QueryProcessCycleTime.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64)]
        kernel32.QueryProcessCycleTime.restype = ctypes.c_int32
        kernel32.GetProcessTimes.argtypes = [ctypes.c_void_p] + [ctypes.POINTER(FileTime)] * 4
        kernel32.GetProcessTimes.restype = ctypes.c_int32
        psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.POINTER(ProcessMemoryCounters), ctypes.c_uint32]
        psapi.GetProcessMemoryInfo.restype = ctypes.c_int32

    def read(self, handle):
        """Fail if any required API fails or returns invalid counters."""
        cycles = ctypes.c_uint64()
        creation, exit_time, kernel, user = (FileTime() for _ in range(4))
        memory = ProcessMemoryCounters()
        memory.cb = ctypes.sizeof(memory)
        calls = (
            ("QueryProcessCycleTime", self.kernel32.QueryProcessCycleTime,
             (handle, ctypes.byref(cycles))),
            ("GetProcessTimes", self.kernel32.GetProcessTimes,
             (handle, *(ctypes.byref(value) for value in (creation, exit_time, kernel, user)))),
            ("GetProcessMemoryInfo", self.psapi.GetProcessMemoryInfo,
             (handle, ctypes.byref(memory), memory.cb)),
        )
        for name, function, arguments in calls:
            if not function(*arguments):
                raise OSError(ctypes.get_last_error(), f"{name} failed")
        result = {
            "QueryProcessCycleTime": cycles.value,
            "CreationTime100ns": creation.ticks(), "ExitTime100ns": exit_time.ticks(),
            "KernelTime100ns": kernel.ticks(), "UserTime100ns": user.ticks(),
            "PeakWorkingSetSize": memory.PeakWorkingSetSize,
            "PeakPagefileUsage": memory.PeakPagefileUsage,
            "PageFaultCount": memory.PageFaultCount, "instructions_retired": None,
        }
        validate_counters(result)
        return result


def write_json(path, value):
    """Create evidence without replacing an earlier file."""
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")


def sha256(path):
    """Hash a complete input without loading a binary into memory."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run_process(command, stem, env, timeout, provider):
    """Retain raw output and counters, terminating only this child on timeout."""
    with stem.with_suffix(".stdout").open("xb") as stdout, stem.with_suffix(".stderr").open("xb") as stderr:
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr, env=env)
        try:
            try:
                process.wait(timeout=timeout)
            except BaseException:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
                raise
            if process.returncode != 0:
                raise subprocess.CalledProcessError(process.returncode, command)
            # CPython retains this Windows handle after wait(), unlike reopening
            # by PID after exit. It belongs only to the child created above.
            counters = provider.read(int(process._handle))
            write_json(stem.with_suffix(".counters.json"), counters)
            return counters
        finally:
            process._handle.Close()


def load_scenarios():
    """Read the pinned 54-scenario manifest, including bounded shutdown memory."""
    scenarios = MANIFEST.read_text(encoding="utf-8").splitlines()
    if len(scenarios) != 54 or len(set(scenarios)) != 54 or any(not value.strip() for value in scenarios):
        raise ValueError("expected 54 distinct qualification scenarios")
    return scenarios


def allocation_samples(scenario):
    """Use the same ordered sample rules as the native qualification script."""
    if scenario.endswith("/1000"):
        return 200
    if scenario == "deterministic/budget":
        return 5
    if scenario.startswith(("mailbox/", "shutdown/")) or scenario.endswith("/64"):
        return 500
    return 1000


def operations_per_sample(scenario):
    """Match the units asserted by the common qualification workload."""
    if scenario in SHUTDOWN_LIVE_LIMITS:
        return SHUTDOWN_LIVE_LIMITS[scenario]
    if scenario.startswith("external_commit/"):
        parts = scenario.split("/")
        return int(parts[2].split("_")[0]) * (8 if parts[3] == "saturated" else 1)
    if scenario.startswith("mailbox/"):
        return 34
    if scenario == "action_task/finish":
        return 3
    if scenario == "deterministic/budget":
        return 100000
    if scenario.startswith(("independent_stores/", "observation/fanout/", "cancellation/",
                            "action_task/fanout/", "timer/insert/", "deterministic/")):
        return int(scenario.rsplit("/", 1)[1])
    return 1


def validate_shutdown_lifetime(value, scenario, samples):
    """Require each bounded batch to retire before the next batch starts."""
    limit = SHUTDOWN_LIVE_LIMITS.get(scenario)
    if limit is None:
        if "shutdown_lifetime" in value:
            raise ValueError("unexpected shutdown lifetime evidence")
        return
    batches = samples + min(samples, 20)
    expected = dict(live_limit=limit, maximum_unfinished=limit, batches=batches,
                    spawned=limit * batches, dropped=limit * batches,
                    unfinished=0, maximum_batch_end_unfinished=0)
    lifetime = value.get("shutdown_lifetime")
    if not isinstance(lifetime, dict) or lifetime.keys() != expected.keys() or any(
            type(lifetime[key]) is not int or lifetime[key] != count
            for key, count in expected.items()):
        raise ValueError("invalid bounded shutdown lifetime evidence")


def validate_measurement(value, scenario, samples, mode):
    """Reject altered workloads, missing measurements and non-finite values."""
    if not isinstance(value, dict) or value.get("scenario") != scenario:
        raise ValueError("workload scenario mismatch")
    for key, expected in (("samples", samples), ("operations", samples * operations_per_sample(scenario))):
        if type(value.get(key)) is not int or value[key] != expected:
            raise ValueError(f"workload {key} mismatch")
    validate_shutdown_lifetime(value, scenario, samples)
    for key in ("allocations", "allocated_bytes", "task_wakes", "peak_bytes"):
        if type(value.get(key)) is not int or value[key] < 0:
            raise ValueError(f"invalid workload metric: {key}")
    throughput = value.get("throughput_per_second")
    if type(throughput) not in (float, int) or not math.isfinite(throughput) or throughput <= 0:
        raise ValueError("invalid throughput")
    latency = value.get("latency_ns", {})
    values = [latency.get(key) for key in ("p50", "p95", "p99")] if isinstance(latency, dict) else []
    if len(values) != 3 or any(type(item) is not int or item <= 0 for item in values) or values != sorted(values):
        raise ValueError("invalid latency percentiles")
    if mode == "normal" and any(value[key] for key in ("allocations", "allocated_bytes", "peak_bytes")):
        raise ValueError("normal measurement contains allocator instrumentation")
    if mode == "allocation" and any(value[key] == 0 for key in ("allocations", "allocated_bytes", "peak_bytes")):
        raise ValueError("allocation measurement contains no heap evidence")
    if value["task_wakes"] == 0:
        raise ValueError("workload recorded no task polls")
    if (scenario == "deterministic/budget" and mode == "normal" and samples == 1024
            and value["task_wakes"] != samples * operations_per_sample(scenario)):
        raise ValueError("short budget did not exhaust every full poll budget")


def validate_counters(value):
    """Require native units without manufacturing unsupported instructions."""
    positive = ("QueryProcessCycleTime", "CreationTime100ns", "ExitTime100ns", "PeakWorkingSetSize", "PeakPagefileUsage")
    for key in (*positive, "KernelTime100ns", "UserTime100ns", "PageFaultCount"):
        if type(value.get(key)) is not int or value[key] < (1 if key in positive else 0):
            raise ValueError(f"invalid Windows process counter: {key}")
    if value["ExitTime100ns"] < value["CreationTime100ns"] or value.get("instructions_retired", False) is not None:
        raise ValueError("invalid process lifetime or unsupported instruction counter")


def validate_source_metadata(value):
    """Require pinned source and tool identities from the separate build step."""
    try:
        for role in ("candidate", "reference"):
            for key, length in (("revision", 40), ("tree", 40), ("lock_sha256", 64),
                                ("manifest_sha256", 64), ("original_harness_sha256", 64)):
                if not re.fullmatch(f"[0-9a-f]{{{length}}}", value[role][key]):
                    raise ValueError(f"invalid {role} {key}")
        if not re.fullmatch("[0-9a-f]{64}", value["harness_sha256"]):
            raise ValueError("invalid common harness hash")
        if not re.fullmatch("[0-9a-f]{64}", value["harness_module_sha256"]):
            raise ValueError("invalid common harness module hash")
        if not re.fullmatch("[0-9a-f]{64}", value["scenario_manifest_sha256"]):
            raise ValueError("invalid scenario manifest hash")
        tools = value["toolchain"]
        if (tools["rustc"] != "rustc 1.100.1 (20ddd0171 2026-11-25)"
                or tools["cargo"] != "cargo 1.100.1 (3acc79c0c 2026-11-05)"
                or tools["rustc_commit"] != "20ddd01716a87c0fcf06ae4752d85a4abc15bcdf"):
            raise ValueError("Windows capture requires pinned Rust 1.100.1")
        if tools["target"] != "x86_64-pc-windows-msvc":
            raise ValueError("invalid Windows toolchain identity")
        if value["candidate"]["revision"] == value["reference"]["revision"] and value["candidate"] != value["reference"]:
            raise ValueError("same-source controls require identical original source and feature identities")
    except (KeyError, TypeError) as error:
        raise ValueError("missing or malformed source/build metadata") from error


def validate_metadata(value):
    """Require common identities and all eight runtime build configurations."""
    validate_source_metadata(value)
    try:
        for role in ("candidate", "reference"):
            if not re.fullmatch("[0-9a-f]{64}", value[role]["tokio_manifest_sha256"]):
                raise ValueError(f"invalid {role} tokio_manifest_sha256")
        validate_configurations(value)
        if value["candidate"]["revision"] == value["reference"]["revision"]:
            for role in BINARY_ROLES:
                if role.startswith("candidate_"):
                    left = value["binaries"][role]
                    right = value["binaries"]["reference_" + role.removeprefix("candidate_")]
                    if (left["source_root"] == right["source_root"]
                            or any(left[k] != right[k] for k in ("source_manifest_sha256", "harness_sha256",
                                                                 "manifest_sha256", "lock_sha256", "core_features"))):
                        raise ValueError("same-source controls require separate builds with matched effective inputs")
    except (KeyError, TypeError) as error:
        raise ValueError("missing or malformed source/build metadata") from error


def validate_configurations(value):
    """Bind eight build roles to their effective source and actual Core features."""
    if value["configuration"] != CONFIGURATION or set(value["binaries"]) != set(BINARY_ROLES):
        raise ValueError("split qualification requires exactly eight binary roles")
    commands = {item["binary_role"]: item for item in value["commands"]}
    if len(value["commands"]) != 8 or set(commands) != set(BINARY_ROLES):
        raise ValueError("exactly eight distinct build commands are required")
    source_fields = ("source_manifest_sha256", "harness_sha256", "manifest_sha256", "lock_sha256")
    for key, (role, configuration, mode) in BINARY_ROLES.items():
        binary, command = value["binaries"][key], commands[key]
        native = configuration == "native"
        deterministic_features = value[role]["deterministic_core_features"]
        if deterministic_features not in (["default", "test-util"], ["default", "diagnostics", "test-util"]):
            raise ValueError("invalid deterministic Core features")
        expected_features = ["default"] if native else deterministic_features
        if binary["configuration"] != configuration or binary["core_features"] != expected_features:
            raise ValueError(f"binary configuration or Core features differ: {key}")
        for digest in (binary["sha256"], *(binary[field] for field in source_fields),
                       value[f"{role}_source_manifest_sha256"], command["transcript_sha256"]):
            if not re.fullmatch("[0-9a-f]{64}", digest):
                raise ValueError(f"invalid source/build hash: {key}")
        before = {"crates/rca-tokio/benches/qualification.rs": ("harness_sha256", value["harness_sha256"]),
                  "crates/rca-tokio/Cargo.toml": ("manifest_sha256", value[role]["tokio_manifest_sha256"]),
                  "Cargo.lock": ("lock_sha256", value[role]["lock_sha256"])}
        if native:
            expected = {path: {"before_sha256": digest, "after_sha256": binary[field]}
                        for path, (field, digest) in before.items()}
            if binary["transformation"]["files"] != expected:
                raise ValueError(f"native transformation must bind exactly the three staged files: {key}")
        elif (any(binary[field] != digest for field, digest in before.values())
              or binary["source_manifest_sha256"] != value[f"{role}_source_manifest_sha256"]
              or "transformation" in binary):
            raise ValueError(f"deterministic source must retain the original common harness and dependency graph: {key}")
        normal_key = key.removesuffix(mode) + "normal"
        if any(binary[field] != value["binaries"][normal_key][field] for field in (*source_fields, "source_root", "source_manifest")):
            raise ValueError(f"normal/allocation source mismatch: {key}")
        source_root = binary["source_root"].replace("\\", "/").rstrip("/")
        if type(command["returncode"]) is not int or command["returncode"] != 0 or command["binary"]["sha256"] != binary["sha256"]:
            raise ValueError(f"unsuccessful or mismatched build command: {key}")
        for field, name, kind, crate_type, features, test, package, src in (
                ("core_artifact", "rca_core", "lib", "lib", expected_features, False, "rca-core", "src/lib.rs"),
                ("cargo_artifact", "qualification", "bench", "bin", ["qualification-dhat"] if mode == "allocation" else [],
                 True, "rca-tokio", "benches/qualification.rs")):
            artifact = command[field]
            target, profile = artifact["target"], artifact["profile"]
            if (artifact["reason"] != "compiler-artifact" or target["name"] != name or target["kind"] != [kind]
                    or target["crate_types"] != [crate_type] or artifact["features"] != features
                    or artifact["manifest_path"].replace("\\", "/") != f"{source_root}/crates/{package}/Cargo.toml"
                    or target["src_path"].replace("\\", "/") != f"{source_root}/crates/{package}/{src}"
                    or profile["opt_level"] != "3" or profile["debuginfo"] != 2
                    or profile["test"] is not test or profile["debug_assertions"] is not False
                    or profile["overflow_checks"] is not False):
                raise ValueError(f"unexpected compiler artifact features, source or profile: {key}/{field}")
            if test and (artifact["executable"] != binary["path"] or binary["path"] not in artifact["filenames"]):
                raise ValueError(f"compiler artifact does not identify the selected binary: {key}")
            if not test and artifact["executable"] is not None:
                raise ValueError(f"Core artifact is not a library: {key}")
    if value["binaries"]["candidate_normal"]["harness_sha256"] != value["binaries"]["reference_normal"]["harness_sha256"]:
        raise ValueError("candidate/reference native harnesses differ")
    if len({value["binaries"][key]["source_root"] for key in BINARY_ROLES if key.endswith("_normal")}) != 4:
        raise ValueError("four distinct candidate/reference native/deterministic source roots are required")


def validate_build_transcripts(source):
    """Check Core, its extracted libraries, and the benchmark against each pinned build log."""
    pins = {}
    for command in source["commands"]:
        path = Path(command["transcript"]).resolve(strict=True)
        if sha256(path) != command["transcript_sha256"]:
            raise ValueError("build transcript hash differs from source/build receipt")
        selected = {"rca_core": [], "qualification": []}
        binary = source["binaries"][command["binary_role"]]
        root = Path(binary["source_root"])
        foundations = {package.replace("-", "_"): [] for package in FOUNDATION_PACKAGES}
        finished, last = [], None
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                if not line.lstrip().startswith("{"):
                    continue
                record = json.loads(line)
                last = record
                if record.get("reason") == "build-finished":
                    finished.append(record)
                if record.get("reason") == "compiler-artifact":
                    target = record.get("target", {})
                    name = target.get("name")
                    if name in foundations:
                        foundations[name].append(record)
                    if (name == "rca_core" and target.get("kind") == ["lib"]
                            or name == "qualification" and target.get("kind") == ["bench"]):
                        selected[name].append(record)
        if selected != {"rca_core": [command["core_artifact"]], "qualification": [command["cargo_artifact"]]}:
            raise ValueError("build transcript does not contain the unique selected compiler artifacts")
        for package in FOUNDATION_PACKAGES:
            directory = root / "crates" / package
            rows = foundations[package.replace("-", "_")]
            if not (directory / "Cargo.toml").is_file():
                if rows:
                    raise ValueError(f"unexpected {package} compiler artifact for this source")
                continue
            if len(rows) != 1:
                raise ValueError(f"expected one {package} compiler artifact")
            row = rows[0]
            features = [] if package == "rca-sharing" else [
                flag for flag in ("default", "test-util") if flag in binary["core_features"]]
            if (row.get("features") != features or row.get("profile") != command["core_artifact"]["profile"]
                    or row["target"].get("kind") != ["lib"] or row["target"].get("crate_types") != ["lib"]
                    or Path(row["target"]["src_path"]) != directory / "src/lib.rs"
                    or Path(row["manifest_path"]) != directory / "Cargo.toml" or row["executable"] is not None):
                raise ValueError(f"unexpected {package} compiler artifact features, source or profile")
        if len(finished) != 1 or finished[0].get("success") is not True or last != finished[0]:
            raise ValueError("build transcript lacks one successful terminal build-finished record")
        pins[path] = command["transcript_sha256"]
    return pins


def native_staged_files(original):
    """Derive the reviewed native-only harness and remove its two test-runtime edges."""
    def once(text, old, new):
        if text.count(old) != 1:
            raise ValueError("native staging input does not match the fixed transformation")
        return text.replace(old, new, 1)

    harness = original["crates/rca-tokio/benches/qualification.rs"].decode("utf-8")
    for declaration in ("use rca_test::{DEFAULT_STEP_BUDGET, DeterministicRuntime};",
                        "fn measure_sync<F>(", "fn deterministic(", "struct InfiniteSelfWake;",
                        "impl Future for InfiniteSelfWake {"):
        harness = once(harness, declaration, "#[cfg(any())]\n" + declaration)
    for name in ("ready/1", "ready/16", "ready/256", "timer/1", "timer/1000", "budget"):
        harness = once(harness, f'    "deterministic/{name}",\n', "")
    harness = once(harness, '    if let Some(kind) = scenario.strip_prefix("deterministic/") {\n'
                           '        return deterministic(kind, samples);\n    }\n', "")
    manifest = once(original["crates/rca-tokio/Cargo.toml"], b"rca-test.workspace = true\n", b"")
    lock = original["Cargo.lock"]
    packages = list(re.finditer(rb'(?ms)^\[\[package\]\]\nname = "rca-tokio"\n.*?(?=^\[\[package\]\]|\Z)', lock))
    if len(packages) != 1:
        raise ValueError("native staging requires one rca-tokio lockfile package")
    package = packages[0]
    lock = lock[:package.start()] + once(package.group(), b' "rca-test",\n', b"") + lock[package.end():]
    return {"crates/rca-tokio/benches/qualification.rs": harness.encode("utf-8"),
            "crates/rca-tokio/Cargo.toml": manifest, "Cargo.lock": lock}


def validate_staged_sources(source):
    """Check existing full inventories and permit only the three native staging edits."""
    roots, inventories = set(), {}
    for key, (role, configuration, mode) in BINARY_ROLES.items():
        if mode != "normal":
            continue
        binary = source["binaries"][key]
        root = Path(binary["source_root"]).resolve(strict=True)
        roots.add(root)
        manifest = Path(binary["source_manifest"]).resolve(strict=True)
        if sha256(manifest) != binary["source_manifest_sha256"]:
            raise ValueError("source inventory hash differs from source/build receipt")
        inventory = json.loads(manifest.read_text(encoding="utf-8"))
        if not isinstance(inventory, dict) or not inventory:
            raise ValueError("source inventory must contain the complete relative-path hash map")
        for relative, digest in inventory.items():
            path = root / relative
            if (Path(relative).is_absolute() or ".." in Path(relative).parts or path.is_symlink()
                    or not path.resolve(strict=True).is_relative_to(root)
                    or not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)
                    or sha256(path) != digest):
                raise ValueError(f"staged source differs from its inventory: {relative}")
        if {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file() or path.is_symlink()} != set(inventory):
            raise ValueError("staged source membership differs from its inventory")
        for relative, digest in (("Cargo.toml", source[role]["manifest_sha256"]),
                                 ("Cargo.lock", binary["lock_sha256"]),
                                 ("crates/rca-tokio/Cargo.toml", binary["manifest_sha256"]),
                                 ("crates/rca-tokio/benches/qualification.rs", binary["harness_sha256"]),
                                 ("crates/rca-tokio/benches/qualification/shutdown.rs", source["harness_module_sha256"])):
            if inventory.get(relative) != digest:
                raise ValueError(f"source inventory does not bind {relative}")
        inventories[role, configuration] = inventory
    if len(roots) != 4:
        raise ValueError("staged source roots must resolve to four distinct directories")
    for role in ("candidate", "reference"):
        native, deterministic = inventories[role, "native"], inventories[role, "deterministic"]
        changed = {path for path in native.keys() | deterministic.keys() if native.get(path) != deterministic.get(path)}
        expected = set(source["binaries"][f"{role}_normal"]["transformation"]["files"])
        if native.keys() != deterministic.keys() or changed != expected:
            raise ValueError("native staging changed source outside the exact three-file transformation")
        root = Path(source["binaries"][f"{role}_deterministic_normal"]["source_root"])
        transformed = native_staged_files({path: (root / path).read_bytes() for path in expected})
        if any(native[path] != hashlib.sha256(content).hexdigest() for path, content in transformed.items()):
            raise ValueError("native source differs from the fixed three-file transformation")


def host_metadata():
    """Record Windows and CPU identity without changing host scheduling."""
    if sys.platform != "win32":
        raise OSError("Windows capture requires Windows")
    import winreg
    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as key:
        cpu = winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
    return {"system": "Windows", "os": platform.platform(), "machine_model": platform.machine(),
            "cpu": cpu, "logical_cpus": os.cpu_count(), "hostname": platform.node(),
            "python": sys.version, "python_executable": sys.executable}


def aggregate(normal, allocation, pairs, revision, runner):
    """Keep reporting medians separate from the complete paired observations."""
    row = copy.deepcopy(normal[0])
    for key in ("repetition", "order", "windows_process_counters"):
        row.pop(key, None)
    for key in ("throughput_per_second", "task_wakes", "cpu_cycles", "peak_working_set_bytes", "peak_commit_bytes"):
        row[key] = statistics.median(item[key] for item in normal)
    row["latency_ns"] = {key: statistics.median(item["latency_ns"][key] for item in normal) for key in ("p50", "p95", "p99")}
    for key in ("allocations", "allocated_bytes", "peak_bytes"):
        row[key] = statistics.median(item[key] for item in allocation)
    row.update(revision=revision, runner=runner, allocation_samples=allocation[0]["samples"],
               allocation_operations=allocation[0]["operations"], normal_repetitions=len(normal),
               allocation_repetitions=6, pairs=pairs, rationale_id=None)
    return row


def verified_rules_digest(rules):
    """Bind a decision to the bytes admitted and actually supplied to jq."""
    digest = hashlib.sha256(rules.encode("utf-8")).hexdigest()
    if sha256(Path(__file__).with_name("native_performance_rows.jq")) != digest:
        raise ValueError("native numerical rules changed during capture")
    return digest


def check_completed_row(jq, rules, path, *, same_source):
    """Stop a doomed capture without issuing a partial qualification result."""
    result = subprocess.run([
        jq, "--argjson", "control", json.dumps(same_source), "--arg", "control_failure", CONTROL_FAILURE, "-r",
        rules + '\nnative_row_comparison_v2(.candidate; true; null; $control)'
        ' | select(.decision != "pass") | if $control and .decision == "regression" then .decision = $control_failure else . end'
        ' | [.scenario, .decision, .regressed_metrics, .inconclusive_metrics] | @json',
        str(path),
    ], capture_output=True, text=True)
    if result.returncode:
        raise ValueError(f"cannot compare {path.name}: {result.stderr.strip()}")
    if result.stdout.strip():
        verified_rules_digest(rules)
        raise ValueError(f"completed row did not pass: {result.stdout.strip()}")


def check_prefix(jq, rules, scenario, mode, pairs, normal_repetitions, index, output, *, same_source, short_budget=False):
    """Stop on a terminal non-pass; otherwise say whether more pairs can affect the decision."""
    planned = {"normal": normal_repetitions, "allocation": 6}
    observed = {mode: len(data) for mode, data in pairs.items()}
    missing = {mode: (limit - observed[mode]) // 2 for mode, limit in planned.items()}
    if short_budget:
        missing = {key: {"reference-candidate": limit // 2 - (observed[key] + 1) // 2,
                         "candidate-reference": limit // 2 - observed[key] // 2}
                   for key, limit in planned.items()}
    evaluator = "native_prefix_check(.mode; .missing)" if short_budget else "native_timing_prefix(.mode; .missing; .control)"
    comparison = subprocess.run([
        jq, "-c", rules + "\n" + evaluator,
    ], input=json.dumps({"scenario": scenario, "mode": mode, "missing": missing[mode], "control": same_source,
                        "pairs": {key: data if key == mode else [] for key, data in pairs.items()}}),
        capture_output=True, text=True)
    if comparison.returncode:
        raise ValueError(f"cannot check {scenario} prefix: {comparison.stderr.strip()}")
    verdict = json.loads(comparison.stdout)
    if short_budget:
        if "lower_bounds" not in verdict:
            return verdict["monitor"]
        decision = "regression"
    else:
        decision = verdict["decision"]
        if decision in ("pass", "continue"):
            return decision == "continue"
        if decision not in ("regression", "inconclusive"):
            raise ValueError(f"invalid timing decision: {decision}")
    hashes = {}
    for name, data in pairs.items():
        for pair in data:
            path = f"raw/pair-{name}-{index:02d}-{pair['repetition']:02d}.json"
            content = (output / path).read_bytes()
            if json.loads(content) != pair:
                raise ValueError(f"prefix evidence changed: {path}")
            hashes[path] = hashlib.sha256(content).hexdigest()
    proof = {
        "complete": False, "scenario": scenario, "row_index": index, "mode": mode,
        "regression_limit": verdict["limit"], "planned_pairs": planned,
        "observed_pairs": observed, "missing_per_order": missing,
        "row_rules_sha256": verified_rules_digest(rules),
        "inputs_sha256": sha256(output / "inputs.json"), "pair_sha256": hashes,
    }
    if short_budget:
        proof.update(method="zero-filled order-stratified paired medians", lower_bounds=verdict["lower_bounds"])
        write_json(output / "prefix-rejection.json", proof)
    else:
        proof.update(method=TIMING_DECISION, verdict=verdict)
        write_json(output / "prefix-decision.json", proof)
    display = {**verdict, "decision": CONTROL_FAILURE} if same_source and decision == "regression" else verdict
    raise PrefixStopped("reject" if decision == "regression" else decision, f"{scenario}: {display}")


def select_row_checker(jq, keep_going, *, required=False):
    """Check that the selected executable can load the row comparison before capture."""
    if keep_going:
        if jq is not None:
            raise ValueError("--jq and --keep-going cannot be used together")
        return None
    executable = str(Path(jq).absolute()) if jq is not None else shutil.which("jq")
    if executable is None:
        if required:
            raise ValueError("experimental rank evidence requires jq")
        print("jq not found: collecting all rows; the full comparison is still required", file=sys.stderr)
        return None
    try:
        result = subprocess.run([
            executable, "-L", str(Path(__file__).resolve().parent), "-ne",
            'include "native_performance_rows"; [] | map(native_row_comparison(.; true; null)'
            ' | native_prefix_check("normal"; 0) | native_row_comparison_v2(.; true; null; true)'
            ' | native_timing_prefix("normal"; 0; true)) == []',
        ], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ValueError(f"cannot run jq at {executable}: {error}") from error
    if result.returncode or result.stdout.strip() != "true":
        raise ValueError(f"jq at {executable} cannot load the row comparison: {result.stderr.strip()}")
    return executable


def load_rank_evidence():
    """Load the adjacent verifier even under the qualification host's Python -I -S."""
    path = Path(__file__).with_name("native_rank_evidence.py")
    spec = importlib.util.spec_from_file_location("native_rank_evidence", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def rank_reference(output, report, replay_release=None):
    """Bind an offline numerical replay to the checkout and verified release policy."""
    receipt = (output / "source-build.json").read_bytes()
    if hashlib.sha256(receipt).hexdigest() != report["source_build_sha256"]:
        raise ValueError("source/build receipt changed after rank replay")
    source = json.loads(receipt)
    head = subprocess.check_output(["git", "--no-replace-objects", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if source["candidate"]["revision"] != head:
        raise ValueError("release-bound replay requires the measured candidate checkout")
    options = ["--replay-release", replay_release] if replay_release is not None else []
    selection = json.loads(subprocess.check_output([
        sys.executable, "-B", str(ROOT / "scripts/native_release_reference.py"), head, *options], cwd=ROOT))
    if any(source["reference"][k] != selection[k] for k in ("revision", "tree", "lock_sha256")):
        raise ValueError("rank reference does not match the selected source")
    for role in ("candidate", "reference"):
        original = source[role]
        rev = original["revision"]
        tree = subprocess.check_output(["git", "--no-replace-objects", "rev-parse", f"{rev}^{{tree}}"], cwd=ROOT, text=True).strip()
        if original["tree"] != tree:
            raise ValueError(f"{role} tree differs from its Git commit")
        for path, field in (("Cargo.lock", "lock_sha256"), ("Cargo.toml", "manifest_sha256"),
                            ("crates/rca-tokio/Cargo.toml", "tokio_manifest_sha256"),
                            ("crates/rca-tokio/benches/qualification.rs", "original_harness_sha256")):
            data = subprocess.check_output(["git", "--no-replace-objects", "show", f"{rev}:{path}"], cwd=ROOT)
            if hashlib.sha256(data).hexdigest() != original[field]:
                raise ValueError(f"{role} {path} differs from its Git commit")
    return selection


def capture(binaries, metadata_path, output, timeout, *, keep_going=False, jq=None, experimental_rank=False,
            short_budget=False):
    """Check the inputs, then capture one cohort. Record failures during measurement."""
    if output.exists():
        raise FileExistsError(output)
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("process timeout must be positive")
    if short_budget and not experimental_rank:
        raise ValueError("short budget requires experimental rank collection")
    if experimental_rank and keep_going:
        raise ValueError("--experimental-rank and --keep-going cannot be used together")
    jq = select_row_checker(jq, keep_going, required=experimental_rank)
    rules = Path(__file__).with_name("native_performance_rows.jq").read_bytes().decode("utf-8")
    source_bytes = metadata_path.read_bytes()
    source = json.loads(source_bytes.decode("utf-8"))
    validate_metadata(source)
    same_source = source["candidate"]["revision"] == source["reference"]["revision"]
    if set(binaries) != set(BINARY_ROLES):
        raise ValueError("exactly eight candidate/reference native/deterministic normal/allocation binaries are required")
    binaries = {key: path.resolve(strict=True) for key, path in binaries.items()}
    if len(set(binaries.values())) != 8 or any(not path.is_file() for path in binaries.values()):
        raise ValueError("eight distinct binary files are required")
    identities = {key: {"path": str(path), "sha256": sha256(path)} for key, path in binaries.items()}
    if any(identity["sha256"] != source["binaries"][key]["sha256"] for key, identity in identities.items()):
        raise ValueError("binary role hash differs from source/build receipt")
    if source["harness_sha256"] != sha256(ROOT / "crates/rca-tokio/benches/qualification.rs"):
        raise ValueError("common harness differs from source/build receipt")
    if source["scenario_manifest_sha256"] != sha256(MANIFEST):
        raise ValueError("scenario manifest differs from source/build receipt")
    build_pins = validate_build_transcripts(source)
    validate_staged_sources(source)
    provider = WindowsCounters()
    host = host_metadata()
    scenarios = load_scenarios()
    recorded_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    script_hash, manifest_hash = sha256(Path(__file__)), sha256(MANIFEST)
    source_hash = hashlib.sha256(source_bytes).hexdigest()
    protocol_hash = hashlib.sha256((source["harness_sha256"] + "\n" + source["harness_module_sha256"] + "\n"
                                   + manifest_hash + "\n" + script_hash + "\n" + source_hash + "\n").encode()).hexdigest()
    runner = f"windows-native-{host.get('hostname', 'unknown')}-{source['toolchain']['target']}"
    cohort = {"id": hashlib.sha256(uuid.uuid4().bytes).hexdigest(), "recorded_at": recorded_at, "runner": runner,
              "compiler": source["toolchain"]["rustc"], "cargo": source["toolchain"]["cargo"],
              "rustc_commit": source["toolchain"]["rustc_commit"], **host,
              "protocol_sha256": protocol_hash, "qualification_source_sha256": source["harness_sha256"],
              "qualification_module_sha256": source["harness_module_sha256"],
              "qualification_script_sha256": script_hash, "scenario_manifest_sha256": manifest_hash,
              "configuration": CONFIGURATION, "source_build_sha256": source_hash}
    for role in ("candidate", "reference"):
        for name, key in (("source_tree", "tree"), ("lock_sha256", "lock_sha256"),
                          ("manifest_sha256", "manifest_sha256"), ("original_harness_sha256", "original_harness_sha256")):
            cohort[f"{role}_{name}"] = source[role][key]
    metadata = {**host, "compiler": cohort["compiler"], "cargo": cohort["cargo"],
                "rustc_commit": cohort["rustc_commit"], "resource_provider": PROVIDER,
                "cohort": cohort, "method": {"aggregation": "geometric mean of order-stratified paired medians",
                "normal_repetitions": 42, "normal_repetition_overrides": {"deterministic/budget": 10},
                "allocation_repetitions": 6,
                "pair": {f"{role}_revision": source[role]["revision"] for role in ("candidate", "reference")}},
                "binaries": identities, "source_build": source, "configuration": CONFIGURATION,
                "source_build_sha256": source_hash}
    output.mkdir()
    raw = output / "raw"
    raw.mkdir()
    with (output / "source-build.json").open("xb") as stream:
        stream.write(source_bytes)
    inputs = {"metadata": metadata, "scenarios": scenarios, "timeout_seconds": timeout}
    if not short_budget:
        metadata["method"].update(timing_decision=TIMING_DECISION, timing_rules_sha256=verified_rules_digest(rules))
    if experimental_rank:
        rank_evidence = load_rank_evidence()
        if short_budget:
            metadata["method"]["normal_sample_overrides"] = {"deterministic/budget": 1024}
        inputs.update(protocol=SHORT_BUDGET_PROTOCOL if short_budget else RANK_PROTOCOL,
                      rank_rules_sha256=verified_rules_digest(rules),
                      rank_verifier_sha256=sha256(Path(rank_evidence.__file__)))
    write_json(output / "inputs.json", inputs)
    rows = {"candidate": [], "reference": []}
    rank_rows = 0
    decision = "pass"
    env = {key: value for key, value in os.environ.items() if key not in ("RCA_QUALIFY_ALLOCATIONS", "RCA_DHAT_FILE")}
    try:
        for key, binary in binaries.items():
            stem = raw / f"{key}-list"
            run_process([str(binary), "--list"], stem, env, timeout, provider)
            expected = scenarios if BINARY_ROLES[key][1] == "deterministic" else [name for name in scenarios if not name.startswith("deterministic/")]
            if stem.with_suffix(".stdout").read_text(encoding="utf-8").splitlines() != expected:
                raise ValueError(f"scenario manifest mismatch: {key}")
        for index, scenario in enumerate(scenarios):
            configuration = "deterministic" if scenario.startswith("deterministic/") else "native"
            normal_repetitions = 10 if scenario == "deterministic/budget" else 42
            observations = {role: {"normal": [], "allocation": []} for role in rows}
            pairs = {"normal": [], "allocation": []}
            normal_samples = 1024 if short_budget and scenario == "deterministic/budget" else 10000
            for mode, repetitions, samples in (("normal", normal_repetitions, normal_samples),
                                               ("allocation", 6, allocation_samples(scenario))):
                monitor = jq
                for repetition in range(1, repetitions + 1):
                    order = "reference-candidate" if repetition % 2 else "candidate-reference"
                    pair = {"repetition": repetition, "order": order}
                    for role in order.split("-"):
                        stem = raw / f"{role}-{mode}-{index:02d}-{repetition:02d}"
                        process_env = dict(env)
                        if mode == "allocation":
                            process_env.update(RCA_QUALIFY_ALLOCATIONS="1", RCA_DHAT_FILE=str(stem.with_suffix(".dhat.json")))
                        binary_key = f"{role}_{'deterministic_' if configuration == 'deterministic' else ''}{mode}"
                        counters = run_process([str(binaries[binary_key]), scenario, str(samples)], stem,
                                               process_env, timeout, provider)
                        value = json.loads(stem.with_suffix(".stdout").read_text(encoding="utf-8"))
                        validate_measurement(value, scenario, samples, mode)
                        validate_counters(counters)
                        if mode == "allocation":
                            profile = json.loads(stem.with_suffix(".dhat.json").read_text(encoding="utf-8"))
                            if profile.get("dhatFileVersion") != 2 or not isinstance(profile.get("pps"), list):
                                raise ValueError("missing or malformed DHAT profile")
                        value.update(repetition=repetition, order=order, configuration=configuration)
                        if mode == "normal":
                            value.update(cpu_cycles=counters["QueryProcessCycleTime"], instructions_retired=None,
                                         peak_working_set_bytes=counters["PeakWorkingSetSize"],
                                         peak_commit_bytes=counters["PeakPagefileUsage"], windows_process_counters=counters)
                        observations[role][mode].append(value)
                        pair[role] = value
                    pairs[mode].append(pair)
                    write_json(raw / f"pair-{mode}-{index:02d}-{repetition:02d}.json", pair)
                    # One real pair in each order suffices for an ungated mode.
                    # Otherwise unseen launches can move the median until a majority
                    # is observed. Its confidence bounds need at least as much data.
                    if (monitor and (short_budget or repetition % 2 == 0)
                            and (repetition > repetitions // 2 or (experimental_rank and repetition == 2))
                            and (experimental_rank or not (mode == "allocation" and repetition == repetitions))):
                        try:
                            monitor = check_prefix(jq, rules, scenario, mode, pairs, normal_repetitions,
                                                   index, output, same_source=same_source, short_budget=short_budget)
                        except PrefixStopped as stopped:
                            if not experimental_rank:
                                raise
                            decision = stopped.decision
                            break
                        if experimental_rank and not monitor:
                            break
                if decision != "pass":
                    break
            if experimental_rank:
                if decision != "pass":
                    break
                rank_rows += 1
                continue
            for role in rows:
                rows[role].append(aggregate(observations[role]["normal"], observations[role]["allocation"], pairs,
                                            source[role]["revision"], runner))
            completed = raw / f"completed-row-{index:02d}.json"
            write_json(completed, {role: rows[role][-1] for role in rows})
            if jq and index + 1 < len(scenarios):
                check_completed_row(jq, rules, completed, same_source=same_source)
        if any(sha256(path) != identities[key]["sha256"] for key, path in binaries.items()):
            raise ValueError("binary changed during capture")
        if sha256(metadata_path) != metadata["source_build_sha256"] or sha256(Path(__file__)) != script_hash or sha256(MANIFEST) != manifest_hash:
            raise ValueError("capture inputs changed")
        if sha256(ROOT / "crates/rca-tokio/benches/qualification.rs") != source["harness_sha256"]:
            raise ValueError("common harness changed during capture")
        if any(sha256(path) != digest for path, digest in build_pins.items()):
            raise ValueError("build transcript changed during capture")
        validate_staged_sources(source)
        verified_rules_digest(rules)
        if experimental_rank:
            result = rank_evidence.build_rank_result(output, sys.modules[__name__], jq, short_budget=short_budget)
            if result["numerical_decision"] != decision:
                raise ValueError("experimental collection and independent raw replay disagree")
            write_json(output / (rank_evidence.SHORT_BUDGET_RESULT if short_budget else rank_evidence.RESULT), result)
            return result
        documents = {}
        for role in rows:
            document = {"schema_version": 6, "suite": "rca-performance-qualification",
                        "reference_mode": "first-release-enrolment" if same_source else "release-comparison",
                        "reference_kind": "qualification" if role == "candidate" else "paired-reference",
                        "revision": source[role]["revision"], "runner": runner, "recorded_at": recorded_at,
                        "accepted_regressions": [], "metadata": metadata, "supporting_metrics": {}, "rows": rows[role]}
            write_json(output / f"{role}.json", document)
            documents[role] = document
        write_json(output / "complete.json", {"complete": True, "rows": len(scenarios), "cohort_id": cohort["id"]})
        return documents["candidate"]
    except BaseException as error:
        write_json(output / "failure.json", {"complete": False, "error": type(error).__name__, "message": str(error),
                                            "completed_rows": rank_rows if experimental_rank else len(rows["candidate"])})
        raise


def main():
    """Parse one fixed Windows capture request."""
    if sys.argv[1:2] == ["--allocation-counts"]:
        import native_allocation_counts
        return native_allocation_counts.main(sys.argv[2:])
    if sys.argv[1:2] in (["--verify-experimental-rank"], ["--verify-experimental-short-budget"]):
        rank_evidence = load_rank_evidence()
        replay_option = sys.argv[1]
        parser = argparse.ArgumentParser(description="Replay experimental evidence; no qualification decision.")
        parser.add_argument(replay_option, dest="output", type=Path, required=True, metavar="OUTPUT")
        parser.add_argument("--jq", type=Path)
        identity = parser.add_mutually_exclusive_group()
        identity.add_argument("--release-reference", action="store_true",
                              help="also check the measured sources against the current release policy")
        identity.add_argument("--replay-release", metavar="TAG",
                              help="check this published tag and its original control; not current qualification")
        args = parser.parse_args()
        short_budget = replay_option == "--verify-experimental-short-budget"
        if short_budget and args.release_reference:
            raise ValueError("the short-budget experiment cannot certify current release timing")
        jq = select_row_checker(args.jq, False, required=True)
        report = rank_evidence.verify_rank_result(args.output, sys.modules[__name__], jq, short_budget=short_budget)
        result = {"verified": True, "qualification": False, "numerical_decision": report["numerical_decision"],
                  "purpose": "offline-numerical-replay"}
        if args.release_reference or args.replay_release is not None:
            selected = rank_reference(args.output, report, args.replay_release)
            result.update(reference_mode=selected["mode"], purpose=selected.get("purpose", "current-reference-check"))
            if report["numerical_decision"] == "reject":
                result["classification"] = ("control-exceeded-limit" if selected["mode"] == "first-release-enrolment"
                                            else "measured-cost-exceeded-limit")
            if args.replay_release is not None:
                result.update(subject_tag=selected["subject_tag"], reference_tag=selected["reference_tag"],
                              qualifies_current_release=False)
        print(json.dumps(result))
        if (args.release_reference or args.replay_release is not None) and report["numerical_decision"] != "pass":
            raise SystemExit(1)
        return
    parser = argparse.ArgumentParser(description=__doc__)
    for key in BINARY_ROLES:
        parser.add_argument(f"--{key.replace('_', '-')}", required=True, type=Path)
    parser.add_argument("--metadata", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--timeout-seconds", type=float, default=1800)
    rank = parser.add_mutually_exclusive_group()
    rank.add_argument("--experimental-rank", action="store_true",
                      help="stop each mode at a proven numerical result; write experimental evidence only")
    rank.add_argument("--experimental-short-budget", action="store_true",
                      help="use experimental rank bounds with 1,024 full budget exhaustions per normal process")
    checker = parser.add_mutually_exclusive_group()
    checker.add_argument("--jq", type=Path, metavar="PATH", help="use this jq executable to check paired rows")
    checker.add_argument("--keep-going", action="store_true",
                         help="collect all rows for diagnosis even if a performance limit is exceeded")
    args = parser.parse_args()
    binaries = {key: getattr(args, key) for key in BINARY_ROLES}
    ranked = args.experimental_rank or args.experimental_short_budget
    result = capture(binaries, args.metadata, args.output.resolve(), args.timeout_seconds,
                     keep_going=args.keep_going, jq=args.jq, experimental_rank=ranked,
                     short_budget=args.experimental_short_budget)
    if ranked and result["numerical_decision"] != "pass":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
