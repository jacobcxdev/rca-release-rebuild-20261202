"""Retain Windows allocation and stripped-PE observations for existing budgets.

This does not compare against macOS budgets or claim that compiled PE files ran.
"""

import argparse
import json
import os
from pathlib import Path, PureWindowsPath
import re
import shutil
import subprocess
import sys
import tempfile

import composition_performance as evidence
import composition_runner as runner
import windows_strip


ZERO_TESTS = {
    "direct_scope": "composition::scope::allocation_tests::scope_none_paths_do_not_allocate_after_warm_up",
    "combine": "composition::combine::tests::combine_all_none_widths_do_not_allocate",
}
BINARY_NAMES = (
    "direct", "composed-manual", "composed-macro", "scoped",
    "deterministic-composition-test", "tokio-application",
)


def allocation_observations(path):
    """Require every manifest row before selecting the five gated workloads."""
    return evidence._parse_allocations(Path(path), evidence.DEFAULT_ALLOCATION_MANIFEST)


def selected_allocation_values(rows, zero_tests):
    """Keep the existing thirteen budget identities without applying their limits."""
    if set(zero_tests) != set(ZERO_TESTS) or any(value is not True for value in zero_tests.values()):
        raise ValueError("both zero-allocation tests must pass")
    document = evidence.validate_budget_document(runner.BUDGET)
    result = {}
    for row in document["rows"]:
        identity = row["scenario"]
        if not identity.startswith("allocation/"):
            continue
        parts = identity.split("/")
        if len(parts) == 2:
            result[identity] = 0
        else:
            scenario, statistic = parts[1:]
            result[identity] = rows[scenario][statistic]
    if len(result) != 13:
        raise ValueError("expected thirteen existing allocation gates")
    return result


def fixed_allocation_results(raw):
    """Check the portable ceilings against the individual candidate observations."""
    aggregate = raw / "allocations.txt"
    counts = allocation_observations(aggregate)
    for line in aggregate.read_text(encoding="utf-8").splitlines():
        name = line.split()[0].removeprefix("scenario=")
        if (raw / "allocation" / f"{name}.txt").read_text(encoding="utf-8").splitlines() != [line]:
            raise ValueError(f"allocation transcript differs from its aggregate: {name}")
    zeros = {k: _zero_test(raw / f"zero-{k}.txt", name) for k, name in ZERO_TESTS.items()}
    observed = selected_allocation_values(counts, dict.fromkeys(zeros, True))
    rows = []
    for rule in evidence.validate_budget_document(runner.BUDGET)["rows"]:
        if rule["absolute_budget"] is not None:
            value = observed[rule["scenario"]]
            rows.append({**rule, "value": value, "passed": value <= rule["absolute_budget"]})
    return {"passed": all(row["passed"] for row in rows), "rows": rows}


def _artifact(log, target, name, kind, source, *, allocation=None, canonical=False):
    """Bind one fresh Cargo executable to the isolated target directory."""
    found = []
    for line in log.read_text(encoding="utf-8").splitlines():
        if not line.startswith("{"):
            continue
        record = json.loads(line)
        info = record.get("target", {})
        if (record.get("reason") == "compiler-artifact" and info.get("name") == name
                and kind in info.get("kind", ()) and record.get("executable")):
            if record.get("fresh") is not False:
                raise ValueError(f"{name} executable was not freshly compiled")
            if allocation is not None:
                features = record.get("features")
                if not isinstance(features, list) or ("allocation-measurement" in features) != allocation:
                    raise ValueError(f"{name} allocation feature mismatch")
            if Path(info.get("src_path", "")).resolve() != Path(source).resolve():
                raise ValueError(f"{name} artifact source changed")
            executable = Path(record["executable"])
            if executable.is_symlink():
                raise ValueError(f"{name} artifact became a symlink")
            if (canonical or allocation is not None) and (
                not executable.is_relative_to(target)
                or executable.resolve() != executable
            ):
                raise ValueError(f"{name} artifact path was redirected outside its recorded location")
            found.append(executable.resolve())
    if (len(found) != 1 or not found[0].is_relative_to(target.resolve())
            or not found[0].is_file() or found[0].is_symlink()):
        raise ValueError(f"expected one fresh isolated {name} executable")
    return found[0]


def _subject_bench(capture):
    """Find the subject's own target and verify its measured executable before reusing dependencies."""
    targets, staging = Path(capture["targets"]), Path(capture["staging"])
    mode = capture["mode"]
    root = Path(capture["roots"]["subject"])
    anchor = targets.parent.resolve() / mode
    target = anchor / "subject"
    if (mode not in ("candidate-reference", "reference-reference-aa") or staging.name != mode
            or targets.name != mode or targets.resolve() != anchor
            or target.resolve() != target or not target.is_dir() or root != targets / "source-subject"
            or root.resolve() != anchor / "source-subject" or root.is_symlink()):
        raise ValueError("allocation dependency target is not the measured subject's own directory")
    log = staging / "builds/subject.txt"
    if log.resolve() != staging.resolve() / "builds/subject.txt":
        raise ValueError("ordinary subject benchmark build log was redirected")
    ordinary = _artifact(log, target, "composition", "bench",
                         root / "crates/rca-core/benches/composition.rs", allocation=False)
    measured = Path(capture["executables"]["subject"])
    digest = capture["metadata"]["subject_executable_sha256"]
    if measured.is_symlink() or ordinary != measured or evidence._sha256(ordinary) != digest:
        raise ValueError("ordinary subject benchmark differs from its measured executable")
    return target, (ordinary, digest)


def _zero_test(log, name):
    """Require one exact success from the maintained runner or ordinary libtest."""
    text = log.read_text(encoding="utf-8")
    selected = re.findall(r"^test (\S+) \.\.\. (\S+)$", text, re.MULTILINE)
    summaries = [line for line in text.splitlines() if line.startswith("test result:")]
    summary = re.fullmatch(
        r"test result: (\w+)\. (\d+) passed; (\d+) failed"
        r"(?:; (\d+) ignored; (\d+) measured; (\d+) filtered out; finished in [^\r\n]+)?",
        summaries[0],
    ) if len(summaries) == 1 else None
    if (selected != [(name, "ok")] or summary is None
            or summary.groups()[:3] != ("ok", "1", "0")
            or summary.groups()[3:5] not in ((None, None), ("0", "0"))):
        raise ValueError(f"zero-allocation test did not pass exactly: {name}")
    filtered = summary.group(6)
    return {"test": name, "passed": 1, "failed": 0,
            "filtered_out": int(filtered) if filtered is not None else None,
            "stdout_sha256": evidence._sha256(log)}


def _pe_identity(binary):
    """Require an x64 PE executable with no remaining COFF symbol table."""
    data = binary.read_bytes()
    if len(data) < 0x40 or data[:2] != b"MZ":
        raise ValueError("stripped binary is not PE")
    offset = int.from_bytes(data[0x3c:0x40], "little")
    if offset + 24 > len(data) or data[offset:offset + 4] != b"PE\0\0":
        raise ValueError("stripped binary has no PE header")
    header = data[offset + 4:offset + 24]
    machine = int.from_bytes(header[:2], "little")
    symbol_offset = int.from_bytes(header[8:12], "little")
    symbol_count = int.from_bytes(header[12:16], "little")
    optional_size = int.from_bytes(header[16:18], "little")
    characteristics = int.from_bytes(header[18:20], "little")
    if machine != 0x8664 or symbol_offset or symbol_count or not characteristics & 0x0002:
        raise ValueError("stripped binary is not a symbol-free x64 PE executable")
    optional = data[offset + 24:offset + 24 + optional_size]
    if (len(optional) != optional_size or optional_size < 0xa8
            or int.from_bytes(optional[:2], "little") != 0x20b
            or int.from_bytes(optional[0x6c:0x70], "little") < 7
            or int.from_bytes(optional[0xa4:0xa8], "little") != 0):
        raise ValueError("stripped PE retains a debug directory or invalid PE32+ header")
    return len(data)


def strip_pe(binary, label, directory, env, monitor, tools):
    """Retain original and stripped PE bytes independently of build caches."""
    binary = Path(binary)
    if label not in BINARY_NAMES or not binary.is_file() or binary.is_symlink():
        raise ValueError("missing owned PE binary")
    directory = Path(directory)
    retained = directory / "binaries"
    retained.mkdir(exist_ok=True)
    original = retained / f"{label}-original.exe"
    intermediate = retained / f"{label}-llvm-stripped.exe"
    stripped = retained / f"{label}-stripped.exe"
    if any(path.exists() or path.is_symlink() for path in (original, intermediate, stripped)):
        raise ValueError("PE evidence already exists")
    before_bytes = binary.stat().st_size
    before_sha256 = evidence._sha256(binary)
    shutil.copyfile(binary, original)
    if evidence._sha256(original) != before_sha256:
        raise ValueError("copied PE changed before stripping")
    log = directory / f"strip-{label}.txt"
    monitor.run([tools["objcopy"], "--strip-all", str(original), str(intermediate)], log, directory, env)
    removal = windows_strip.finish_strip(intermediate, stripped, directory / f"debug-strip-{label}.txt",
                                         directory, env, monitor, tools)
    size = _pe_identity(stripped)
    if evidence._sha256(binary) != before_sha256 or evidence._sha256(original) != before_sha256:
        raise ValueError("original PE changed during stripping")
    if size > before_bytes:
        raise ValueError("PE grew during stripping")
    row = {"bytes": size, "sha256": evidence._sha256(stripped),
           "before_sha256": before_sha256, "format": "PE-x86_64",
           "strip_log_sha256": evidence._sha256(log),
           "strip_tool_sha256": evidence._sha256(Path(tools["objcopy"])),
           "debug_removal": removal,
           "path": stripped.relative_to(directory).as_posix(),
           "original_path": original.relative_to(directory).as_posix()}
    runner.write_json(directory / f"{label}.json", row)
    return row


def validate_tool_inputs(staging, tools, names=("cargo", "objcopy", "python", "lief_wheel", "lief_init", "lief_native")):
    """Bind these extra Windows tools to the capture's existing input receipt."""
    inputs = json.loads((Path(staging) / "inputs.json").read_text(encoding="utf-8"))
    for name in names:
        path = Path(tools[name])
        recorded = inputs["tools"][name]
        if (recorded != {"path": str(path), "sha256": evidence._sha256(path)}
                or not path.is_file() or path.is_symlink()):
            raise ValueError(f"absolute {name} tool changed")


def _run_build(monitor, command, log, root, env, target):
    """Give each build a new isolated target and retain Cargo's artifact record."""
    if target.exists() or target.is_symlink():
        raise ValueError(f"absolute build target already exists: {target}")
    monitor.run(command, log, root, {**env, "CARGO_TARGET_DIR": str(target)})


def _run_zero_tests(raw, target, root, env, monitor, cargo):
    """Run the two existing zero-allocation cases in their low-debug host."""
    build = raw / "zero-build.jsonl"
    zero_env = {**env, "CARGO_PROFILE_TEST_DEBUG": "0",
                "CARGO_PROFILE_TEST_OPT_LEVEL": "1"}
    _run_build(
        monitor,
        [cargo, "test", "-p", "rca-core", "--test", "composition_zero",
         "--features", "allocation-measurement", "--locked", "-j", "1",
         "--no-run", "--message-format=json"],
        build, root, zero_env, target,
    )
    binary = _artifact(
        build, target, "composition_zero", "test",
        root / "crates/rca-core/tests/composition_qualification/main.rs",
    )
    results = {}
    for label, name in ZERO_TESTS.items():
        log = raw / f"zero-{label}.txt"
        monitor.run(
            [str(binary), name, "--exact", "--nocapture"], log, root, zero_env,
        )
        results[label] = _zero_test(log, name)
    return results


def _run_allocations(raw, target, root, env, monitor, cargo, *, ordinary=None):
    """Run all forty-seven unchanged workload rows, retaining every raw result."""
    build = raw / "allocation-build.jsonl"
    command = [cargo, "bench", "-p", "rca-core", "--bench", "composition",
               "--features", "allocation-measurement", "--locked", "-j", "1",
               "--no-run", "--message-format=json"]
    build_env = {**env, "CARGO_PROFILE_BENCH_DEBUG": "false", "CARGO_PROFILE_BENCH_LTO": "false",
                 "CARGO_PROFILE_BENCH_STRIP": "true"}
    if ordinary is None:
        _run_build(monitor, command, build, root, build_env, target)
    else:
        monitor.run(command, build, root, {**build_env, "CARGO_TARGET_DIR": str(target)})
    binary = _artifact(build, target, "composition", "bench",
                       root / "crates/rca-core/benches/composition.rs", allocation=True if ordinary else None)
    if ordinary:
        measured, digest = ordinary
        if (target.resolve() != target or measured.resolve() != measured or binary == measured
                or evidence._sha256(measured) != digest):
            raise ValueError("allocation build replaced the measured subject benchmark")
    manifest = evidence.validate_allocation_manifest(evidence.DEFAULT_ALLOCATION_MANIFEST)
    lines = []
    for scenario, policy in manifest.items():
        transcript = raw / "allocation" / f"{scenario}.txt"
        monitor.run(
            [str(binary)], transcript, root,
            {**env, "RCA_COMPOSITION_ALLOCATION_SCENARIO": scenario,
             "RCA_COMPOSITION_ALLOCATION_SAMPLES": str(policy["samples"])},
        )
        observed = transcript.read_text(encoding="utf-8").splitlines()
        prefix = (f"scenario={scenario} samples={policy['samples']} "
                  f"logical_operations={policy['logical_operations']} ")
        if len(observed) != 1 or not observed[0].startswith(prefix):
            raise ValueError(f"allocation workload output mismatch: {scenario}")
        lines.extend(observed)
    output = raw / "allocations.txt"
    output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return allocation_observations(output), binary


def _run_binary_builds(raw, targets, root, env, monitor, tools):
    """Build six fresh PE executables in one release target for this subject."""
    cargo = tools["cargo"]
    target = targets / "absolute-windows-binary"
    if root != targets / "source-subject" or root.resolve() != root or not root.is_dir():
        raise ValueError("binary preparation requires the subject's own source and target directory")
    if target.exists() or target.is_symlink():
        raise ValueError(f"absolute build target already exists: {target}")
    target.mkdir()
    owned = target.stat()

    def check_target():
        if target.resolve() != target or not target.is_dir() or not os.path.samestat(owned, target.stat()):
            raise ValueError("binary preparation target was redirected or replaced")

    def build(log, command):
        check_target()
        monitor.run(command, log, root, {**env, "CARGO_TARGET_DIR": str(target)})

    def retain(log, label, name, kind, source):
        check_target()
        binary = _artifact(log, target, name, kind, root / source, canonical=True)
        return strip_pe(binary, label, raw, env, monitor, tools)

    fixture_build = raw / "binary-fixture-build.jsonl"
    build(
        fixture_build,
        [cargo, "build", "--manifest-path", str(root / "benches/compile/Cargo.toml"),
         "--workspace", "--release", "--locked", "-j", "1", "--message-format=json"],
    )
    binaries = {
        name: retain(fixture_build, name, f"rca-compile-{name}", "bin",
                     f"benches/compile/{name}/src/main.rs")
        for name in BINARY_NAMES[:4]
    }
    root_build = raw / "binary-tokio-build.jsonl"
    build(
        root_build,
        [cargo, "build", "-p", "rca-example-composition", "--release",
         "--locked", "-j", "1", "--message-format=json"],
    )
    # Cargo test can relink the example at this same path with dev-dependency features.
    binaries["tokio-application"] = retain(
        root_build, "tokio-application", "rca-example-composition", "bin",
        "examples/composition/src/main.rs",
    )
    test_build = raw / "binary-app-test-build.jsonl"
    build(
        test_build,
        [cargo, "test", "-p", "rca-example-composition", "--test", "app",
         "--release", "--locked", "-j", "1", "--no-run", "--message-format=json"],
    )
    binaries["deterministic-composition-test"] = retain(
        test_build, "deterministic-composition-test", "app", "test",
        "examples/composition/tests/app.rs",
    )
    return binaries


def capture_windows_absolute(capture, protocol, env, monitor, tools):
    """Capture the subject arm only; the caller seals A/A before candidate acceptance."""
    staging = Path(capture["staging"])
    receipt = staging / "sources/subject.json"
    source = runner.validate_staged_source(receipt)
    root = Path(capture["roots"]["subject"])
    if (not evidence.is_windows_protocol(protocol) or Path(source["root"]) != root
            or source["revision"] != capture["subject"]["revision"]):
        raise ValueError("absolute subject source or protocol mismatch")
    receipt_hash = capture["metadata"]["workload_provenance"]["subject"]["receipt_sha256"]
    if evidence._sha256(receipt) != receipt_hash:
        raise ValueError("absolute subject receipt changed")
    if evidence._sha256(root / "Cargo.lock") != capture["subject"]["hashes"]["Cargo.lock"]:
        raise ValueError("absolute subject lock changed")
    validate_tool_inputs(staging, tools)
    evidence.validate_budget_document(runner.BUDGET)
    evidence.validate_allocation_manifest(evidence.DEFAULT_ALLOCATION_MANIFEST)
    raw = staging / "absolute-windows-raw"
    raw.mkdir()
    targets = Path(capture["targets"])
    allocation_target, ordinary = (
        _subject_bench(capture) if protocol["method_version"] == evidence.WINDOWS_V6_METHOD
        else (targets / "absolute-windows-allocation", None)
    )
    rows, allocation_binary = _run_allocations(raw, allocation_target, root, env, monitor,
                                               tools["cargo"], ordinary=ordinary)
    zero = _run_zero_tests(
        raw, targets / "absolute-windows-zero", root, env, monitor, tools["cargo"],
    )
    binaries = _run_binary_builds(raw, targets, root, env, monitor, tools)
    runner.validate_staged_source(receipt)
    validate_tool_inputs(staging, tools)
    if evidence._sha256(receipt) != receipt_hash:
        raise ValueError("absolute subject receipt changed during capture")
    if evidence._sha256(root / "Cargo.lock") != capture["subject"]["hashes"]["Cargo.lock"]:
        raise ValueError("absolute subject lock changed during capture")
    rank_sources = {k: capture["metadata"][k] for k in ("controller_revision", "measured_subject_revision")
                    if k in capture["metadata"]}
    result = {
        "schema": "composition-windows-absolute-raw-v1",
        "subject_revision": source["revision"],
        **rank_sources,
        "source_receipt_sha256": receipt_hash,
        "root_lock_sha256": evidence._sha256(root / "Cargo.lock"),
        "allocation_manifest_sha256": evidence._sha256(evidence.DEFAULT_ALLOCATION_MANIFEST),
        "allocation_binary_sha256": evidence._sha256(allocation_binary),
        "allocations": rows, "zero_tests": zero, "binaries": binaries,
        "selected": selected_allocation_values(rows, {name: True for name in zero}),
        "input_hashes_after": {
            **rank_sources,
            "source_receipt_sha256": evidence._sha256(receipt),
            "root_lock_sha256": evidence._sha256(root / "Cargo.lock"),
            "allocation_manifest_sha256": evidence._sha256(evidence.DEFAULT_ALLOCATION_MANIFEST),
        },
        "binary_execution_qualified": False,
    }
    runner.write_json(raw / "observation.json", result)
    return result


def _first_selection(revision):
    """Never substitute enrolment for a failed lookup or a published reference."""
    selection = runner.native_release_reference.composition_reference(revision)
    if selection["mode"] != "first-release-enrolment":
        raise ValueError("a prior released runtime requires a release comparison")
    if selection["revision"] != revision:
        raise ValueError("first-release revision differs from the requested source")
    return selection


def _first_policy():
    return {path.name: evidence._sha256(path) for path in
            (runner.WINDOWS_PROTOCOL, runner.BUDGET, evidence.DEFAULT_ALLOCATION_MANIFEST)}


def _fixed_report(directory, selection):
    import composition_product_commands as commands
    import composition_timing_inputs as timing

    timing._reject_redirects(directory)
    inputs = timing._json(directory / "inputs.json")
    source = timing._json(directory / "source.json")
    original, root, target = map(PureWindowsPath, (inputs["directory"], source["root"], inputs["allocation_target"]))
    if (not original.is_absolute() or ".." in original.parts or not root.is_absolute() or ".." in root.parts
            or root.name != "source-subject" or target not in (root.parent / "subject",
                                                              root.parent / "absolute-windows-allocation")
            or source["revision"] != selection["revision"] or source["tree"] != selection["tree"]
            or source["effective"]["Cargo.lock"] != selection["lock_sha256"]):
        raise ValueError("fixed allocation evidence differs from its signed subject")
    protocol = evidence.load_protocol(runner.WINDOWS_PROTOCOL)
    tools, host = inputs["tools"], inputs["host"]
    runner.validate_windows_host(host, host["os_version"])
    if host["platform"] != "windows" or host["target"] != "x86_64-pc-windows-msvc":
        raise ValueError("fixed allocation evidence uses the wrong platform")
    host_times = timing._host_events(directory, 0, {"identity": host})
    if any(not PureWindowsPath(tools[name]["path"]).is_absolute()
           or not evidence._HASH.fullmatch(tools[name]["sha256"])
           for name in ("cargo", "rustc", "rustdoc", "compiler_telemetry")):
        raise ValueError("missing fixed allocation tool identity")
    jobs = commands.allocation_commands(directory, "raw", root, tools["cargo"]["path"], target)
    _check_fixed_jobs(directory, protocol, original, jobs, tools, host_times)
    return {"scope": "windows-first-release-fixed-allocations", "revision": selection["revision"],
            "tree": selection["tree"], "policy_sha256": _first_policy(),
            "outer_guard": "requires-separate-operator-receipt",
            "source_sha256": evidence._sha256(directory / "source.json"),
            "inputs_sha256": evidence._sha256(directory / "inputs.json"),
            "telemetry_sha256": runner.source_hashes(directory / "telemetry"),
            "raw_sha256": runner.source_hashes(directory / "raw"),
            **fixed_allocation_results(directory / "raw")}


def _check_fixed_jobs(directory, protocol, original, jobs, tools, host_times):
    import composition_timing_inputs as timing

    events = [json.loads(line) for line in (directory / "telemetry/processes.jsonl").read_text(
        encoding="utf-8").splitlines()]
    if len(events) != len(jobs) * 2:
        raise ValueError("incomplete fixed allocation process journal")
    manifest = evidence.validate_allocation_manifest(evidence.DEFAULT_ALLOCATION_MANIFEST)
    last, previous_stamp = None, host_times[0]
    for spec, start, end in zip(jobs, events[::2], events[1::2], strict=True):
        previous_stamp = timing._stamp(end, timing._stamp(start, previous_stamp))
        timing._terminal_pair(directory, protocol, original, spec, start, end, manifest,
                              telemetry=tools["compiler_telemetry"])
        counters = timing._json((directory / spec[0]).with_suffix(".resources.json"))["direct_process"]
        last = timing._serial_lifetime(counters, last)
    if previous_stamp > host_times[-1]:
        raise ValueError("final host observation precedes allocation process completion")


def replay_first(directory, revision, expected_sha256):
    """Read only the named candidate's sealed allocation evidence, on any replay host."""
    directory = Path(directory).absolute()
    report = directory / "result.json"
    if not isinstance(expected_sha256, str) or evidence._sha256(report) != expected_sha256:
        raise ValueError("fixed allocation result seal does not match")
    selection = _first_selection(revision)
    checked = _fixed_report(directory, selection)
    if json.loads(report.read_bytes()) != checked:
        raise ValueError("fixed allocation report differs from the raw evidence")
    # Reconstruct the original and adapted inputs from Git, not from the
    # captured map of digests. Scratch is deleted after the check.
    with tempfile.TemporaryDirectory() as tmp:
        staged = runner.stage_source(runner.ROOT, selection, Path(tmp) / "source",
                                     evidence.load_protocol(runner.WINDOWS_PROTOCOL))
        captured = json.loads((directory / "source.json").read_bytes())
        if any(captured.get(key) != value for key, value in staged.items() if key != "root"):
            raise ValueError("fixed allocation inputs differ from the signed candidate")
    return checked


def _require_outer_job(api, memory_limit):
    """Refuse to build outside the operator's capped kill-on-close Windows job."""
    import ctypes
    from windows_process import JobExtendedLimits

    if not api.in_job(api.kernel.GetCurrentProcess(), None):
        raise ValueError("fixed allocation capture requires the operator's outer Windows job")
    limits = JobExtendedLimits()
    # A null job handle queries the calling process's job.
    api.checked("QueryInformationJobObject", None, 9, ctypes.byref(limits), ctypes.sizeof(limits), None)
    required = 0x0200 | 0x2000  # JOB_MEMORY and KILL_ON_JOB_CLOSE
    if limits.BasicLimitInformation.LimitFlags & required != required or limits.JobMemoryLimit != memory_limit:
        raise ValueError("outer Windows job lacks the required aggregate limit or kill-on-close")


def capture_first(directory):
    """Run on the enrolled Windows host inside its operator's memory guard."""
    if sys.platform != "win32":
        raise ValueError("fixed allocation capture requires native Windows")
    from windows_process import WindowsProcessApi
    protocol = evidence.load_protocol(runner.WINDOWS_PROTOCOL)
    _require_outer_job(WindowsProcessApi(), protocol["process_memory_limit_bytes"])
    runner.native_release_reference.require_current_selection()
    identity = runner.source_identity(runner.ROOT)
    selection = _first_selection(identity["revision"])
    if selection["tree"] != identity["tree"]:
        raise ValueError("candidate tree differs from the signed source")
    env, tools = runner.tool_environment(include_capture_tool=False)
    if ("CARGO_BUILD_BUILD_DIR" in env
            or "host: x86_64-pc-windows-msvc" not in runner.read([tools["rustc"], "-vV"]).splitlines()):
        raise ValueError("fixed allocation capture needs a clean native MSVC build")
    tools["compiler_telemetry"] = runner.check_windows_compiler_telemetry(protocol)["path"]
    host = runner.windows_host()
    directory = Path(directory).absolute()
    original_policy = _first_policy()
    with runner.machine_lock(Path(tempfile.gettempdir()) / runner.LOCK.name), tempfile.TemporaryDirectory() as tmp:
        directory.mkdir(parents=True)
        if directory.resolve() != directory:
            raise ValueError("fixed allocation capture directory was redirected")
        (directory / "raw").mkdir()
        monitor = runner.WindowsMonitor(directory / "telemetry", protocol, cargo=tools["cargo"],
                                        compiler_telemetry=tools["compiler_telemetry"], complete=True)
        monitor.idle("initial", sustained=True)
        scratch = Path(tmp).resolve()
        root, target = scratch / "source-subject", scratch / "absolute-windows-allocation"
        receipt = directory / "source.json"
        runner.write_json(receipt, runner.stage_source(runner.ROOT, identity, root, protocol))
        runner.validate_staged_source(receipt)
        records = {key: {"path": path, "sha256": evidence._sha256(Path(path))} for key, path in tools.items()}
        runner.write_json(directory / "inputs.json", {"directory": str(directory), "allocation_target": str(target),
                                                      "host": host["identity"], "tools": records})
        _run_allocations(directory / "raw", target, root, env, monitor, tools["cargo"])
        _run_zero_tests(directory / "raw", scratch / "absolute-windows-zero", root, env, monitor, tools["cargo"])
        runner.check_host_unchanged(host, monitor)
        runner.validate_staged_source(receipt)
        if (original_policy != _first_policy() or runner.source_identity(runner.ROOT) != identity
                or any(evidence._sha256(Path(row["path"])) != row["sha256"] for row in records.values())):
            raise ValueError("candidate, tools, or fixed allocation policy changed during capture")
        report = _fixed_report(directory, selection)
        runner.write_json(directory / "result.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description="Check the first Windows release against fixed allocation budgets.")
    operation = parser.add_subparsers(dest="operation", required=True)
    operation.add_parser("capture").add_argument("directory", type=Path)
    replay = operation.add_parser("replay")
    replay.add_argument("directory", type=Path)
    replay.add_argument("--revision", required=True)
    replay.add_argument("--sha256", required=True)
    replay.add_argument("--reuse-for", metavar="MERGED_COMMIT",
                        help="bind a passing allocation replay to a tree-identical merge")
    replay.add_argument("--replay-release", metavar="TAG",
                        help="replay a signed, published first release at its exact revision")
    args = parser.parse_args()
    try:
        reuse = {}
        if args.operation == "capture":
            verdict = capture_first(args.directory)
        elif args.reuse_for is not None:
            verdict, reuse = runner.replay_merge_allocations(
                args.revision, args.reuse_for, args.replay_release, args.directory / "source.json", runner.WINDOWS_PROTOCOL,
                lambda: replay_first(args.directory, args.revision, args.sha256))
        elif args.replay_release:
            with runner.native_release_reference.historical_composition_reference(args.replay_release, args.revision):
                verdict = replay_first(args.directory, args.revision, args.sha256)
        else:
            verdict = replay_first(args.directory, args.revision, args.sha256)
        print(json.dumps({"scope": verdict["scope"], "passed": verdict["passed"],
                          "outer_guard": verdict["outer_guard"],
                          "sha256": evidence._sha256(args.directory / "result.json"), **reuse}))
        return 0 if verdict["passed"] else 1
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(f"Windows fixed allocation check: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
