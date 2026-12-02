"""Check support-capture evidence without running Windows workloads."""

import ctypes
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from scripts.tests.test_windows_strip import image, native_transform, tool_fixture


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
SCRIPT = SCRIPTS / "capture_windows_support.py"


class WindowsSupportTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(SCRIPT.is_file(), "Windows support capture is not implemented")
        spec = importlib.util.spec_from_file_location("windows_support", SCRIPT)
        self.capture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.capture)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()

    def write_json(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value))
        return path

    def test_prepared_runtime_needs_the_matching_fresh_sibling_and_sealed_bytes(self):
        source = self.root.resolve() / "candidate-deterministic"
        target = self.root.resolve() / "target-candidate-deterministic" / "release"
        target.mkdir(parents=True)
        binary, sibling = target / "runtime.exe", target / "qualification.exe"
        binary.write_bytes(b"runtime")
        sibling.write_bytes(b"paired workload")
        cargo = self.root / "cargo.exe"
        package = source / "crates/rca-tokio"

        def row(name, path):
            return {"reason": "compiler-artifact", "package_id": "path+" + package.as_uri() + "#0.1.0",
                    "target": {"name": name, "kind": ["bench"], "crate_types": ["bin"],
                               "src_path": str(package / "benches" / f"{name}.rs")},
                    "manifest_path": str(package / "Cargo.toml"), "fresh": False, "profile": {"test": True},
                    "features": [], "executable": str(path), "filenames": [str(path)]}

        normal, runtime = row("qualification", sibling), row("runtime", binary)
        log = self.root.resolve() / "combined.jsonl"
        cmd = {"binary_role": "candidate_deterministic_normal", "cargo_artifact": normal, "transcript": str(log),
               "runtime_support": self.capture.file_record(binary),
               "command": [str(cargo), "bench", "--locked", "--offline", "-j1", "-p", "rca-tokio",
                           "--bench", "qualification", "--bench", "runtime", "--no-run", "--message-format=json"]}

        def verify(rows, *, whitespace=False):
            log.write_text("\n".join(("  " if whitespace and i == 0 else "") + json.dumps(row)
                                     for i, row in enumerate([*rows, {"reason": "build-finished", "success": True}])))
            cmd["transcript_sha256"] = self.capture.file_record(log)["sha256"]
            return self.capture.prepared_runtime({"commands": [cmd]}, source, cargo)

        self.assertEqual(verify([normal, runtime]), self.capture.file_record(binary))
        cmd["runtime_support"]["path"] = str(target) + "//runtime.exe"
        self.assertEqual(verify([normal, runtime]), self.capture.file_record(binary))
        for change in ({"fresh": True}, {"executable": str(sibling)}, {"features": ["qualification-dhat"]},
                       {"package_id": "registry+other"}, {"profile": {"opt_level": "0"}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify([normal, {**runtime, **change}])
        for rows in ([normal], [runtime, runtime], [runtime, normal, runtime]):
            with self.assertRaises(ValueError):
                verify(rows)
        warm_library = {**normal, "fresh": True, "target": {"kind": ["lib"]}}
        for package_id in (normal["package_id"], "registry+crates.io#syn@2"):
            with self.assertRaisesRegex(ValueError, "reused a compiler unit"):
                verify([{**warm_library, "package_id": package_id}, normal, runtime], whitespace=True)
        binary.write_bytes(b"not the built image")
        with self.assertRaises(ValueError):
            verify([normal, runtime])

    def test_prepared_runtime_rejects_unpinned_support_before_building(self):
        args = self.inputs()
        args.use_prepared_runtime = True
        monitor, commands = self.capture_fixture(args)
        with self.assertRaisesRegex(ValueError, "pinned Git-verified"):
            self.run_capture_fixture(args, monitor)
        self.assertEqual(commands, [])

    def test_prepared_runtime_skips_only_its_build_and_runs_all_rows(self):
        args = self.inputs()
        args.use_prepared_runtime = True
        args.source_build_sha256 = self.capture.file_record(args.metadata)["sha256"]
        metadata, manifest, tools = self.validate(args)
        metadata["git_source_verification"] = {}
        binary = self.root / "prepared-runtime.exe"
        binary.write_bytes(b"compiled alongside qualification")
        monitor, commands = self.capture_fixture(args)
        run = monitor.run.side_effect

        def run_with_runtime_rows(command, destination, source, env):
            run(command, destination, source, env)
            if command[0] == str(binary):
                destination.write_text("suite  fastest │ slowest │ median │ mean │ samples │ iters\n" + "".join(
                    f"├─ {name}  1 ns │ 3 ns │ 2 ns │ 2 ns │ 50 │ 50\n" for name in self.capture.RUNTIME_ROWS))

        monitor.run.side_effect = run_with_runtime_rows
        with patch.object(self.capture, "validate_inputs", return_value=(metadata, manifest, tools)), \
                patch.object(self.capture, "prepared_runtime", return_value=self.capture.file_record(binary)):
            result = self.run_capture_fixture(args, monitor)
        self.assertEqual([c[c.index("--bench") + 1] for c, _ in commands if c[1] == "bench"],
                         ["effects", "observation", "store_actor", "deterministic"])
        self.assertIn([str(binary), "--bench", "--color", "never", "--sample-count", "50", "--max-time", "0.5"],
                      [c for c, _ in commands])
        self.assertEqual(len(result["divan"]["runtime"]["rows"]), 18)
        self.assertEqual(result["divan"]["runtime"]["prepared_by"], "candidate_deterministic_normal")

    def inputs(self, *members):
        self.telemetry = self.root / "VS/tools/VCTIP.EXE"
        self.telemetry.parent.mkdir(parents=True)
        self.telemetry.write_bytes(b"fixture telemetry")
        self.telemetry.with_name("link.exe").write_bytes(b"fixture linker")
        self.protocol_pin = {"path_suffix": r"tools\VCTIP.EXE",
                             "sha256": hashlib.sha256(b"fixture telemetry").hexdigest()}
        self.enterContext(patch.object(self.capture.runner.evidence, "load_protocol",
                                      return_value={"compiler_telemetry": self.protocol_pin}))
        # Fixture executables have test-host absolute paths, even on a non-Windows host.
        self.enterContext(patch.object(self.capture.ntpath, "isabs", self.capture.os.path.isabs))
        source = self.root / "source"
        source.mkdir()
        for name in ("Cargo.toml", "Cargo.lock", "crates/rca-tokio/benches/qualification.rs",
                     "crates/rca-tokio/benches/qualification/shutdown.rs", "benches/performance/scenarios.txt",
                     *(f"dependencies/{member}/Cargo.toml" for member in members)):
            path = source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(name)
        manifest = self.capture.runner.source_hashes(source)
        manifest_path = self.write_json("manifest.json", manifest)
        binaries = {}
        for name in ("candidate_normal", "candidate_allocation", "reference_normal", "reference_allocation"):
            path = self.root / f"{name}.exe"
            path.write_text(name)
            binaries[name] = self.capture.file_record(path)
        tools = {}
        for name in ("cargo", "rustc", "rustdoc", "objcopy", "compiler_telemetry"):
            path = self.telemetry if name == "compiler_telemetry" else self.root / f"{name}.exe"
            if name != "compiler_telemetry":
                path.write_text(name)
            tools[name] = self.capture.file_record(path)
        metadata = {
            "candidate": {"revision": "a" * 40, "tree": "b" * 40,
                          "lock_sha256": manifest["Cargo.lock"], "manifest_sha256": manifest["Cargo.toml"],
                          "original_harness_sha256": "c" * 64},
            "reference": {"revision": "d" * 40, "tree": "e" * 40, "lock_sha256": "f" * 64,
                          "manifest_sha256": "1" * 64, "original_harness_sha256": "2" * 64},
            "harness_sha256": manifest["crates/rca-tokio/benches/qualification.rs"],
            "harness_module_sha256": manifest["crates/rca-tokio/benches/qualification/shutdown.rs"],
            "scenario_manifest_sha256": manifest["benches/performance/scenarios.txt"],
            "candidate_source_manifest_sha256": self.capture.file_record(manifest_path)["sha256"],
            "toolchain": {"rustc": "rustc 1.100.1 (20ddd0171 2026-11-25)", "cargo": "cargo 1.100.1 (3acc79c0c 2026-11-05)",
                          "target": "x86_64-pc-windows-msvc", "rustc_commit": "20ddd01716a87c0fcf06ae4752d85a4abc15bcdf"},
            "binaries": binaries, "build_exit_code": 0, "profile_environment": {},
            "input_hashes": {record["path"]: record["sha256"] for record in tools.values()},
            "post_build_source_verification": {"candidate": {"files": len(manifest), "exact_manifest_match": True}},
        }
        return SimpleNamespace(source=source, source_manifest=manifest_path,
                               metadata=self.write_json("metadata.json", metadata),
                               tools=self.write_json("tools.json", tools),
                               candidate_normal=Path(binaries["candidate_normal"]["path"]),
                               candidate_allocation=Path(binaries["candidate_allocation"]["path"]),
                               candidate_revision="a" * 40, output=self.root / "capture")

    def validate(self, args):
        with patch.dict(self.capture.os.environ, VSINSTALLDIR=str(self.root / "VS")), \
                patch.object(self.capture.runner.shutil, "which", return_value=str(self.telemetry.with_name("link.exe"))):
            return self.capture.validate_inputs(args.source, args.source_manifest, args.metadata, args.tools,
                                                args.candidate_normal, args.candidate_allocation,
                                                args.candidate_revision, **({"source_build_sha256": args.pin}
                                                                          if hasattr(args, "pin") else {}))

    def split_inputs(self):
        from scripts.tests import test_windows_performance as fixtures

        args = self.inputs()
        cohort = fixtures.WindowsPerformanceTests()
        cohort.root = self.root / "cohort"
        cohort.root.mkdir()
        cohort.runner = self.capture.provider_module
        binaries, receipt = cohort.capture_inputs(split_candidate=True)
        meta = json.loads(receipt.read_bytes())
        roster = (SCRIPTS.parent / "benches/performance/scenarios.txt").read_bytes()
        for role in ("candidate", "reference"):
            for config in ("", "deterministic_"):
                record = meta["binaries"][f"{role}_{config}normal"]
                stage = Path(record["source_root"])
                path = stage / "benches/performance/scenarios.txt"
                path.parent.mkdir(parents=True)
                path.write_bytes(roster)
                inventory = Path(record["source_manifest"])
                inventory.write_text(json.dumps(self.capture.runner.source_hashes(stage)))
                digest = self.capture.file_record(inventory)["sha256"]
                for mode in ("normal", "allocation"):
                    meta["binaries"][f"{role}_{config}{mode}"]["source_manifest_sha256"] = digest
                if config:
                    meta[f"{role}_source_manifest_sha256"] = digest
        original = meta["binaries"]["candidate_deterministic_normal"]
        tools = json.loads(args.tools.read_bytes())
        builder = self.write_json("native-build.json", {"complete": True, "measurement_toolchain": "1.100.1",
            "source_roles": {"candidate": {"original_root": original["source_root"],
                                           "original_files": json.loads(Path(original["source_manifest"]).read_bytes())}},
            "tools": {key+".exe": tools[key] for key in ("cargo","rustc","rustdoc")}})
        meta["candidate"]["original_harness_sha256"] = meta["harness_sha256"]
        meta.update(build_exit_code=0, profile_environment={},
                    input_hashes={str(builder): self.capture.file_record(builder)["sha256"]},
                    git_source_verification={r: meta[r] for r in ("candidate", "reference")})
        receipt.write_text(json.dumps(meta))
        workspace = meta["binaries"]["candidate_deterministic_normal"]
        args.metadata = receipt
        args.source = Path(workspace["source_root"])
        args.source_manifest = Path(workspace["source_manifest"])
        args.candidate_normal, args.candidate_allocation = binaries["candidate_normal"], binaries["candidate_allocation"]
        args.pin = self.capture.file_record(receipt)["sha256"]
        return args

    def test_legacy_receipt_cannot_qualify_an_extracted_library(self):
        args = self.inputs()
        self.validate(args)
        path = args.source / "crates/rca-sharing/Cargo.toml"
        path.parent.mkdir(parents=True)
        path.write_text('[package]\nname = "rca-sharing"\n')
        manifest = self.capture.runner.source_hashes(args.source)
        args.source_manifest.write_text(json.dumps(manifest))
        metadata = json.loads(args.metadata.read_bytes())
        metadata["candidate_source_manifest_sha256"] = self.capture.file_record(args.source_manifest)["sha256"]
        metadata["post_build_source_verification"]["candidate"]["files"] = len(manifest)
        args.metadata.write_text(json.dumps(metadata))
        with self.assertRaisesRegex(ValueError, "pinned split-build receipt"):
            self.validate(args)

    def test_split_receipt_binds_both_native_binaries_and_the_original_workspace(self):
        args = self.split_inputs()
        self.validate(args)
        original = args.pin
        for pin in (None, "0" * 64):
            args.pin = pin
            with self.subTest(pin=pin), self.assertRaises(ValueError):
                self.validate(args)
        args.pin = original
        record = json.loads(args.metadata.read_bytes())
        Path(record["binaries"]["candidate_normal"]["source_manifest"]).write_text("{}")
        with self.assertRaises(ValueError):
            self.validate(args)

    def test_split_receipt_rejects_a_different_install_of_the_same_telemetry_bytes(self):
        args = self.split_inputs()
        other = self.root / "VCTIP.EXE"
        other.write_bytes(self.telemetry.read_bytes())
        tools = json.loads(args.tools.read_bytes())
        tools["compiler_telemetry"] = self.capture.file_record(other)
        args.tools.write_text(json.dumps(tools))
        with self.assertRaisesRegex(ValueError, "compiler_telemetry differs"):
            self.validate(args)

    def test_support_compile_resolves_protocol_pin_before_native_execution(self):
        args = self.inputs()
        native_failure = RuntimeError("simulated native failure")
        with patch.dict(self.capture.os.environ, {"VSINSTALLDIR": str(self.root / "VS")}, clear=True), \
                patch.object(self.capture.runner.shutil, "which", return_value=str(self.telemetry.with_name("link.exe"))) as linker, \
                patch.object(self.capture.windows_strip, "preflight", return_value=tool_fixture(self.root)), \
                patch.object(self.capture.runner, "windows_host", return_value={}), \
                patch.object(self.capture.provider_module, "WindowsCounters"), \
                patch("windows_process.run_process", side_effect=native_failure) as execute:
            with self.assertRaisesRegex(RuntimeError, "simulated native failure"):
                self.capture.capture(args)
            self.assertEqual(execute.call_args.kwargs["compiler_telemetry_path"], str(self.telemetry))
            start, finish = map(json.loads, (args.output / "processes.jsonl").read_text().splitlines())
            self.assertEqual(start["compiler_telemetry"], self.protocol_pin)
            self.assertEqual(finish["error"], str(native_failure))

            # A relocated but byte-identical installation cannot replace the descriptor's path.
            other = self.root / "other/tools/VCTIP.EXE"
            other.parent.mkdir(parents=True)
            other.write_bytes(self.telemetry.read_bytes())
            other.with_name("link.exe").write_bytes(b"fixture linker")
            linker.return_value = str(other.with_name("link.exe"))
            args.output = self.root / "relocated-capture"
            execute.reset_mock()
            with patch.dict(self.capture.os.environ, VSINSTALLDIR=str(self.root / "other")), \
                    self.assertRaisesRegex(ValueError, "differs from the enrolled path"):
                self.capture.capture(args)
            execute.assert_not_called()

    def test_split_receipt_cannot_replace_git_proof_with_legacy_success(self):
        args = self.split_inputs()
        metadata = json.loads(args.metadata.read_bytes())
        metadata["git_source_verification"]["candidate"]["tree"] = "9" * 40
        metadata["post_build_source_verification"] = {
            "candidate": {"files": len(json.loads(args.source_manifest.read_bytes())), "exact_manifest_match": True}}
        args.metadata.write_text(json.dumps(metadata))
        args.pin = self.capture.file_record(args.metadata)["sha256"]
        with self.assertRaises(ValueError):
            self.validate(args)

    def test_split_build_rejects_missing_original_inventory_and_swapped_compiler(self):
        args = self.split_inputs()
        descriptor = json.loads(args.tools.read_bytes())
        descriptor["cargo"], descriptor["rustc"] = descriptor["rustc"], descriptor["cargo"]
        original_tools = args.tools.read_bytes()
        args.tools.write_text(json.dumps(descriptor))
        with self.assertRaisesRegex(ValueError, "cargo"):
            self.validate(args)
        args.tools.write_bytes(original_tools)

        metadata = json.loads(args.metadata.read_bytes())
        path, = map(Path, metadata["input_hashes"])
        build = json.loads(path.read_bytes())
        build["source_roles"]["candidate"]["original_files"].pop("crates/rca-core/src/lib.rs")
        path.write_text(json.dumps(build))
        with self.assertRaisesRegex(ValueError, "hash"):
            self.validate(args)
        metadata["input_hashes"][str(path)] = self.capture.file_record(path)["sha256"]
        args.metadata.write_text(json.dumps(metadata))
        args.pin = self.capture.file_record(args.metadata)["sha256"]
        with self.assertRaisesRegex(ValueError, "inventory"):
            self.validate(args)

    def test_inputs_require_successful_build_exact_candidate_manifest_and_binaries(self):
        args = self.inputs()
        self.validate(args)
        original = args.metadata.read_text()
        for key, value in (("build_exit_code", 1), ("profile_environment", {"CARGO_PROFILE_RELEASE_LTO": "true"}),
                           ("post_build_source_verification", {}), ("candidate_source_manifest_sha256", "0" * 64)):
            metadata = json.loads(original)
            metadata[key] = value
            args.metadata.write_text(json.dumps(metadata))
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.validate(args)
        args.metadata.write_text(original)
        args.candidate_revision = "0" * 40
        with self.assertRaises(ValueError):
            self.validate(args)
        args.candidate_revision = "a" * 40
        args.candidate_normal.write_text("changed executable")
        with self.assertRaises(ValueError):
            self.validate(args)

    def test_support_needs_candidate_binaries_not_the_runtime_cohort(self):
        args = self.inputs()
        metadata = json.loads(args.metadata.read_text())
        for name in ("reference_normal", "reference_allocation"):
            del metadata["binaries"][name]
        args.metadata.write_text(json.dumps(metadata))
        self.validate(args)
        metadata["binaries"]["candidate_normal"]["sha256"] = "0" * 64
        args.metadata.write_text(json.dumps(metadata))
        with self.assertRaisesRegex(ValueError, "candidate_normal differs"):
            self.validate(args)
        metadata["binaries"]["candidate_normal"]["sha256"] = self.capture.file_record(args.candidate_normal)["sha256"]
        metadata["toolchain"]["rustc"] = "rustc 1.98.0 (pinned)"
        args.metadata.write_text(json.dumps(metadata))
        with self.assertRaisesRegex(ValueError, "pinned Rust 1.100.1"):
            self.validate(args)

    def test_changed_tool_is_not_accepted_from_a_rewritten_descriptor(self):
        args = self.inputs()
        tools = json.loads(args.tools.read_text())
        cargo = Path(tools["cargo"]["path"])
        cargo.write_text("different compiler")
        tools["cargo"] = self.capture.file_record(cargo)
        args.tools.write_text(json.dumps(tools))
        with self.assertRaisesRegex(ValueError, "pinned source-build tool"):
            self.validate(args)

    def test_source_manifest_rejects_changed_extra_and_linked_inputs(self):
        source = self.root / "source"
        source.mkdir()
        item = source / "Cargo.toml"
        item.write_bytes(b"workspace")
        manifest = {"Cargo.toml": hashlib.sha256(b"workspace").hexdigest()}
        self.capture.verify_source(source, manifest)
        item.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "source"):
            self.capture.verify_source(source, manifest)
        item.write_bytes(b"workspace")
        extra = source / "extra"
        extra.write_text("untracked")
        with self.assertRaisesRegex(ValueError, "source"):
            self.capture.verify_source(source, manifest)
        extra.unlink()
        extra.symlink_to(item)
        with self.assertRaisesRegex(ValueError, "link"):
            self.capture.verify_source(source, manifest)

    def test_environment_rejects_profile_flags_and_allocator_contamination(self):
        tools = {name: {"path": f"C:\\tools\\{name}.exe"} for name in ("cargo", "rustc", "rustdoc")}
        for key in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_PROFILE_RELEASE_OPT_LEVEL",
                    "RUSTC_WRAPPER", "RCA_QUALIFY_ALLOCATIONS", "RCA_DHAT_FILE", "DIVAN_SAMPLE_COUNT",
                    "CARGO_BUILD_RUSTFLAGS", "CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS",
                    "CARGO_BUILD_RUSTC_WRAPPER", "RUSTC_BOOTSTRAP", "LLVM_PROFILE_FILE"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.capture.build_environment({key: "changed"}, tools, self.root)
        env = self.capture.build_environment({"PATH": "tools", "cargo_build_build_dir": "foreign-warm-directory"}, tools, self.root)
        self.assertEqual(env["CARGO_BUILD_JOBS"], "1")
        self.assertEqual(env["RUSTC_WRAPPER"], "")
        self.assertEqual(env["RUSTC"], "C:\\tools\\rustc.exe")
        self.assertEqual(env["RUSTUP_TOOLCHAIN"], "1.100.1")
        self.assertTrue(env["PATH"].endswith("tools"))
        self.assertEqual(env["CARGO_TARGET_DIR"], str(self.root))
        self.assertEqual(env.get("CARGO_BUILD_BUILD_DIR"), str(self.root))
        self.assertNotIn("cargo_build_build_dir", env)

    def pe_image(self, *, symbols=0, debug_size=0):
        data = bytearray(512)
        data[:2] = b"MZ"
        struct.pack_into("<I", data, 0x3C, 64)
        data[64:68] = b"PE\0\0"
        struct.pack_into("<HHIIIHH", data, 68, 0x8664, 0, 0, 128 if symbols else 0,
                         symbols, 240, 0)
        struct.pack_into("<H", data, 88, 0x20B)
        struct.pack_into("<I", data, 88 + 108, 16)
        struct.pack_into("<II", data, 88 + 112 + 6 * 8, 256 if debug_size else 0, debug_size)
        return data

    def test_stripped_size_requires_pe_without_symbol_or_debug_tables(self):
        path = self.root / "probe.exe"
        path.write_bytes(self.pe_image())
        self.assertEqual(self.capture.stripped_pe_size(path), 512)
        for data in (self.pe_image(symbols=1), self.pe_image(debug_size=28), b"not a PE"):
            path.write_bytes(data)
            with self.assertRaises(ValueError):
                self.capture.stripped_pe_size(path)

    def test_live_memory_uses_current_working_set_never_peak(self):
        memory_type = self.capture.provider_module.ProcessMemoryCounters
        memory_reader = ctypes.CFUNCTYPE(ctypes.c_int32, ctypes.c_void_p,
                                        ctypes.POINTER(memory_type), ctypes.c_uint32)
        calls = []

        def read_memory(handle, pointer, size):
            memory = pointer.contents
            calls.append((handle, size, memory.cb))
            memory.WorkingSetSize = 4096
            memory.PeakWorkingSetSize = 65536
            return 1

        provider = SimpleNamespace(psapi=SimpleNamespace(GetProcessMemoryInfo=memory_reader(read_memory)))
        self.assertEqual(self.capture.live_working_set(provider, 7), 4096)
        self.assertEqual(calls, [(7, ctypes.sizeof(memory_type), ctypes.sizeof(memory_type))])

        def peak_only(handle, pointer, size):
            memory = pointer.contents
            memory.PeakWorkingSetSize = 65536
            return 1

        provider.psapi.GetProcessMemoryInfo = memory_reader(peak_only)
        with self.assertRaisesRegex(ValueError, "live working set"):
            self.capture.live_working_set(provider, 7)
        provider.psapi.GetProcessMemoryInfo = memory_reader(lambda *args: 0)
        with self.assertRaises(OSError):
            self.capture.live_working_set(provider, 7)

    def idle_fixture(self, *, ready=True, early_exit=False):
        api = Mock()
        api.create_job.return_value = 10
        api.create_process.return_value = SimpleNamespace(process=20, thread=30)
        api.active_processes.return_value = 0
        stopped = [False]
        clock = [0.0]
        destination = self.root / "idle.txt"
        events = []

        def resume(thread):
            events.append("resume")
            if ready:
                with destination.open("a") as stream:
                    stream.write("READY\n")

        def stop(job):
            events.append("stop")
            stopped[0] = True

        def sleep(seconds):
            clock[0] += seconds

        api.resume.side_effect = resume
        api.assign.side_effect = lambda *args: events.append("assign")
        api.terminate_job.side_effect = stop
        api.wait.side_effect = lambda *args: stopped[0] or early_exit
        api.close.side_effect = lambda handle: events.append(f"close-{handle}")
        return api, destination, events, lambda: clock[0], sleep

    def test_idle_samples_live_then_stops_owned_job_and_closes_handles(self):
        api, destination, events, clock, sleep = self.idle_fixture()
        with patch.object(self.capture, "live_working_set", side_effect=lambda *args: events.append("sample") or 4096):
            result = self.capture.capture_idle(Path(r"C:\bin\candidate.exe"), destination, Path(r"C:\source"),
                                               {}, Mock(), api=api, clock=clock, sleep=sleep)
        self.assertEqual(events, ["assign", "resume", "sample", "stop", "close-30", "close-20", "close-10"])
        self.assertEqual(result["WorkingSetSize"], 4096)
        self.assertEqual(result["readiness"], "READY")
        self.assertFalse(result["descendants_exited_naturally"])
        self.assertTrue(result["descendants_exited"])
        self.assertEqual(result["stop_cause"], "intentional-owned-job-stop-after-live-sample")

    def test_idle_missing_readiness_and_early_exit_fail_after_owned_cleanup(self):
        for ready, early_exit, exception in ((False, False, TimeoutError), (True, True, ValueError)):
            with self.subTest(ready=ready, early_exit=early_exit):
                api, destination, events, clock, sleep = self.idle_fixture(ready=ready, early_exit=early_exit)
                with patch.object(self.capture, "live_working_set") as sample, self.assertRaises(exception) as failure:
                    self.capture.capture_idle(Path(r"C:\bin\candidate.exe"), destination, Path(r"C:\source"),
                                              {}, Mock(), api=api, clock=clock, sleep=sleep)
                sample.assert_not_called()
                self.assertEqual(events[-4:], ["stop", "close-30", "close-20", "close-10"])
                self.assertTrue(failure.exception.windows_process_receipt["descendants_exited"])
                self.assertFalse(failure.exception.windows_process_receipt["descendants_exited_naturally"])
                destination.unlink()

    def test_artifact_requires_one_matching_executable_inside_owned_target(self):
        target = self.root / "target"
        target.mkdir()
        executable = target / "effects.exe"
        executable.write_bytes(b"executable")
        item = {"reason": "compiler-artifact", "target": {"name": "effects", "kind": ["bench"]},
                "executable": str(executable)}
        output = self.root / "build.jsonl"
        output.write_text(json.dumps(item) + "\n")
        self.assertEqual(self.capture.bench_artifact(output, "effects", target), executable)
        for text in ("", json.dumps(item) + "\n" + json.dumps(item),
                     json.dumps({**item, "executable": str(self.root / "outside.exe")})):
            output.write_text(text)
            with self.assertRaises(ValueError):
                self.capture.bench_artifact(output, "effects", target)

    def capture_fixture(self, args, *, mutate_receipt=False, stripped=True, warm_dependency=False):
        monitor = Mock()
        commands = []
        self.strip_tools = tool_fixture(self.root)

        def run(command, destination, source, env):
            commands.append((command, dict(env)))
            destination.write_text("completed\n")
            destination.with_suffix(".resources.json").write_text(json.dumps({"real_seconds": 1}))
            if command[1] == "build" and "--workspace" in command:
                rows = []
                for package, fresh in (("path+file:///src#rca-core@0.1.0", False),
                                       ("registry+crates.io#syn@2.0.0", warm_dependency)):
                    rows.append({"reason": "compiler-artifact", "package_id": package, "fresh": fresh})
                rows.append({"reason": "build-finished", "success": True})
                destination.write_text("\n".join(map(json.dumps, rows)))
            elif command[1] == "build" and "rca-size-probe" in command:
                executable = Path(env["CARGO_TARGET_DIR"]) / "release/rca-size-probe.exe"
                executable.parent.mkdir(parents=True)
                executable.write_bytes(self.pe_image(debug_size=28))
            elif command[1] == "--strip-all":
                Path(command[-1]).write_bytes(image())
            elif command[1] == "-I":
                native_transform(command, destination, self.strip_tools, leave_debug=not stripped)
            elif command[1] == "bench":
                name = command[command.index("--bench") + 1]
                executable = Path(env["CARGO_TARGET_DIR"]) / f"{name}.exe"
                executable.parent.mkdir(parents=True, exist_ok=True)
                executable.write_text(name)
                destination.write_text(json.dumps({"reason": "compiler-artifact",
                    "target": {"name": name, "kind": ["bench"]}, "executable": str(executable)}) + "\n")
            elif command[1] == "--bench":
                destination.write_text("suite  fastest │ slowest │ median │ mean │ samples │ iters\n"
                                       "╰─ work  1 ns │ 3 ns │ 2 ns │ 2 ns │ 50 │ 50\n")
            elif command[1] == "effect/async":
                destination.write_text(json.dumps({"scenario": "effect/async", "samples": 10000,
                    "operations": 10000, "throughput_per_second": 42, "latency_ns": {"p50": 1, "p95": 2, "p99": 3},
                    "allocations": 10000, "allocated_bytes": 640000, "peak_bytes": 64, "task_wakes": 10000}) + "\n")
                Path(env["RCA_DHAT_FILE"]).write_text(json.dumps({"dhatFileVersion": 2, "pps": [{"tb": 640000}]}))
                if mutate_receipt:
                    metadata = json.loads(args.metadata.read_text())
                    metadata["candidate"]["tree"] = "9" * 40
                    args.metadata.write_text(json.dumps(metadata))

        monitor.run.side_effect = run
        return monitor, commands

    def run_capture_fixture(self, args, monitor):
        with patch.dict(self.capture.os.environ, {}, clear=True), \
                patch.object(self.capture.windows_strip, "preflight", return_value=self.strip_tools), \
                patch.object(self.capture.runner, "windows_host", return_value={"identity": {"platform": "windows"}}), \
                patch.object(self.capture.runner, "check_host_unchanged"), \
                patch.object(self.capture.runner, "WindowsMonitor", return_value=monitor) as factory, \
                patch.object(self.capture.provider_module, "WindowsCounters") as counters, \
                patch.object(self.capture, "capture_idle", return_value={"WorkingSetSize": 4096}):
            result = self.capture.capture(args)
            self.assertTrue(factory.call_args.kwargs["complete"])
            self.assertIs(factory.call_args.kwargs["provider"], counters.return_value)
            return result

    def test_full_support_workload_preserves_commands_and_missing_profiles_stay_incomplete(self):
        args = self.inputs()
        monitor, commands = self.capture_fixture(args)
        result = self.run_capture_fixture(args, monitor)
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(len(result["remaining"]), 1)
        self.assertTrue(result["non_profile_support_captured"])
        self.assertEqual(result["cpu_profiles"]["status"], "pending")
        self.assertEqual(result["cpu_profiles"]["required_commands"], [
            [str(args.candidate_normal), "external_commit/multi/4_producers/saturated", "100000"],
            [str(args.candidate_normal), "external_commit/multi/8_producers/saturated", "100000"]])
        self.assertIsNone(result["instructions_retired"])
        self.assertEqual(commands[0][0][1:], ["build", "--locked", "--workspace", "--all-features",
                                             "--features", "critical-section/std", "--release", "--message-format=json"])
        self.assertEqual(result["clean_compile"]["compiled_units"], {"registry": 1, "path": 1})
        for command, env in commands:
            if command[1] in ("build", "bench"):
                self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], env["CARGO_TARGET_DIR"])
        self.assertEqual([command[command.index("--bench") + 1] for command, _ in commands if command[1] == "bench"],
                         ["effects", "observation", "store_actor", "deterministic", "runtime"])
        runtime = [command[1:] for command, _ in commands if command[1] == "--bench"]
        self.assertEqual(runtime, [["--bench", "--color", "never", "--sample-count", "50", "--max-time", "0.5"]] * 5)
        self.assertEqual(commands[-1][0][1:], ["effect/async", "10000"])
        self.assertEqual(commands[-1][1]["RCA_QUALIFY_ALLOCATIONS"], "1")
        self.assertEqual(result["stripped_binaries"]["qualification"]["stripped_size_bytes"], 2048)
        removal = result["stripped_binaries"]["qualification"]["debug_removal"]
        self.assertEqual(Path(removal["intermediate"]["path"]).read_bytes(), image())
        self.assertEqual(removal["verification"]["padding_changed_bytes"], 32)
        self.assertTrue((args.output / "support.json").is_file())

    def test_clean_support_compile_rejects_reused_registry_dependency(self):
        args = self.inputs()
        monitor, _ = self.capture_fixture(args, warm_dependency=True)
        with self.assertRaisesRegex(ValueError, "reused"):
            self.run_capture_fixture(args, monitor)
        self.assertFalse((args.output / "support.json").exists())

    def test_clean_support_build_does_not_enable_all_features_on_the_diesel_forks(self):
        args = self.inputs("rca-diesel", "rca-diesel-derives", "rca-diesel-migrations", "rca-async-channel")
        monitor, commands = self.capture_fixture(args)
        self.run_capture_fixture(args, monitor)
        self.assertEqual(commands[0][0][1:], [
            "build", "--locked", "--workspace", "--exclude", "rca-diesel", "--exclude", "rca-diesel-derives",
            "--exclude", "rca-diesel-migrations", "--all-features", "--features", "critical-section/std",
            "--release", "--message-format=json"])
        self.assertFalse(any("--exclude" in command for command, _ in commands[1:]))

    def test_clean_compile_needs_real_workspace_units_and_successful_completion(self):
        log = self.root / "compile.jsonl"
        dep = {"reason": "compiler-artifact", "package_id": "registry+crates.io#syn@2", "fresh": False}
        local = {**dep, "package_id": "path+file:///src#rca-core@0.1.0"}
        finished = {"reason": "build-finished", "success": True}
        for rows in ([], [dep, local], [dep, {**local, "package_id": "git+https://example.org/dependency"}, finished],
                     [dep, local, {**finished, "success": False}], [dep, local, finished, finished]):
            with self.subTest(rows=rows):
                log.write_text("\n".join(map(json.dumps, rows)))
                with self.assertRaises(ValueError):
                    self.capture.clean_compilation_units(log)

    def test_full_capture_rejects_rewritten_receipt_before_acceptance(self):
        args = self.inputs()
        monitor, _ = self.capture_fixture(args, mutate_receipt=True)
        with self.assertRaisesRegex(ValueError, "changed"):
            self.run_capture_fixture(args, monitor)
        result = json.loads((args.output / "support.incomplete.json").read_text())
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["failed_stage"], "closing-input-verification")
        self.assertFalse((args.output / "support.json").exists())

    def test_unverified_strip_fails_before_runtime_workloads(self):
        args = self.inputs()
        monitor, commands = self.capture_fixture(args, stripped=False)
        with self.assertRaisesRegex(ValueError, "debug data was not fully removed"):
            self.run_capture_fixture(args, monitor)
        self.assertEqual(len(commands), 4)
        self.assertFalse((args.output / "support.json").exists())

    def test_existing_output_is_not_reused_as_a_clean_build(self):
        args = self.inputs()
        args.output.mkdir()
        (args.output / "old-artifact").write_text("preserve")
        monitor, commands = self.capture_fixture(args)
        with self.assertRaises(FileExistsError):
            self.run_capture_fixture(args, monitor)
        self.assertEqual(commands, [])
        self.assertEqual((args.output / "old-artifact").read_text(), "preserve")

    def test_linked_stage_is_rejected_before_any_process(self):
        args = self.inputs()
        linked = self.root / "source-link"
        linked.symlink_to(args.source, target_is_directory=True)
        args.source = linked
        monitor, commands = self.capture_fixture(args)
        with self.assertRaisesRegex(ValueError, "link"):
            self.run_capture_fixture(args, monitor)
        self.assertEqual(commands, [])

    def test_cli_success_means_captured_support_not_completed_qualification(self):
        args = self.inputs()
        arguments = [str(SCRIPT)]
        for name, value in vars(args).items():
            arguments.extend(["--" + name.replace("_", "-"), str(value)])
        result = {"status": "incomplete", "remaining": ["CPU profiles"],
                  "non_profile_support_captured": True, "cpu_profiles": {"status": "pending"}}
        with patch.object(sys, "argv", arguments), patch.object(sys, "platform", "win32"), \
                patch.object(self.capture, "capture", return_value=result), patch("builtins.print") as output:
            self.assertEqual(self.capture.main(), 0)
        message = json.loads(output.call_args.args[0])
        self.assertTrue(message["non_profile_support_captured"])
        self.assertEqual(message["status"], "incomplete")
        self.assertEqual(message["cpu_profiles"], "pending")


if __name__ == "__main__":
    unittest.main()
