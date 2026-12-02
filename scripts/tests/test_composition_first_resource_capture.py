"""Exercise first-release collection, publication, and replay without starting a benchmark."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import composition_first_telemetry
import composition_runner as runner


class FirstResourceCaptureTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.protocol = runner.evidence.load_protocol(runner.CURRENT_PROTOCOL)
        self.host = {"identity": {"os_version": "27.3", "os_build": "test-build"}}
        self.tools = {}
        for name in ("cargo", "rustc", "rustdoc", "python"):
            path = self.root / name
            path.write_text(f"fixture-{name}")
            self.tools[name] = str(path)
        shell = "scripts/capture-composition-performance.sh"
        names = (shell, "Cargo.lock", "benches/compile/Cargo.lock")
        self.source = {"root": str(runner.ROOT), "revision": "1" * 40, "tree": "2" * 40,
                       "hashes": {name: runner.evidence._sha256(runner.ROOT / name) for name in names}}
        pinned = [Path(tool) for tool in self.tools.values()] + [
            Path(runner.__file__), Path(runner.evidence.__file__), Path(composition_first_telemetry.__file__),
            runner.ROOT / "scripts/guard_cargo_memory.py", runner.CURRENT_PROTOCOL, runner.BUDGET,
            runner.evidence.DEFAULT_ALLOCATION_MANIFEST,
        ]
        self.hashes = {str(path): runner.evidence._sha256(path) for path in pinned}
        self.reference = self.enterContext(patch.object(runner.native_release_reference, "composition_reference",
            return_value={"mode": "first-release-enrolment", "revision": self.source["revision"],
                          "tree": self.source["tree"], "lock_sha256": self.source["hashes"]["Cargo.lock"]}))
        self.enterContext(patch.object(runner, "source_identity", return_value=self.source))
        self.enterContext(patch.object(runner, "canonical_host", return_value=self.host))
        # The native controller cannot atomically rename on Linux. Keep the
        # actual rename, but avoid a platform-specific publishing syscall.
        self.enterContext(patch.object(runner, "publish", side_effect=os.rename))
        self.stages = self.enterContext(patch.object(runner, "stage_source", side_effect=self.stage_source))
        self.telemetry = self.enterContext(patch.object(composition_first_telemetry, "validate"))
        self.passed = True
        self.enterContext(patch.object(runner.evidence, "evaluate_mac_resources", side_effect=self.evaluate))
        self.launches = []

    def stage_source(self, root, source, dest, protocol):
        self.assertEqual((root, source, protocol), (runner.ROOT, self.source, self.protocol))
        dest.mkdir(parents=True)
        (dest / "product.rs").write_text("pub struct Product;")
        files = runner.source_hashes(dest)
        return {"root": str(dest), "revision": source["revision"], "tree": source["tree"],
                "original": files, "effective": files, "adapters": [], "common_workloads": {}}

    def evaluate(self, budget, raw, source, staged, protocol, inputs):
        self.assertEqual((budget, source, protocol), (runner.BUDGET, self.source, self.protocol))
        self.assertEqual(raw.name, "absolute-raw")
        self.assertEqual((raw / "allocations.txt").read_text(), "physical-shell-result")
        self.assertEqual(staged["revision"], self.source["revision"])
        self.assertEqual(inputs["subject"], self.source)
        return {"qualification_scope": "macos-first-release-resources", "candidate_revision": source["revision"],
                "rows": [], "failed_budgets": [] if self.passed else ["allocation/test"], "passed": self.passed}

    def collect(self, name):
        output = self.root / name
        staging = output.with_name(name + ".incomplete")
        monitor = runner.HostMonitor(staging / "telemetry", self.protocol)

        def shell(command, destination, cwd, env, **kwargs):
            raw = destination.parent / "absolute-raw"
            receipt = destination.parent / "sources/subject.json"
            self.assertEqual(list(map(str, command)), [str(runner.ROOT / "scripts/capture-composition-performance.sh"),
                             str(raw), str(receipt), "first-release-resources"])
            self.assertEqual(Path(runner.validate_staged_source(receipt)["root"]), cwd)
            self.launches.append(destination.name)
            raw.mkdir()
            (raw / "allocations.txt").write_text("physical-shell-result")
            destination.write_text("shell transcript")
            destination.with_suffix(".memory.json").write_text("test watchdog receipt")
            monitor.event("processes.jsonl", {"phase": "test native boundary"})

        with patch.object(monitor, "run", side_effect=shell):
            status = runner.capture_first_release_resources(staging, output, self.protocol, self.source,
                                                            self.host, self.tools, {}, monitor, self.hashes)
        return status, output / "candidate"

    def test_one_guarded_shell_then_final_host_seal_and_pass_or_fail_replay(self):
        for passed in (True, False):
            with self.subTest(passed=passed):
                self.passed = passed
                self.launches.clear()
                self.stages.reset_mock()
                status, candidate = self.collect("pass" if passed else "fail")
                self.assertEqual(status, 0 if passed else 1)
                self.assertEqual(self.launches, ["absolute-capture.txt"])
                self.assertFalse((candidate / "paired").exists())
                self.assertFalse((candidate / "absolute-raw/binary-sizes.txt").exists())
                report = json.loads((candidate / "absolute.json").read_text())
                self.assertIs(report["passed"], passed)
                self.assertEqual(report, runner.verify_first_release_resources(candidate))
                # The first stage is measured. Both the pre-publication replay and
                # our independent replay must recreate it from the trusted source.
                self.assertGreaterEqual(self.stages.call_count, 3)
                self.assertTrue(self.telemetry.call_args.kwargs["resources_only"])
                log = candidate.parent / "telemetry/telemetry.jsonl"
                self.assertEqual(json.loads(log.read_text().splitlines()[-1])["phase"], "final-host")
                complete = json.loads((candidate / "complete.json").read_text())
                self.assertEqual(complete["files"]["telemetry/telemetry.jsonl"], runner.evidence._sha256(log))

    def test_corrupt_evidence_or_resealed_source_cannot_authenticate(self):
        _, candidate = self.collect("tamper")
        for relative in ("sources/subject.json", "../telemetry/telemetry.jsonl",
                         "absolute-capture.memory.json", "complete.json"):
            path = candidate / relative
            original = path.read_bytes()
            with self.subTest(relative=relative):
                path.write_bytes(b"{}")
                with self.assertRaises(ValueError):
                    runner.verify_first_release_resources(candidate)
            path.write_bytes(original)
        source = candidate / "sources/subject.json"
        counterfeit = json.loads(source.read_text())
        counterfeit["effective"]["product.rs"] = "0" * 64
        source.write_text(json.dumps(counterfeit))
        seal = candidate / "complete.json"
        complete = json.loads(seal.read_text())
        complete["files"] = runner.first_release_files(candidate)
        seal.write_text(json.dumps(complete))
        with self.assertRaises(ValueError):
            runner.verify_first_release_resources(candidate)
