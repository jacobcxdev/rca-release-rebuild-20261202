"""Test the first release without inventing a reference build."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.tests.composition_inputs import write_product_inputs
from scripts.tests.test_composition_performance import (
    BUDGET, MAC_POLICY, REPO_ROOT, WATCHDOG_SHA256, composition_performance as evidence,
    write_compile_observation, write_isolated_observation, write_memory_receipt,
)


class FirstReleaseTimingTests(unittest.TestCase):
    revision = "3" * 40

    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(directory)
        self.protocol = evidence.load_protocol(MAC_POLICY)
        self.selected = {"mode": "first-release-enrolment", "revision": self.revision}
        self.enterContext(patch("native_release_reference.composition_reference", return_value=self.selected))
        self.metadata = dict(mode="first-release-absolute", subject_role="candidate", subject_revision=self.revision,
                             reference_kind="first-release-enrolment", os_version="27.0", os_build="fixture",
                             capture_sha256="a" * 64, memory_watchdog_sha256=WATCHDOG_SHA256,
                             memory_limit_bytes=8 * 1024**3)

    def test_no_previous_runtime_does_not_require_a_control_role(self):
        path = self.root / "metadata.json"
        path.write_text(json.dumps(self.metadata))
        plan = self.root / "plan.json"
        plan.write_text("{}")
        # Candidate identity is valid. Incomplete evidence must now stop at
        # the missing protocol binding, not at a missing comparison role.
        with self.assertRaisesRegex(ValueError, "schema_version"):
            evidence._load_protocol_metadata(path, self.protocol, plan)
        with self.assertRaisesRegex(ValueError, "mode"):
            evidence._validate_protocol_pair_metadata(self.metadata, self.protocol["method_version"])
        with self.assertRaisesRegex(ValueError, "control"):
            evidence._validate_protocol_pair_metadata(
                self.metadata | {"control_revision": self.revision}, self.protocol["method_version"], allow_absolute=True)

    def write_samples(self):
        subject = self.root / "paired/subject"
        for scenario in self.protocol["runtime"]["gated_scenarios"]:
            for block in range(1, 21):
                write_isolated_observation(subject, scenario, block, block)
        for fixture in self.protocol["compile"]["fixtures"]:
            for block in range(1, 21):
                write_compile_observation(subject, fixture, block, block + 0.5)
        builds = self.root / "builds"
        builds.mkdir()
        for name in ("subject", "subject-list"):
            (builds / f"{name}.txt").write_text("prepared\n")
        for path in self.root.rglob("*.txt"):
            write_memory_receipt(path)

    def test_reads_every_candidate_sample_without_a_reference(self):
        self.write_samples()
        report = evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)
        self.assertEqual(report["revision"], self.revision)
        self.assertEqual(report["role"], "candidate")
        self.assertNotIn("paired_revision", report)
        rows = {(row["scenario"], row["measured_statistic"]): row["process_values"] for row in report["rows"]}
        self.assertEqual(len(rows), 14)
        self.assertEqual([v["value"] for v in rows["runtime/direct/1", "median_of_process_medians"]], list(range(1, 21)))
        self.assertEqual(rows["runtime/scoped_concurrent_senders_32", "median_throughput_across_processes"][-1]["value"],
                         1_600_000_000)
        self.assertEqual(rows["compile/direct/clean", "median_elapsed"][-1]["value"], 20.5)
        for samples in rows.values():
            self.assertEqual([v["block"] for v in samples], list(range(1, 21)))

        unexpected = self.root / "paired/subject/unplanned"
        unexpected.mkdir()
        with self.assertRaisesRegex(ValueError, "workload groups"):
            evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)
        unexpected.rmdir()

        # The last compile and the first runtime transcript both need their
        # own successful watchdog receipt. Equal sample counts are not enough.
        missing = self.root / "paired/subject/compile/direct/block-20.exit.json"
        missing.unlink()
        with self.assertRaises(ValueError):
            evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)
        missing.write_text('{"returncode":0}')
        first = self.root / "paired/subject/runtime/direct__1/block-01.exit.json"
        first.write_text('{"returncode":125}')
        with self.assertRaisesRegex(ValueError, "exit"):
            evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)

    def test_released_runtime_requires_comparison_evidence(self):
        self.selected.update(mode="release-comparison")
        with self.assertRaisesRegex(ValueError, "prior released runtime"):
            evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)

    def test_failed_reference_lookup_cannot_authorise_candidate_only_evidence(self):
        with patch("native_release_reference.composition_reference", side_effect=ValueError("release lookup failed")):
            with self.assertRaisesRegex(ValueError, "release lookup failed"):
                evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)

    def raw_capture(self):
        budgets = evidence.validate_budget_document(BUDGET)["rows"]
        sources = {row["workload_source"]: evidence._sha256(REPO_ROOT / row["workload_source"]) for row in budgets}
        policy = {}
        for row in budgets:
            if row["absolute_budget"] is None:
                policy.setdefault(row["scenario"], {})[row["measured_statistic"]] = (
                    100 if row["measured_statistic"] != "median_throughput_across_processes" else 1)
        self.enterContext(patch("runner_profile.load", return_value={"absolute_budgets": policy, "host": {}}))
        self.metadata.update(zero_host_sha256="e" * 64, workload_provenance={
            "subject": {"effective": sources, "receipt_sha256": "3" * 64}})
        raw = self.root / "absolute-raw"
        raw.mkdir()
        outer = self.root / "absolute-capture.txt"
        outer.write_text("complete\n")
        write_memory_receipt(outer)
        allocations = evidence.validate_allocation_manifest(evidence.DEFAULT_ALLOCATION_MANIFEST)
        binaries = {row["scenario"].split("/")[1]: 100 for row in budgets if row["scenario"].startswith("binary/")}
        write_product_inputs(raw, allocations, binaries)
        environment = {
            "capture_scope": "first-release-absolute", "measured_revision": self.revision, "dirty_state": "clean",
            "os_version": "27.0", "os_build": "fixture", "power_source": "AC Power", "power_mode": "powermode 2",
            "rustc_wrapper": "disabled", "rustc_workspace_wrapper": "disabled",
            "bench_profile_override": "lto=false,debug=false,strip=true", "runtime_process_repetitions": "0",
            "runtime_expected_timing_rows": "0", "recorded_at": "2026-01-01T00:00:00Z",
            "completed_at": "2026-01-01T00:01:00Z", "root_lock_sha256": "4" * 64, "fixture_lock_sha256": "5" * 64,
            "benchmark_source_sha256": sources["crates/rca-core/benches/composition.rs"],
            "scope_zero_test_source_sha256": sources["crates/rca-core/src/composition/scope.rs"],
            "combine_zero_test_source_sha256": sources["crates/rca-core/src/composition/combine.rs"],
            "runner_source_sha256": "6" * 64, "zero_host_sha256": self.metadata["zero_host_sha256"],
            "allocation_manifest_sha256": evidence.ALLOCATION_MANIFEST_SHA256,
            "staged_source_receipt_sha256": "3" * 64,
            **{f"{tool}_version": value for tool, value in evidence.expected_tool_versions(self.protocol).items()},
            **{f"{tool}_path": f"<toolchain>/{tool}" for tool in ("cargo", "rustc", "rustdoc")},
        }

        return raw, allocations, binaries, environment, sources

    def test_first_release_checks_all_budgets_and_rejects_a_detached_raw_capture(self):
        self.write_samples()
        raw, allocations, binaries, environment, _ = self.raw_capture()
        outer = self.root / "absolute-capture.txt"
        report = evidence.absolute_subject_timing(BUDGET, self.protocol, self.root, self.metadata)

        def evaluate(**changes):
            (raw / "environment.txt").write_text("".join(f"{k}={v}\n" for k, v in (environment | changes).items()))
            return evidence.evaluate_absolute(BUDGET, raw, self.revision, timing_report=report)

        complete = evaluate()
        self.assertTrue(complete["passed"])
        self.assertIsNone(complete["reference_revision"])
        self.assertEqual(len(complete["rows"]), 33)
        for path in (outer, outer.with_suffix(".memory.json"), outer.with_suffix(".exit.json")):
            with self.subTest(missing=path.name):
                original = path.read_bytes()
                path.unlink()
                with self.assertRaisesRegex(ValueError, "watchdog"):
                    evaluate()
                path.write_bytes(original)
        exit_receipt = outer.with_suffix(".exit.json")
        exit_receipt.write_text('{"returncode":125}')
        with self.assertRaisesRegex(ValueError, "command exit"):
            evaluate()
        write_memory_receipt(outer)

        write_product_inputs(raw, allocations, binaries | {"direct": 101})
        self.assertEqual(evaluate()["failed_budgets"], [{"scenario": "binary/direct", "measured_statistic": "stripped_file_size"}])
        with self.assertRaisesRegex(ValueError, "scope"):
            evaluate(capture_scope="paired")
        with self.assertRaisesRegex(ValueError, "source receipt"):
            evaluate(staged_source_receipt_sha256="7" * 64)

    def test_portable_limits_require_all_counts_and_witnesses_but_not_binary_sizes_or_times(self):
        raw, _, _, environment, sources = self.raw_capture()
        (raw / "binary-sizes.txt").unlink()
        self.enterContext(patch("runner_profile.load", return_value={"host": {}}))
        environment["capture_scope"] = "first-release-resources"
        hashes = {"Cargo.lock": environment["root_lock_sha256"],
                  "benches/compile/Cargo.lock": environment["fixture_lock_sha256"],
                  "scripts/capture-composition-performance.sh": environment["runner_source_sha256"]}
        subject = {"revision": self.revision, "tree": "1" * 40, "hashes": hashes}
        self.selected.update(tree=subject["tree"], lock_sha256=hashes["Cargo.lock"])
        sources["crates/rca-core/tests/composition_qualification/main.rs"] = environment["zero_host_sha256"]
        staged = {"revision": self.revision, "tree": subject["tree"], "effective": sources}
        src = self.root / "sources/subject.json"
        src.parent.mkdir()
        src.write_text(json.dumps(staged))
        environment["staged_source_receipt_sha256"] = evidence._sha256(src)
        inputs = {"host": {"identity": {"os_version": "27.0", "os_build": "fixture"}},
                  "controller": {"root": str(REPO_ROOT)}, "memory_limit_bytes": 8 * 1024**3,
                  "input_hashes": {str(REPO_ROOT / "scripts/guard_cargo_memory.py"): WATCHDOG_SHA256}}

        def evaluate(**changes):
            (raw / "environment.txt").write_text("".join(f"{k}={v}\n" for k, v in (environment | changes).items()))
            return evidence.evaluate_mac_resources(BUDGET, raw, subject, staged, self.protocol, inputs)

        result = evaluate()
        self.assertTrue(result["passed"])
        self.assertEqual(len(result["rows"]), 13)
        self.assertTrue(all(row["scenario"].startswith("allocation/") for row in result["rows"]))
        with self.assertRaisesRegex(ValueError, "source receipt"):
            evaluate(staged_source_receipt_sha256="2" * 64)
        with self.assertRaisesRegex(ValueError, "lockfile"):
            evaluate(fixture_lock_sha256="2" * 64)
        with self.assertRaisesRegex(ValueError, "workload hash"):
            evaluate(benchmark_source_sha256="2" * 64)
        with self.assertRaisesRegex(ValueError, "scope"):
            evaluate(capture_scope="first-release-absolute")
        with patch("native_release_reference.composition_reference", return_value={"mode": "release-comparison"}):
            with self.assertRaisesRegex(ValueError, "signed first-release"):
                evaluate()
        zero = raw / "zero-direct-scope.txt"
        before = zero.read_text()
        zero.write_text(before.replace("... ok", "... FAILED"))
        with self.assertRaisesRegex(ValueError, "zero-allocation"):
            evaluate()
        zero.write_text(before)
        counts = raw / "allocations.txt"
        lines = counts.read_text().splitlines()
        counts.write_text("\n".join(lines[1:]))
        with self.assertRaisesRegex(ValueError, "expected 47"):
            evaluate()
        counts.write_text("\n".join(
            line[:line.index("allocations=")] + "allocations=505 " + line[line.index("allocated_bytes="):]
            if line.startswith("scenario=scoped_concurrent_senders_32 ") else line for line in lines))
        self.assertEqual([r["scenario"] for r in evaluate()["failed_budgets"]],
                         ["allocation/scoped_concurrent_senders_32/allocations"])
