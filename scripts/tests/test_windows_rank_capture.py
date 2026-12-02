"""Exercise prospective launch decisions through the real enrolment and capture loop."""

from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import shutil
import subprocess
import sys
import unittest
from unittest.mock import patch

from scripts.tests import test_windows_performance as fixtures


@unittest.skipUnless(shutil.which("jq"), "rank capture requires jq")
class RankCaptureTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.WindowsPerformanceTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.fixture = fixture
        self.capture = fixture.runner
        self.out = fixture.root / "rank"
        self.binaries, self.meta = fixture.capture_inputs()
        self.names = self.capture.load_scenarios()
        self.calls = []

    def collect(self, *, reject=False, budget_p99=None, candidate_p99=None, experimental_rank=True,
                first_launch=None, via_rank_cli=False, **kwargs):
        clock = 1000
        def run(command, stem, env, *_):
            nonlocal clock
            key = Path(command[0]).name
            counters = self.fixture.counters()
            counters.update(CreationTime100ns=clock, ExitTime100ns=clock + 20)
            clock += 100
            if command[1:] == ["--list"]:
                names = self.names if "_deterministic_" in key else [
                    x for x in self.names if not x.startswith("deterministic/")]
                text = "".join(x + "\n" for x in names)
            else:
                name, n = command[1], int(command[2])
                if not self.calls and first_launch:
                    first_launch()
                self.calls.append((name, key))
                v = self.fixture.measurement(name, n, n * self.capture.operations_per_sample(name))
                if name == "deterministic/budget":
                    v["task_wakes"] = v["operations"]
                    if budget_p99 and key == "candidate_deterministic_normal":
                        v["latency_ns"]["p99"] = budget_p99(int(stem.name.rsplit("-", 1)[1]))
                if candidate_p99 and key == "candidate_normal":
                    v["latency_ns"]["p99"] = candidate_p99(int(stem.name.rsplit("-", 1)[1]))
                if reject and key.startswith("candidate"):
                    v["task_wakes"] *= 2
                if "RCA_DHAT_FILE" in env:
                    v.update(allocations=2, allocated_bytes=32, peak_bytes=16)
                    Path(env["RCA_DHAT_FILE"]).write_text('{"dhatFileVersion":2,"pps":[]}')
                text = json.dumps(v)
            stem.with_suffix(".stdout").write_text(text)
            stem.with_suffix(".stderr").write_text("")
            self.capture.write_json(stem.with_suffix(".counters.json"), counters)
            return counters

        with (patch.object(self.capture, "WindowsCounters"),
              patch.object(self.capture, "host_metadata", return_value={"system": "Windows"}),
              patch.object(self.capture, "run_process", side_effect=run),
              patch.dict(sys.modules, {self.capture.__name__: self.capture})):
            if via_rank_cli:
                args = [str(fixtures.SCRIPT), "--experimental-rank", "--metadata", str(self.meta),
                        "--output", str(self.out)]
                for role, path in self.binaries.items():
                    args.extend(["--" + role.replace("_", "-"), str(path)])
                with patch.object(sys, "argv", args):
                    return self.capture.main()
            return self.capture.capture(self.binaries, self.meta, self.out, 1, experimental_rank=experimental_rank, **kwargs)

    def replay(self, *, short_budget=False):
        flag = "--verify-experimental-short-budget" if short_budget else "--verify-experimental-rank"
        return subprocess.run([sys.executable, "-I", "-S", "-B", str(fixtures.SCRIPT), flag,
                               str(self.out)], capture_output=True, text=True)

    def blocked_release_report(self, reference_mode):
        args = [str(fixtures.SCRIPT), "--verify-experimental-rank", str(self.out), "--release-reference"]
        with (redirect_stdout(StringIO()) as report,
              patch.object(sys, "argv", args),
              patch.dict(sys.modules, {self.capture.__name__: self.capture}),
              patch.object(self.capture, "rank_reference", return_value={"mode": reference_mode}),
              self.assertRaises(SystemExit) as outcome):
            self.capture.main()
        self.assertNotEqual(outcome.exception.code, 0)
        return json.loads(report.getvalue())

    def test_short_budget_changes_only_normal_length_and_needs_both_orders(self):
        result = self.collect(short_budget=True)
        self.assertFalse(result["qualification"])
        self.assertEqual(result["numerical_decision"], "pass")
        self.assertEqual(result["protocol"], "windows-native-rank-short-budget-v3")
        self.assertFalse((self.out / "experimental-rank-result.json").exists())
        self.assertNotEqual(self.replay().returncode, 0)
        replay = self.replay(short_budget=True)
        self.assertEqual(replay.returncode, 0, replay.stderr)
        inputs_file = self.out / "inputs.json"
        original = inputs_file.read_bytes()
        inputs = json.loads(original)
        inputs["metadata"]["method"]["normal_repetition_overrides"]["deterministic/budget"] = 4
        inputs_file.write_text(json.dumps(inputs))
        with self.assertRaisesRegex(ValueError, "capture method"):
            self.capture.load_rank_evidence()._inputs(self.out, self.capture, short_budget=True)
        inputs_file.write_bytes(original)
        for i, row in enumerate(result["rows"]):
            name = row["scenario"]
            budget = name == "deterministic/budget"
            self.assertEqual(row["planned_pairs"], {"normal": 10 if budget else 42, "allocation": 6})
            self.assertEqual(row["observed_pairs"]["normal"], 6 if budget else 22)
            for mode, samples in (("normal", 1024 if budget else 10000), ("allocation", self.capture.allocation_samples(name))):
                value = json.loads((self.out / f"raw/reference-{mode}-{i:02d}-01.stdout").read_bytes())
                self.assertEqual(value["samples"], samples)
                if budget:
                    self.assertEqual(value["operations"], samples * 100000)

        # A receipt for 1,024 operations is not proof each reached its poll limit.
        i = self.names.index("deterministic/budget")
        sample = self.out / f"raw/reference-normal-{i:02d}-01.stdout"
        value = json.loads(sample.read_bytes())
        value["task_wakes"] -= 1
        sample.write_text(json.dumps(value))
        self.assertIn("full poll budget", self.replay(short_budget=True).stderr)

    def test_short_budget_rejects_a_tail_only_regression_at_seven(self):
        # Exercise only this row; the full manifest and subprocess replay are tested above.
        self.names = ["deterministic/budget"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            result = self.collect(short_budget=True, budget_p99=lambda n: 30 if n == 1 else 36)
            self.assertEqual(result["numerical_decision"], "reject")
            row, = result["rows"]
            self.assertEqual(row["observed_pairs"], {"normal": 7, "allocation": 0})
            self.assertEqual(row["planned_pairs"]["normal"], 10)
            self.assertGreater(row["lower_bounds"]["p99_ratio"], 1.1)
            proof_path = self.out / "prefix-rejection.json"
            proof = json.loads(proof_path.read_bytes())
            self.assertEqual(proof["missing_per_order"]["normal"], {"reference-candidate": 1, "candidate-reference": 2})
            proof["missing_per_order"]["normal"] = 1
            proof_path.write_text(json.dumps(proof))
            with self.assertRaisesRegex(ValueError, "invalid or reversible"):
                self.capture.load_rank_evidence().verify_rank_result(self.out, self.capture, shutil.which("jq"), short_budget=True)

    def test_short_budget_passes_at_seven_without_omitting_later_allocation_pairs(self):
        self.names = ["deterministic/budget"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            result = self.collect(short_budget=True, budget_p99=lambda n: 60 if n == 1 else 30)
            self.assertEqual(result["numerical_decision"], "pass")
            self.assertEqual(result["rows"][0]["observed_pairs"], {"normal": 7, "allocation": 4})

    def test_positive_stops_launches_but_retains_diagnostics_and_every_row(self):
        result = self.collect()
        self.assertFalse(result["qualification"])
        self.assertEqual(result["numerical_decision"], "pass")
        self.assertEqual([r["scenario"] for r in result["rows"]], self.names)
        for r in result["rows"]:
            name = r["scenario"]
            # A 21-pair order must establish its 16th timing rank. Memory-only
            # rows still bound its 11th rank; the budget needs all five launches.
            normal = 10 if name == "deterministic/budget" else 32
            expected = {"normal": 22 if name in self.capture.SHUTDOWN_LIVE_LIMITS else normal,
                        "allocation": 2 if name in self.capture.SHUTDOWN_LIVE_LIMITS else 4}
            self.assertEqual(r["observed_pairs"], expected)
            self.assertEqual(sum(s == name for s, _ in self.calls), 2 * sum(expected.values()))
        for name in ("complete.json", "candidate.json", "reference.json", "failure.json"):
            self.assertFalse((self.out / name).exists())
        self.assertEqual(self.replay().returncode, 0)
        # Removing a real input cannot turn an incomplete capture into a pass.
        (self.out / "raw/candidate-allocation-00-01.dhat.json").unlink()
        self.assertNotEqual(self.replay().returncode, 0)

    def test_early_negative_writes_separate_replayable_evidence(self):
        result = self.collect(reject=True)
        self.assertFalse(result["qualification"])
        self.assertEqual(result["numerical_decision"], "reject")
        self.assertEqual(len(self.calls), 44)
        self.assertTrue((self.out / "experimental-rank-result.json").is_file())
        self.assertFalse((self.out / "complete.json").exists())
        self.assertFalse((self.out / "failure.json").exists())
        self.assertEqual(self.replay().returncode, 0)

    def test_consistent_tail_only_slowdown_is_a_replayable_rejection(self):
        self.names = ["observation/fanout/64"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            result = self.collect(candidate_p99=lambda _: 36)
            self.assertEqual(result["numerical_decision"], "reject")
            self.assertFalse(result["qualification"])
            replay = self.capture.load_rank_evidence().verify_rank_result(self.out, self.capture, shutil.which("jq"))
            self.assertEqual(replay, result)

    def test_apparent_speedup_blocks_only_the_same_source_control(self):
        self.names = ["observation/fanout/64"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            rank = self.capture.load_rank_evidence()
            jq = shutil.which("jq")
            def faster(_):
                return 24  # The reference reports 30 ns.

            result = self.collect(candidate_p99=faster)
            self.assertEqual(result["numerical_decision"], "pass")
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, jq), result)

            self.out = self.fixture.root / "same-source"
            self.binaries, self.meta = self.fixture.capture_inputs(same_source=True)
            result = self.collect(candidate_p99=faster)
            self.assertEqual(result["numerical_decision"], "reject")
            self.assertEqual(result["reference_mode"], "first-release-enrolment")
            self.assertAlmostEqual(result["rows"][0]["mode_decisions"]["normal"]["upper_bounds"]["p99_ratio"], 0.8)
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, jq), result)
            self.assertEqual(self.blocked_release_report("first-release-enrolment")["classification"],
                             "control-exceeded-limit")

            # Replay derives the comparison from the two measured source identities.
            # Changing a label cannot turn the repeatability failure into a speedup.
            (self.out / rank.RESULT).write_text(json.dumps(dict(result, reference_mode="release-comparison")))
            with self.assertRaisesRegex(ValueError, "stored rank decision"):
                rank.verify_rank_result(self.out, self.capture, jq)

    def test_control_waits_for_both_edges_of_the_repeatability_band(self):
        self.names = ["observation/fanout/64"]
        self.binaries, self.meta = self.fixture.capture_inputs(same_source=True)
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            rank = self.capture.load_rank_evidence()
            jq = shutil.which("jq")
            # In each order, eleven p99s agree before ten appear 20% faster.
            # The point median agrees, but the interval straddles the lower edge.
            result = self.collect(candidate_p99=lambda n: 30 if n <= 22 else 24)
            self.assertEqual(result["numerical_decision"], "inconclusive")
            self.assertGreater(result["rows"][0]["observed_pairs"]["normal"], 32)
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, jq), result)

            self.out = self.fixture.root / "stable-control"
            result = self.collect(candidate_p99=lambda _: 28)
            self.assertEqual(result["numerical_decision"], "pass")
            self.assertEqual(result["rows"][0]["observed_pairs"]["normal"], 32)
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, jq), result)

    def test_timing_noise_is_inconclusive_not_a_regression_or_release_pass(self):
        self.names = ["observation/fanout/64"]
        # Each run order has 11 high and ten low p99s in a full set of pairs.
        # The point estimate is 1.20, but the launch medians can cross 1.10.
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            result = self.collect(candidate_p99=lambda n: 36 if (n - 1) % 4 < 2 else 30)
            self.assertEqual(result["numerical_decision"], "inconclusive")
            self.assertFalse(result["qualification"])
            rank = self.capture.load_rank_evidence()
            jq = shutil.which("jq")
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, jq), result)

            # A verified source reference does not make an uncertain timing pass.
            self.assertEqual(self.blocked_release_report("release-comparison")["numerical_decision"], "inconclusive")

            report = self.out / rank.RESULT
            report.write_text(json.dumps(dict(result, numerical_decision="pass")))
            with self.assertRaisesRegex(ValueError, "stored rank decision"):
                rank.verify_rank_result(self.out, self.capture, jq)

    def test_reversible_timing_bounds_do_not_stop_on_a_favourable_prefix(self):
        self.names = ["observation/fanout/64"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            # The first 11 per order fix the final point median, not its uncertainty.
            with self.assertRaises(SystemExit) as outcome:
                self.collect(via_rank_cli=True, candidate_p99=lambda n: 30 if n <= 22 else 36)
            self.assertNotEqual(outcome.exception.code, 0)
            rank = self.capture.load_rank_evidence()
            result = json.loads((self.out / rank.RESULT).read_bytes())
            self.assertEqual(result["numerical_decision"], "inconclusive")
            self.assertGreater(result["rows"][0]["observed_pairs"]["normal"], 22)
            self.assertEqual(rank.verify_rank_result(self.out, self.capture, shutil.which("jq")), result)

    def test_original_protocol_requires_original_controller(self):
        self.names = ["observation/fanout/64"]
        with patch.object(self.capture, "load_scenarios", return_value=self.names):
            result = self.collect(candidate_p99=lambda _: 32)
            self.assertEqual(result["numerical_decision"], "pass")
            path = self.out / "inputs.json"
            inputs = json.loads(path.read_bytes())
            inputs["protocol"] = "windows-native-rank-experiment-v1"
            path.write_text(json.dumps(inputs))
            with self.assertRaisesRegex(ValueError, "original|historical"):
                self.capture.load_rank_evidence().verify_rank_result(self.out, self.capture, shutil.which("jq"))

    def test_incompatible_or_missing_checker_does_not_launch(self):
        with self.assertRaises(ValueError):
            self.collect(keep_going=True)
        with self.assertRaisesRegex(ValueError, "requires experimental rank"):
            self.collect(experimental_rank=False, short_budget=True)
        with patch.object(shutil, "which", return_value=None), self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.calls, [])
        self.assertFalse(self.out.exists())

    def test_rule_drift_cannot_issue_a_rejection_receipt(self):
        copied = self.fixture.root / fixtures.SCRIPT.name
        shutil.copyfile(fixtures.SCRIPT, copied)
        rules = copied.with_name("native_performance_rows.jq")
        shutil.copyfile(fixtures.SCRIPT.with_name(rules.name), rules)
        def mutate():
            with rules.open("ab") as stream:
                stream.write(b"\n# changed after admission\n")
        with patch.object(self.capture, "__file__", str(copied)), self.assertRaisesRegex(ValueError, "rule.*changed"):
            self.collect(reject=True, experimental_rank=False, first_launch=mutate)
        self.assertFalse((self.out / "prefix-decision.json").exists())
        self.assertFalse((self.out / "prefix-rejection.json").exists())
