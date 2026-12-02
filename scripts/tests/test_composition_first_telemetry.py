"""First-release replay accepts only the commands and host samples we actually require."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.tests.test_composition_performance import WATCHDOG_SHA256, write_memory_receipt

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import composition_first_telemetry as telemetry
import composition_performance as evidence


class FirstReleaseTelemetryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        stage = Path(tmp.name).resolve() / "run.incomplete"
        self.dir = stage / "candidate"
        trace = stage / "telemetry"
        trace.mkdir(parents=True)
        self.trace = trace
        source = Path("/build/source-subject")
        executable = "/build/subject/release/deps/composition-fedcba"
        cargo = "/rust/bin/cargo"
        self.inputs = {
            "tools": {"cargo": {"path": cargo}}, "host": {"identity": {"os_build": "test", "memory_bytes": str(32*1024**3)}},
            "monitor_pid": 13, "memory_limit_bytes": 8 * 1024**3,
            "controller": {"root": "/checkout"},
            "input_hashes": {"/checkout/scripts/guard_cargo_memory.py": WATCHDOG_SHA256},
        }
        protocol = evidence.load_protocol(Path(__file__).resolve().parents[2] / "benches/performance/composition-macos.json")
        self.protocol = {**protocol, "runtime": {"gated_scenarios": ["direct/1"]},
                         "compile": {"fixtures": ["direct"]},
                         "absolute_compatibility": {"runtime_observations_per_scenario": 1,
                                                    "clean_compile_observations_per_fixture": 1}}
        self.wall = "2026-12-02T01:01:01Z"
        self.hosts, self.processes, self.tick = [], [], 0
        self.thermal = "\n".join(f"Note: No {label} has been recorded" for label in
                                 ["thermal warning level", "performance warning level", "CPU power status"])
        (self.dir / "sources").mkdir(parents=True)
        (self.dir / "sources/subject.json").write_text(json.dumps({"root": str(source)}))
        self.sample("initial")
        command_cells = [
            ("builds/subject.txt", [cargo, "bench", "--locked", "-p", "rca-core", "--bench", "composition",
                                    "-j", "1", "--no-run", "--message-format=json"], "/build/subject", None),
            ("builds/subject-list.txt", [executable, "--list"], None, None),
            ("paired/subject/runtime/direct__1/block-01.txt", [executable, "--bench", "--exact",
                                                              "composition::direct::1"], None, None),
            ("paired/subject/compile/direct/block-01.txt", [cargo, "check", "--manifest-path",
                "/build/source-subject/benches/compile/Cargo.toml", "-p", "rca-compile-direct",
                "--locked", "-j", "1"], "/build/compile-direct-01-subject", "0"),
            ("absolute-capture.txt", ["/checkout/scripts/capture-composition-performance.sh",
                str(self.dir / "absolute-raw"), str(self.dir / "sources/subject.json"),
                "first-release-absolute"], "/build/absolute", None),
        ]
        raw_time = "real 1\nuser 1\nsys 0\n" + "\n".join("1 " + label for label in
            ("maximum resident set size", "page reclaims", "page faults", "swaps", "block input operations",
             "block output operations", "voluntary context switches", "involuntary context switches",
             "instructions retired", "cycles elapsed", "peak memory footprint"))
        for index, (rel, cmd, target, incremental) in enumerate(command_cells):
            dest = self.dir / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            if index == 2:
                self.sample("block-01")
            self.sample("before:" + dest.name)
            counter = trace / f"counter-{index}.txt"
            counter.write_text(raw_time)
            self.event(self.processes, "start", destination=str(dest), cwd=str(source), target=target,
                       **({"build_dir": target} if incremental == "0" else {}),
                       incremental=incremental, command=["/usr/bin/time", "-lp", "-o", str(counter), *cmd])
            self.sample("during:" + dest.name, active=True)
            dest.write_text(json.dumps({"reason": "compiler-artifact", "target": {"name": "composition"},
                                        "executable": executable}) if index == 0 else "measured")
            dest.with_suffix(".resources.json").write_text(json.dumps(evidence.parse_darwin_time(raw_time)))
            receipt = write_memory_receipt(dest)
            receipt.update(admission_wait_seconds=300, admission_refusals=[], admitted_elapsed_seconds=0.01,
                           admission_started_monotonic=self.processes[-1]["monotonic"] + .02,
                           initial_host={"pressure": 1, "headroom_bytes": 12*1024**3})
            dest.with_suffix(".memory.json").write_text(json.dumps(receipt))
            self.event(self.processes, "finish", destination=str(dest), returncode=0, watchdog_reason="command-exited")
            self.sample("after:" + dest.name)
        self.event(self.hosts, "final-host", host=self.inputs["host"])

    def event(self, events, phase, **fields):
        self.tick += 1
        events.append({"phase": phase, "recorded_at": self.wall, "monotonic": self.tick, **fields})

    def sample(self, phase, active=False):
        self.event(self.hosts, phase, active=active, passed=True, thermal_state="0", thermal_history=self.thermal,
                   process_snapshot="13 1 python", competing_processes=[], load="{ 2 1 1 }", load_average_1m=2.,
                   top="" if active else "CPU usage: 5% user, 95% idle\nCPU usage: 5% user, 95% idle",
                   cpu_used_percent=None if active else 5.)

    def write(self):
        for name, rows in [("processes", self.processes), ("telemetry", self.hosts)]:
            (self.trace / f"{name}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))

    def test_real_layout_replays_after_publication(self):
        self.write()
        new = self.dir.parent.with_name("published")
        self.dir.parent.rename(new)
        telemetry.validate(new / "candidate", self.protocol, self.inputs)

    def resources_only(self):
        self.processes = self.processes[-2:]
        self.processes[0]["command"][-1] = "first-release-resources"
        self.hosts = [r for r in self.hosts if r["phase"] in {"initial", "final-host"}
                      or r["phase"].endswith(":absolute-capture.txt")]
        for path in self.trace.glob("counter-*.txt"):
            if str(path) != self.processes[0]["command"][3]:
                path.unlink()
        (self.dir / "builds/subject.txt").unlink()
        self.write()

    def test_resource_capture_replays_its_guarded_shell_command_without_a_timing_build(self):
        self.resources_only()
        new = self.dir.parent.with_name("published")
        self.dir.parent.rename(new)
        telemetry.validate(new / "candidate", self.protocol, self.inputs, resources_only=True)
        with self.assertRaises(ValueError):
            telemetry.validate(new / "candidate", self.protocol, self.inputs)

    def test_resource_capture_rejects_other_commands_or_partial_execution(self):
        self.write()
        with self.assertRaises(ValueError):
            telemetry.validate(self.dir, self.protocol, self.inputs, resources_only=True)
        self.resources_only()
        command = self.processes[0]["command"]
        for argv in (command[:-1], [*command[:-1], "first-release-absolute"]):
            with self.subTest(argv=argv):
                self.processes[0]["command"] = argv
                self.write()
                with self.assertRaisesRegex(ValueError, "different command"):
                    telemetry.validate(self.dir, self.protocol, self.inputs, resources_only=True)
        self.processes[0]["command"] = command
        self.processes.pop()
        self.write()
        with self.assertRaisesRegex(ValueError, "finish"):
            telemetry.validate(self.dir, self.protocol, self.inputs, resources_only=True)

    def test_resource_capture_rejects_missing_admission_guard_or_final_host(self):
        self.resources_only()
        for index in (0, -1):
            with self.subTest(phase=self.hosts[index]["phase"]):
                original = self.hosts.copy()
                self.hosts.pop(index)
                self.write()
                with self.assertRaises(ValueError):
                    telemetry.validate(self.dir, self.protocol, self.inputs, resources_only=True)
                self.hosts = original
        self.write()
        (self.dir / "absolute-capture.memory.json").unlink()
        with self.assertRaisesRegex(ValueError, "watchdog"):
            telemetry.validate(self.dir, self.protocol, self.inputs, resources_only=True)

    def test_rejects_different_runtime_fixture_or_timing_output(self):
        self.write()
        for index, field, value in [
            (4, "command", [*self.processes[4]["command"][:-1], "composition::different"]),
            (6, "target", "/build/reused"), (6, "build_dir", "/build/reused"), (3, "returncode", 1),
            (5, "watchdog_reason", "timeout"), (0, "cwd", "/unstaged"),
            (4, "command", [*self.processes[4]["command"][:3], self.processes[0]["command"][3],
                            *self.processes[4]["command"][4:]]),
        ]:
            with self.subTest(field=field, index=index):
                old = self.processes[index][field]
                self.processes[index][field] = value
                self.write()
                with self.assertRaises(ValueError):
                    telemetry.validate(self.dir, self.protocol, self.inputs)
                self.processes[index][field] = old

    def test_rejects_missing_active_sample_changed_host_bad_clock_and_false_admission(self):
        for phase, field, value in [("during:subject.txt", "phase", "before:subject.txt"),
                ("final-host", "host", {"identity": {}}), ("initial", "recorded_at", "2026-14-40T01:01:01Z"),
                ("after:subject.txt", "monotonic", 0), ("before:subject.txt", "thermal_state", "1"),
                ("during:subject.txt", "load_average_1m", 4.)]:
            with self.subTest(phase=phase, field=field):
                event = next(row for row in self.hosts if row["phase"] == phase)
                old = event[field]
                event[field] = value
                self.write()
                with self.assertRaises(ValueError):
                    telemetry.validate(self.dir, self.protocol, self.inputs)
                event[field] = old

    def test_hot_host_may_cool_before_but_not_during_a_command(self):
        original = self.hosts[0]
        hot = dict(original, monotonic=0.5, passed=False, thermal_state="1",
                   error="current thermal state is not nominal")
        self.hosts.insert(0, hot)
        self.write()
        telemetry.validate(self.dir, self.protocol, self.inputs)
        during = next(row for row in self.hosts if row["phase"] == "during:subject.txt")
        during.update(passed=False, thermal_state="1", error=hot["error"])
        self.write()
        with self.assertRaises(ValueError):
            telemetry.validate(self.dir, self.protocol, self.inputs)

    def test_rejects_missing_guard_and_counter_drift(self):
        self.write()
        path = self.dir / "builds/subject-list.memory.json"
        keep = path.read_bytes()
        path.unlink()
        with self.assertRaises(ValueError):
            telemetry.validate(self.dir, self.protocol, self.inputs)
        path.write_bytes(keep)
        (self.dir / "absolute-capture.resources.json").write_text("{}")
        with self.assertRaises(ValueError):
            telemetry.validate(self.dir, self.protocol, self.inputs)

    def test_bounded_prelaunch_refusals_do_not_replace_or_retry_a_measurement(self):
        self.write()
        path = self.dir / "paired/subject/compile/direct/block-01.memory.json"
        receipt = json.loads(path.read_text())
        enough = receipt["initial_host"]
        low = {"pressure": 1, "headroom_bytes": enough["headroom_bytes"] - 1}
        elevated = {"pressure": 2, "headroom_bytes": enough["headroom_bytes"]}
        first = {"elapsed_seconds": 0., "host": low, "reason": "host-headroom"}
        second = {"elapsed_seconds": .5, "host": elevated, "reason": "memory-pressure"}
        good = dict(receipt, admission_refusals=[first, second], admitted_elapsed_seconds=.9)
        path.write_text(json.dumps(good))
        position = [i for i, event in enumerate(self.hosts) if event["phase"] == "during:block-01.txt"][-1]
        before = self.hosts[position - 1]
        start = self.processes[6]["monotonic"]
        readmits = [dict(before, phase="readmit:block-01.txt", monotonic=start + offset)
                    for offset in (.2, .8)]
        self.hosts[position:position] = readmits
        self.write()
        telemetry.validate(self.dir, self.protocol, self.inputs)
        self.hosts.pop(position)
        self.write()
        with self.assertRaises(ValueError):
            telemetry.validate(self.dir, self.protocol, self.inputs)
        self.hosts.insert(position, readmits[0])
        self.write()
        for changed in [
            {"started": False}, {"admission_wait_seconds": 301}, {"initial_host": low},
            {"admitted_elapsed_seconds": .1}, {"admitted_elapsed_seconds": 301},
            {"admitted_elapsed_seconds": .65},  # before the second readmission at dispatch + .8
            {"initial_host": elevated}, {"initial_host": dict(enough, headroom_bytes=40*1024**3)},
            {"admission_refusals": []},
            {"admission_refusals": [dict(first, host=enough), second]},
            {"admission_refusals": [first, dict(second, reason="host-headroom")]},
            {"admission_refusals": [dict(first, host=dict(low, pressure=True)), second]},
            {"admission_refusals": [first, dict(second, host=dict(elevated, headroom_bytes=-1))]},
            {"admission_refusals": [first, dict(second, host=dict(elevated, pressure=3))]},
            {"admission_refusals": [second, first]},
            {"admission_refusals": [dict(first, elapsed_seconds=-1), second]},
            {"admission_refusals": [first, dict(second, elapsed_seconds=301)]},
            {"admission_refusals": [first, dict(second, elapsed_seconds=30)]},  # after the active sample
            {"admission_refusals": None},
        ]:
            with self.subTest(changed=changed):
                path.write_text(json.dumps(dict(good, **changed)))
                with self.assertRaises(ValueError):
                    telemetry.validate(self.dir, self.protocol, self.inputs)
