"""Replay the original Mac process and host samples for first-release qualification."""

import heapq
import itertools
import json
import math
import re
from datetime import datetime
from pathlib import Path

import composition_performance as evidence


def _events(path):
    """Stream process snapshots; a complete journal need not fit in memory."""
    last = -1
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            stamp = event["monotonic"]
            if (event["phase"] in {"start", "finish"}) != (path.name == "processes.jsonl"):
                raise ValueError(f"event belongs to a different journal: {path.name}")
            if (type(stamp) not in (float, int) or not math.isfinite(stamp) or stamp < 0 or stamp < last
                    or not evidence._TIMESTAMP.fullmatch(event["recorded_at"])):
                raise ValueError(f"invalid or reordered clock in {path.name}")
            datetime.fromisoformat(event["recorded_at"].replace("Z", "+00:00"))
            last = stamp
            yield event


def _commands(protocol, stage, inputs, source, exe, resources_only):
    """Yield the frozen process order, plus the boundary before each block."""
    build = source.parent
    raw = (None, "absolute-capture.txt", [
        str(Path(inputs["controller"]["root"]) / "scripts/capture-composition-performance.sh"),
        str(stage / "absolute-raw"), str(stage / "sources/subject.json"),
        "first-release-resources" if resources_only else "first-release-absolute"], str(build / "absolute"), None)
    if resources_only:
        yield raw
        return
    cargo = inputs["tools"]["cargo"]["path"]
    yield None, "builds/subject.txt", [cargo, "bench", "--locked", "-p", "rca-core", "--bench", "composition",
                                      "-j", "1", "--no-run", "--message-format=json"], str(build / "subject"), None
    yield None, "builds/subject-list.txt", [exe, "--list"], None, None
    for block in range(1, protocol["absolute_compatibility"]["runtime_observations_per_scenario"] + 1):
        name = f"block-{block:02d}"
        block_admission = name
        for scenario in protocol["runtime"]["gated_scenarios"]:
            rel = f"paired/subject/runtime/{scenario.replace('/', '__')}/{name}.txt"
            yield block_admission, rel, [exe, "--bench", "--exact", "composition::" + scenario.replace("/", "::")], None, None
            block_admission = None
        for fixture in protocol["compile"]["fixtures"]:
            target = build / f"compile-{fixture}-{block:02d}-subject"
            yield None, f"paired/subject/compile/{fixture}/{name}.txt", [
                cargo, "check", "--manifest-path", str(source / "benches/compile/Cargo.toml"),
                "-p", f"rca-compile-{fixture}", "--locked", "-j", "1"], str(target), "0"
    yield raw


def _sample(event, phase, protocol, pid, *, admission=False):
    """Replay admission, including rejected hot samples before work starts."""
    active = phase.startswith("during:")
    if event.get("phase") != phase or event.get("active") is not active:
        raise ValueError(f"missing, extra, or out-of-order host sample: expected {phase}")
    cpu = None if active else evidence.parse_cpu_used_percent(event["top"])
    load = evidence.parse_load_average_1m(event["load"])
    admitted = evidence.validate_quiescence_sample(
        protocol, cpu_used_percent=0 if active else cpu, load_average_1m=load,
        thermal_text=event["thermal_history"], process_snapshot=event["process_snapshot"], own_pid=pid)
    if (event["cpu_used_percent"] != cpu or event["load_average_1m"] != load
            or (active and event["top"] != "") or event["competing_processes"] != admitted["competing_processes"]):
        raise ValueError("reported host state differs from sampled counters or processes")
    if (admission and event["passed"] is False and event["thermal_state"] in {"1", "2", "3"}
            and event.get("error") == "current thermal state is not nominal"):
        return False
    if event["passed"] is not True or event["thermal_state"] != "0" or "error" in event:
        raise ValueError(f"invalid or failed host sample: {phase}")
    return True


def _memory_admission(receipt, memory_bytes, dispatch, active, readmits):
    """Distinguish waiting for safe memory before launch from retrying a measurement."""
    minimum = receipt["memory_limit_bytes"] + receipt["host_reserve_bytes"]

    def reason(sample):
        # The live watchdog imports POSIX-only APIs. Replay these two recorded
        # counters without importing a native watchdog or probing the current host.
        pressure, headroom = sample["pressure"], sample["headroom_bytes"]
        if (type(pressure) is not int or pressure not in (1, 2, 4)
                or type(headroom) is not int or not 0 <= headroom <= memory_bytes):
            raise ValueError("invalid recorded memory pressure or headroom")
        if pressure != 1:
            return "memory-pressure"
        return "host-headroom" if headroom < minimum else None

    refusals = receipt["admission_refusals"]
    admitted = receipt["admitted_elapsed_seconds"]
    origin = receipt["admission_started_monotonic"]
    limit = evidence.FIRST_RELEASE_MEMORY_ADMISSION_SECONDS
    if (receipt["admission_wait_seconds"] != limit or not isinstance(refusals, list)
            or type(origin) not in (int, float) or not dispatch <= origin <= active
            or type(admitted) not in (int, float) or not 0 <= admitted <= limit or origin + admitted > active
            or reason(receipt["initial_host"])):
        raise ValueError("missing, late, or unsafe prelaunch admission")
    previous = None
    for refusal, readmit in zip(refusals, readmits, strict=True):
        elapsed = refusal["elapsed_seconds"]
        expected = reason(refusal["host"])
        if (not expected or refusal["reason"] != expected or type(elapsed) not in (int, float)
                or not 0 <= elapsed <= admitted or not origin + elapsed < readmit <= origin + admitted
                or (previous is not None and origin + elapsed <= previous)):
            raise ValueError("invalid prelaunch refusal or time")
        previous = readmit


def validate(directory, protocol, inputs, *, resources_only=False):
    """Check every scheduled command and the host samples surrounding its run."""
    try:
        _validate(Path(directory), protocol, inputs, resources_only)
    except (KeyError, TypeError, StopIteration, OSError) as error:
        raise ValueError(f"incomplete first-release telemetry: {error}") from error


def _validate(directory, protocol, inputs, resources_only):
    trace = directory.parent / "telemetry"
    pid = inputs["monitor_pid"]
    if type(pid) is not int or pid <= 0:
        raise ValueError("invalid monitor PID")
    source = Path(json.loads((directory / "sources/subject.json").read_text())["root"])
    if not source.is_absolute() or ".." in source.parts or source.name != "source-subject":
        raise ValueError("invalid staged source root")
    executable = None
    if not resources_only:
        products = []
        for line in (directory / "builds/subject.txt").read_text().splitlines():
            if line.startswith("{"):
                item = json.loads(line)
                if (item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == "composition"
                        and item.get("executable")):
                    products.append(Path(item["executable"]))
        if (len(products) != 1 or ".." in products[0].parts or not products[0].is_relative_to(source.parent / "subject")):
            raise ValueError("composition executable does not belong to the staged build")
        executable = str(products[0])
    processes = _events(trace / "processes.jsonl")
    first = next(processes)
    # A successful capture renames its .incomplete tree. Recover the original
    # stage without depending on the location or filesystem of the replay.
    stage = Path(first["destination"]).parent
    if not resources_only:
        stage = stage.parent
    if (not stage.is_absolute() or ".." in stage.parts or stage.name != "candidate"
            or not stage.parent.name.endswith(".incomplete")):
        raise ValueError("invalid original capture destination")
    events = heapq.merge(_events(trace / "telemetry.jsonl"), itertools.chain((first,), processes),
                         key=lambda row: row["monotonic"])

    def admit(phase):
        while True:
            event = next(events)
            if _sample(event, phase, protocol, pid, admission=True):
                return event["monotonic"]

    admit("initial")
    counters = set()
    physical_memory = int(inputs["host"]["identity"]["memory_bytes"])
    guard_hash = inputs["input_hashes"][str(Path(inputs["controller"]["root"]) / "scripts/guard_cargo_memory.py")]
    for block, rel, command, target, incremental in _commands(protocol, stage, inputs, source, executable, resources_only):
        if block is not None:
            admit(block)
        transcript = directory / rel
        name = transcript.name
        admit("before:" + name)
        start = next(events)
        full = start["command"]
        if (start["phase"] != "start" or start["destination"] != str(stage / rel) or start["cwd"] != str(source)
                or start["target"] != target or start["incremental"] != incremental
                or start.get("build_dir") != (target if incremental == "0" else None)
                or full[:3] != ["/usr/bin/time", "-lp", "-o"] or full[4:] != command):
            raise ValueError(f"different command, source, target, or block: {rel}")
        counter = Path(full[3])
        if (counter.parent != stage.parent / "telemetry" or not re.fullmatch(r"counter-[0-9]+\.txt", counter.name)
                or counter.name in counters):
            raise ValueError(f"invalid or shared counter destination: {rel}")
        counters.add(counter.name)
        evidence.validate_memory_watchdog_receipt(transcript, guard_hash, inputs["memory_limit_bytes"])
        receipt = json.loads(transcript.with_suffix(".memory.json").read_text())
        readmits = [admit("readmit:" + name) for _ in receipt["admission_refusals"]]
        active = next(events)
        _sample(active, "during:" + name, protocol, pid)
        _memory_admission(receipt, physical_memory, start["monotonic"], active["monotonic"], readmits)
        finish = next(events)
        while finish["phase"] == "during:" + name:
            _sample(finish, "during:" + name, protocol, pid)
            finish = next(events)
        if (finish["phase"] != "finish" or finish["destination"] != str(stage / rel)
                or type(finish["returncode"]) is not int or finish["returncode"] != 0
                or finish["watchdog_reason"] != "command-exited"):
            raise ValueError(f"missing successful guarded process finish: {rel}")
        _sample(next(events), "after:" + name, protocol, pid)
        if evidence.parse_darwin_time((trace / counter.name).read_text()) != json.loads(
                transcript.with_suffix(".resources.json").read_text()):
            raise ValueError(f"timing report differs from original counters: {rel}")
    final = next(events)
    if (final["phase"] != "final-host" or final["host"]["identity"] != inputs["host"]["identity"]
            or next(events, None) is not None or counters != {p.name for p in trace.glob("counter-*.txt")}):
        raise ValueError("unexpected host, commands, or counters at end of qualification")
