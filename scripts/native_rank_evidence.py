"""Recompute experimental Windows rank bounds from the original process evidence."""

import hashlib
import json
import math
from pathlib import Path
import re
import subprocess


PROTOCOL = "windows-native-rank-experiment-v2"
SHORT_BUDGET_PROTOCOL = "windows-native-rank-short-budget-v3"
RESULT = "experimental-rank-result.json"
SHORT_BUDGET_RESULT = "experimental-short-budget-result.json"
RULES = Path(__file__).with_name("native_performance_rows.jq")
RULE_BYTES = RULES.read_bytes()
VERIFIER_DIGEST = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _same(left, right):
    # JSON Boolean and integer types must not compare equal.
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(right, sort_keys=True, allow_nan=False)


def row_bounds(jq, scenario, pairs, planned, *, short_budget=False, timing_bounds=False, same_source=False):
    """Use both real order strata and the full comparison's metric directions."""
    query = RULE_BYTES.decode("utf-8") + '''
      . as $row
      | def missing($mode; $data):
          ($row.planned[$mode] / 2) as $target
          | if $row.short_budget then
              ["reference-candidate", "candidate-reference"]
              | map(. as $order | {key: ., value: ($target - ([$data[] | select(.order == $order)] | length))})
              | from_entries
            else $target - ($data|length)/2 end;
      def bound(limit):
        ($row.pairs | with_entries(.value = (missing(.key; .value) | native_order_padding(limit)))) as $unseen
        | native_row_with_unseen($row; true; null; $unseen)
        | . as $result | [.gated_metrics[] | {key: ., value: ($result[.] | if isinfinite then null else . end)}]
        | from_entries;
      def look($mode; $drop):
        ($row.pairs[$mode] | .[:length-$drop]) as $data
        | if ([$data[].order] | unique | length) < 2 then
              if $row.timing_bounds then {decision:"continue"} else {monitor:true} end
          else ($row | .pairs = ({normal:[], allocation:[]} | .[$mode]=$data))
          | if $row.timing_bounds then native_timing_prefix($mode; missing($mode; $data); $row.control)
            else native_prefix_check($mode; missing($mode; $data)) end end;
      [bound(0), bound(infinite), native_regression_limit,
       (["normal","allocation"] | map(. as $m | {key:$m, value:{current:look($m;0),previous:look($m;if $row.short_budget then 1 else 2 end)}})
                                | from_entries)]'''
    run = subprocess.run([str(jq), "-c", query],
                         input=json.dumps({"scenario": scenario, "pairs": pairs, "planned": planned,
                                           "short_budget": short_budget, "timing_bounds": timing_bounds, "control": same_source}),
                         capture_output=True, text=True, check=True)
    lower, upper, limit, modes = json.loads(run.stdout)
    if (not lower or lower.keys() != upper.keys() or
            any(lower[k] is None or lower[k] < 0 or
                (upper[k] is not None and not lower[k] <= upper[k] < math.inf) for k in lower)):
        raise ValueError(f"invalid computed rank bounds: {scenario}")
    return lower, upper, limit, modes


class _Raw:
    """Read each file once; bind its name and exact bytes into the row digest."""

    def __init__(self, raw):
        if raw.is_symlink() or not raw.is_dir():
            raise ValueError("missing or redirected raw evidence directory")
        self.raw = raw
        self.remaining = {p.name for p in raw.iterdir()}
        self.last_exit = None

    def read(self, name, hashes):
        path = self.raw / name
        if name not in self.remaining or path.is_symlink() or not path.is_file():
            raise ValueError(f"missing, duplicate or redirected raw evidence: {name}")
        self.remaining.remove(name)
        data = path.read_bytes()
        hashes[name] = _digest(data)
        return data


def _seal(hashes):
    return _digest(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode())


def _process(raw, capture, stem, hashes):
    counters = json.loads(raw.read(stem + ".counters.json", hashes))
    capture.validate_counters(counters)
    if raw.last_exit is not None and counters["CreationTime100ns"] < raw.last_exit:
        raise ValueError(f"process order disagrees with rank evidence: {stem}")
    raw.last_exit = counters["ExitTime100ns"]
    raw.read(stem + ".stderr", hashes)
    return raw.read(stem + ".stdout", hashes), counters


def _pairs(raw, capture, scenario, index, mode, maximum, hashes, short_budget):
    samples = capture.allocation_samples(scenario) if mode == "allocation" else (
        1024 if short_budget and scenario == "deterministic/budget" else 10000)
    config = "deterministic" if scenario.startswith("deterministic/") else "native"
    result = []
    for n in range(1, maximum + 1):
        suffix = f"{mode}-{index:02d}-{n:02d}"
        filename = f"pair-{suffix}.json"
        if filename not in raw.remaining:
            break
        pair = json.loads(raw.read(filename, hashes))
        order = "reference-candidate" if n % 2 else "candidate-reference"
        expected = {"order": order, "repetition": n}
        for role in order.split("-"):
            stem = role + "-" + suffix
            stdout, counters = _process(raw, capture, stem, hashes)
            value = json.loads(stdout)
            capture.validate_measurement(value, scenario, samples, mode)
            value.update(repetition=n, order=order, configuration=config)
            if mode == "normal":
                value.update(cpu_cycles=counters["QueryProcessCycleTime"], instructions_retired=None,
                             peak_working_set_bytes=counters["PeakWorkingSetSize"],
                             peak_commit_bytes=counters["PeakPagefileUsage"], windows_process_counters=counters)
            else:
                profile = json.loads(raw.read(stem + ".dhat.json", hashes))
                if profile.get("dhatFileVersion") != 2 or not isinstance(profile.get("pps"), list):
                    raise ValueError(f"malformed DHAT profile: {stem}")
            expected[role] = value
        if not _same(pair, expected):
            raise ValueError(f"pair differs from original process measurements: {filename}")
        result.append(pair)
    if not short_budget and len(result) % 2:
        raise ValueError(f"unbalanced {mode} pairs: {scenario}")
    return result


def _check_cohort(capture, cohort, source, source_hash):
    """Resolve repeated source identities against the build, never against each other alone."""
    root = capture.ROOT / "crates/rca-tokio" / "benches"
    hashes = (capture.sha256(root / "qualification.rs"), capture.sha256(root / "qualification/shutdown.rs"),
              capture.sha256(capture.MANIFEST), capture.sha256(Path(capture.__file__)), source_hash)
    expected = dict(zip(("qualification_source_sha256", "qualification_module_sha256", "scenario_manifest_sha256",
                         "qualification_script_sha256", "source_build_sha256"), hashes, strict=True))
    for role in ("candidate", "reference"):
        for field in ("tree", "lock_sha256", "manifest_sha256", "original_harness_sha256"):
            key = "source_tree" if field == "tree" else field
            expected[f"{role}_{key}"] = source[role][field]
    expected.update(compiler=source["toolchain"]["rustc"], cargo=source["toolchain"]["cargo"],
                    rustc_commit=source["toolchain"]["rustc_commit"], system="Windows",
                    configuration=capture.CONFIGURATION, protocol_sha256=_digest(("\n".join(hashes) + "\n").encode()))
    if (not re.fullmatch("[0-9a-f]{64}", cohort["id"])
            or any(cohort.get(key) != value for key, value in expected.items())
            or hashes[:3] != (source["harness_sha256"], source["harness_module_sha256"], source["scenario_manifest_sha256"])):
        raise ValueError("rank cohort source identity differs")


def _inputs(output, capture, short_budget=False):
    data = (output / "inputs.json").read_bytes()
    inputs = json.loads(data)
    if inputs.get("protocol") == "windows-native-rank-experiment-v1":
        raise ValueError("legacy point-estimate receipt: replay using its original controller; it cannot qualify this method")
    source_bytes = (output / "source-build.json").read_bytes()
    source = json.loads(source_bytes)
    capture.validate_metadata(source)
    scenarios = capture.load_scenarios()
    meta = inputs["metadata"]
    cohort = meta["cohort"]
    method = meta["method"]
    _check_cohort(capture, cohort, source, _digest(source_bytes))
    if (inputs.get("protocol") != (SHORT_BUDGET_PROTOCOL if short_budget else PROTOCOL)
            or inputs["scenarios"] != scenarios
            or inputs.get("rank_rules_sha256") != _digest(RULE_BYTES)
            or inputs.get("rank_verifier_sha256") != VERIFIER_DIGEST
            or not _same(meta["source_build"], source)
            or meta["source_build_sha256"] != _digest(source_bytes)
            or meta["resource_provider"] != capture.PROVIDER or meta["system"] != "Windows"
            or any(meta[field] != cohort[field] for field in ("compiler", "cargo", "rustc_commit"))
            or meta["configuration"] != capture.CONFIGURATION
            or method["aggregation"] != "geometric mean of order-stratified paired medians"
            or (not short_budget and (method.get("timing_decision") != capture.TIMING_DECISION
                                      or method.get("timing_rules_sha256") != _digest(RULE_BYTES)))
            or not _same(method["normal_repetitions"], 42)
            or not _same(method["allocation_repetitions"], 6)
            or not _same(method["normal_repetition_overrides"], {"deterministic/budget": 10})
            or ("normal_sample_overrides" in method) != short_budget
            or (short_budget and not _same(method["normal_sample_overrides"], {"deterministic/budget": 1024}))
            or method["pair"] != {f"{r}_revision": source[r]["revision"] for r in ("candidate", "reference")}):
        raise ValueError("capture method, source or enrolment differs from the experimental protocol")
    binaries = meta["binaries"]
    if (binaries.keys() != source["binaries"].keys()
            or len({v["path"] for v in binaries.values() if v["path"]}) != len(binaries)
            or any(v["sha256"] != source["binaries"][k]["sha256"] for k, v in binaries.items())):
        raise ValueError("binary identities disagree with the source/build receipt")
    return scenarios, _digest(data), _digest(source_bytes), source["candidate"]["revision"] == source["reference"]["revision"]


def build_rank_result(output, capture, jq, *, short_budget=False):
    """Rebuild the decision; do not manufacture a release receipt or point estimates."""
    output = Path(output)
    other_result = RESULT if short_budget else SHORT_BUDGET_RESULT
    if any((output / name).exists() for name in ("failure.json", "complete.json", "candidate.json", "reference.json", other_result)):
        raise ValueError("failed or canonical output is not experimental rank evidence")
    scenarios, inputs_hash, source_hash, same_source = _inputs(output, capture, short_budget)
    raw = _Raw(output / "raw")
    listed = {}
    list_exits = []
    for key, (_, config, _) in capture.BINARY_ROLES.items():
        raw.last_exit = None  # Supplied binaries can be listed in any order.
        stdout, counters = _process(raw, capture, key + "-list", listed)
        list_exits.append(counters["ExitTime100ns"])
        expected = scenarios if config == "deterministic" else [s for s in scenarios if not s.startswith("deterministic/")]
        if stdout.decode("utf-8").splitlines() != expected:
            raise ValueError(f"binary workload list differs: {key}")
    raw.last_exit = max(list_exits)
    result = {"protocol": SHORT_BUDGET_PROTOCOL if short_budget else PROTOCOL,
              "qualification": False, "numerical_decision": "pass",
              "inputs_sha256": inputs_hash, "source_build_sha256": source_hash,
              "list_evidence_sha256": _seal(listed), "rows": []}
    if not short_budget:
        result["reference_mode"] = "first-release-enrolment" if same_source else "release-comparison"
    proof_path = output / ("prefix-rejection.json" if short_budget else "prefix-decision.json")
    wrong_proof = output / ("prefix-decision.json" if short_budget else "prefix-rejection.json")
    if proof_path.is_symlink() or wrong_proof.exists() or wrong_proof.is_symlink():
        raise ValueError("unexpected or redirected prefix evidence")
    proof = json.loads(proof_path.read_bytes()) if proof_path.exists() else None
    if proof_path.exists() and (not isinstance(proof, dict) or type(proof.get("row_index")) is not int or
                                not 0 <= proof["row_index"] < len(scenarios) or proof.get("mode") not in ("normal", "allocation")):
        raise ValueError("invalid prefix rejection row or mode")
    for index, scenario in enumerate(scenarios):
        hashes = {}
        planned = {"normal": 10 if scenario == "deterministic/budget" else 42, "allocation": 6}
        pairs = {mode: _pairs(raw, capture, scenario, index, mode, maximum, hashes, short_budget)
                 for mode, maximum in planned.items()}
        observed = {mode: len(data) for mode, data in pairs.items()}
        rejected = proof is not None and index == proof["row_index"]
        required = ("normal",) if rejected and proof["mode"] == "normal" else planned.keys()
        if any(observed[mode] < 2 for mode in required):
            raise ValueError(f"missing both real run orders: {scenario}")
        lower, upper, limit, modes = row_bounds(jq, scenario, pairs, planned, short_budget=short_budget,
                                                timing_bounds=not short_budget, same_source=same_source)
        for mode in required:
            previous = modes[mode]["previous"]
            if (previous != {"monitor": True} if short_budget else previous["decision"] != "continue"):
                raise ValueError(f"observations continued beyond a decisive prefix: {scenario}/{mode}")
        row = {"scenario": scenario, "observed_pairs": observed, "planned_pairs": planned,
               "raw_sha256": _seal(hashes)}
        if short_budget:
            row.update(lower_bounds=lower, upper_bounds=upper)
        else:
            row.update(possible_final_point_bounds={"lower": lower, "upper": upper},
                       mode_decisions={mode: modes[mode]["current"] for mode in required})
        result["rows"].append(row)
        if rejected:
            verdict = modes[proof["mode"]]["current"]
            failed = verdict.get("lower_bounds", {})
            missing = {k: (planned[k] - observed[k]) // 2 for k in planned}
            if short_budget:
                missing = {key: {order: maximum // 2 - sum(pair["order"] == order for pair in pairs[key])
                                 for order in ("reference-candidate", "candidate-reference")}
                           for key, maximum in planned.items()}
            expected_proof = {"complete": False, "scenario": scenario, "row_index": index,
                              "mode": proof["mode"],
                              "regression_limit": limit, "planned_pairs": planned,
                              "observed_pairs": observed, "missing_per_order": missing,
                              "row_rules_sha256": _digest(RULE_BYTES),
                              "inputs_sha256": inputs_hash,
                              "pair_sha256": {"raw/" + k: h for k, h in hashes.items() if k.startswith("pair-")}}
            if short_budget:
                expected_proof.update(method="zero-filled order-stratified paired medians", lower_bounds=failed)
                stopped = bool(failed)
                decision = "reject"
                normal_pass = modes["normal"]["current"] == {"monitor": False}
            else:
                expected_proof.update(method=capture.TIMING_DECISION, verdict=verdict)
                stopped = verdict["decision"] in ("regression", "inconclusive")
                decision = "reject" if verdict["decision"] == "regression" else verdict["decision"]
                normal_pass = modes["normal"]["current"]["decision"] == "pass"
            if (not stopped or not _same(proof, expected_proof)
                    or (proof["mode"] == "allocation" and not normal_pass)
                    or (proof["mode"] == "normal" and observed["allocation"] != 0)):
                raise ValueError(f"invalid or reversible prefix decision: {scenario}")
            result["numerical_decision"] = decision
            result["prefix_rejection_sha256" if short_budget else "prefix_decision_sha256"] = capture.sha256(proof_path)
            break
        if not short_budget and any(modes[mode]["current"]["decision"] != "pass" for mode in required):
            raise ValueError(f"timing evidence does not establish a numerical pass: {scenario}")
        if any(v is None or v > limit for v in upper.values()):
            raise ValueError(f"upper bounds do not establish a numerical pass: {scenario}")
    if raw.remaining:
        raise ValueError(f"unexpected or discontinuous raw evidence: {min(raw.remaining)}")
    if capture.sha256(RULES) != _digest(RULE_BYTES) or capture.sha256(Path(__file__)) != VERIFIER_DIGEST:
        raise ValueError("rank verifier or numerical rules changed during replay")
    return result


def verify_rank_result(output, capture, jq, *, short_budget=False):
    """Require exact agreement with the stored experimental certificate."""
    result = build_rank_result(output, capture, jq, short_budget=short_budget)
    report = Path(output) / (SHORT_BUDGET_RESULT if short_budget else RESULT)
    if not _same(result, json.loads(report.read_bytes())):
        raise ValueError("stored rank decision differs from recomputed evidence")
    return result
