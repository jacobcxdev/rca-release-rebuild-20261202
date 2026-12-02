"""Experimental decisions over real Windows timing prefixes; not a release qualifier.

The default bounds enclose the final statistic over the signed workload schedule.
Only the depth-16 effect-map workload uses 64 blocks. The other workloads and all
absolute bounds retain their original 20-block schedules.
"""

import math
import statistics

import composition_performance as evidence


def _json_bounds(lower, upper):
    """Use null for an unbounded supremum so every receipt is valid JSON."""
    return [lower, upper if math.isfinite(upper) else None]


def _decision(states):
    if not states or any(state not in ("pass", "fail", "inconclusive", "continue") for state in states):
        raise ValueError("missing or invalid timing gate decision")
    return next((state for state in ("fail", "inconclusive", "continue") if state in states), "pass")


def _rank_range(observed, size, rank):
    """Bounds on a final one-based rank when all remaining values are unknown."""
    missing = size - len(observed)
    return (observed[rank - missing - 1] if rank > missing else 0.,
            observed[rank - 1] if rank <= len(observed) else math.inf)


def _relative(pairs, direction, protocol, *, single_look=False, two_look=False, repeatability=False,
              depth_precision=False):
    orders = evidence._paired_ratios(pairs, direction, protocol, len(pairs), two_look=two_look,
                                     depth_precision=depth_precision)
    confidence = protocol["confidence"]
    size = evidence.DEPTH_ORDER_OBSERVATIONS if depth_precision else confidence["observations_per_stratum"]
    upper_rank = evidence.DEPTH_UPPER_RANK if depth_precision else confidence["upper_order_statistic_rank"]
    lower, upper = [], []
    lower_rank_min, lower_rank_max = [], []
    for ratios in orders.values():
        if any(not math.isfinite(ratio) or ratio <= 0 for ratio in ratios):
            raise ValueError("relative timing ratios must be finite and positive")
        if two_look:
            # Final statistic per order: min(max(first seven), rank 11 of
            # first twelve). Its extremes set all missing ratios to 0 or infinity.
            first = max(ratios[:7], default=0.)
            observed = sorted(ratios)
            lower.append(min(first, observed[-2] if len(observed) >= 2 else 0.))
            upper.append(min(first if len(observed) >= 7 else math.inf,
                             observed[10] if len(observed) >= 11 else math.inf))
            continue
        if single_look:
            # One preselected one-sided limit for each median. Do not search
            # later observations for a more favourable set of seven.
            upper.append(max(ratios[:7]) if len(ratios) >= 7 else math.inf)
            continue
        observed = sorted(ratios)
        lo, hi = _rank_range(observed, size, upper_rank)
        lower.append(lo)
        upper.append(hi)
        lo, hi = _rank_range(observed, size, size + 1 - upper_rank)
        lower_rank_min.append(lo)
        lower_rank_max.append(hi)
    hi = math.sqrt(math.prod(upper))
    if single_look:
        if all(map(math.isfinite, upper)) and not math.isfinite(hi):
            raise ValueError("single-look relative timing statistic overflowed")
        limit = protocol["regression_limit"]
        state = "continue" if not math.isfinite(hi) else "pass" if hi <= limit else "inconclusive"
        return {"decision": state, "single_look_upper": hi if math.isfinite(hi) else None,
                "regression_limit": limit}
    lo = math.sqrt(math.prod(lower))
    if not math.isfinite(lo) or (all(map(math.isfinite, upper)) and not math.isfinite(hi)):
        raise ValueError("relative timing statistic overflowed")
    limit = protocol["regression_limit"]
    if two_look:
        return {"decision": "inconclusive" if lo > limit else "pass" if hi <= limit else "continue",
                "two_look_upper_bounds": _json_bounds(lo, hi), "regression_limit": limit}
    min_lower = math.sqrt(math.prod(lower_rank_min))
    max_lower = math.sqrt(math.prod(lower_rank_max))
    if not math.isfinite(min_lower) or (all(map(math.isfinite, lower_rank_max)) and not math.isfinite(max_lower)):
        raise ValueError("relative timing statistic overflowed")
    # All possible intervals must fit inside the band to pass, or lie wholly
    # outside one side to confirm a shift. Only independent builds of the same
    # source need a floor. An overlap that no completion can resolve is inconclusive.
    floor = 1 / limit if repeatability else 0.
    if hi <= limit and min_lower >= floor:
        decision = "pass"
    elif min_lower > limit or hi < floor:
        decision = "fail"
    elif (lo > limit or max_lower < floor) and max_lower <= limit and lo >= floor:
        decision = "inconclusive"
    else:
        decision = "continue"
    return {"decision": decision, "comparison": "repeatability" if repeatability else "non-regression",
            "final_lower_bound": _json_bounds(min_lower, max_lower),
            "final_upper_bound": _json_bounds(lo, hi), "regression_limit": limit}


def _median_bounds(pairs):
    values = sorted(row["subject"] for row in pairs)
    # The frozen absolute statistic is the arithmetic midpoint of ranks 10 and
    # 11. Each unseen value may shift an observed rank by at most one; index
    # those two ranks directly, without adding observations to either arm.
    missing = 20 - len(values)
    lo = statistics.median(values[i-missing] if i >= missing else 0. for i in (9, 10))
    hi = statistics.median(values[i] if i < len(values) else math.inf for i in (9, 10))
    if not math.isfinite(lo) or (len(values) >= 11 and not math.isfinite(hi)):
        raise ValueError("absolute timing median overflowed")
    return lo, hi


def timing_gate_bounds(aa_pairs, candidate_pairs, direction, protocol, *, single_look=False, two_look=False,
                       enrolment=False, depth_precision=False):
    """Score two real prefixes with the selected relative rule and the original absolute gate."""
    confidence = protocol["confidence"]
    if (single_look and two_look) or (depth_precision and (single_look or two_look)):
        raise ValueError("select either the single-look, the two-look or the fixed-rank method")
    if (protocol.get("method_version") != evidence.WINDOWS_V6_METHOD
            or confidence.get("observations_per_stratum") != 10
            or confidence.get("upper_order_statistic_rank") != 9
            or protocol.get("regression_limit") != evidence.REGRESSION_LIMIT
            or direction not in ("minimum", "maximum")
            or not 1 <= len(aa_pairs) == len(candidate_pairs) <= (
                2 * evidence.DEPTH_ORDER_OBSERVATIONS if depth_precision else 24 if two_look else 20)):
        raise ValueError("timing bounds require the Windows v6 rules and matched mode prefixes")

    aa = _relative(aa_pairs, direction, protocol, single_look=single_look, two_look=two_look,
                   repeatability=True, depth_precision=depth_precision)
    candidate = _relative(candidate_pairs, direction, protocol, single_look=single_look, two_look=two_look,
                          repeatability=enrolment, depth_precision=depth_precision)
    ref_lo, ref_hi = _median_bounds(aa_pairs[:20])
    lo, hi = _median_bounds(candidate_pairs[:20])
    # Match seal_reference and _passes operation-for-operation, including which
    # operand is multiplied/divided. Ratio comparisons can round differently.
    factor = protocol["regression_limit"]
    if direction == "maximum":
        budget_lo, budget_hi = ref_lo * factor, ref_hi * factor
        passed, failed = hi <= budget_lo, lo > budget_hi
    else:
        budget_lo, budget_hi = ref_lo / factor, ref_hi / factor
        passed, failed = lo >= budget_hi, hi < budget_lo
    if not math.isfinite(budget_lo) or (math.isfinite(ref_hi) and not math.isfinite(budget_hi)):
        raise ValueError("absolute timing budget overflowed")
    absolute = {"decision": "pass" if passed else "fail" if failed else "continue",
                "direction": direction, "subject_median": _json_bounds(lo, hi),
                "reference_median": _json_bounds(ref_lo, ref_hi),
                "absolute_budget": _json_bounds(budget_lo, budget_hi)}
    # The A/A absolute report uses the very same reference-b median on both
    # sides, not an independent draw from its envelope. Its paired gate remains.
    decision = _decision([aa["decision"], candidate["decision"], absolute["decision"]])
    if not (single_look or two_look):
        if aa["decision"] in ("fail", "inconclusive") or (enrolment and candidate["decision"] == "fail"):
            decision = "inconclusive"
        elif aa["decision"] == "continue" and decision == "fail":
            decision = "continue"  # Establish control repeatability before attributing a slowdown.
    return {"decision": decision,
            "relative_aa": aa, "relative_candidate": candidate, "absolute_candidate": absolute,
            "absolute_aa": {"decision": "pass", "same_reference_subject": True}}


def timing_decisions(directory, protocol, budget_path, counts_by_workload, seals, *, single_look=False, two_look=False,
                     depth_precision=False):
    """Return each workload's joint decision; only 'continue' requests another real block.

    The collector starts all thirteen workloads and advances both comparison modes
    in the frozen order. Retired workload data remains present and verified.
    """
    from composition_timing_inputs import load_timing_prefixes

    if (single_look and two_look) or (depth_precision and (single_look or two_look)):
        raise ValueError("select either the single-look, the two-look or the fixed-rank method")
    prefixes, reference_kind = load_timing_prefixes(directory, protocol, budget_path, counts_by_workload,
                                                    seals, two_look=two_look, depth_precision=depth_precision)
    result = {}
    for workload, rows in prefixes.items():
        options = dict(single_look=single_look, two_look=two_look, enrolment=reference_kind == "first-release-enrolment",
                       depth_precision=depth_precision and workload == evidence.DEPTH_WORKLOAD)
        gates = []
        for row, aa, candidate in rows:
            direction = evidence._direction(row)
            proof = timing_gate_bounds(aa, candidate, direction, protocol, **options)
            gates.append({"scenario": row["scenario"], "measured_statistic": row["measured_statistic"],
                          **proof})
        decision = _decision([gate["decision"] for gate in gates])
        # Replay the first stopping point. A later absolute failure, for example,
        # cannot replace an earlier inconclusive timing result.
        for n in range(1, counts_by_workload[workload]):
            previous = [
                timing_gate_bounds(aa[:n], candidate[:n], evidence._direction(row), protocol, **options)["decision"]
                for row, aa, candidate in rows
            ]
            if _decision(previous) != "continue":
                raise ValueError(f"timing workload continued after its decision: {workload}")
        if decision in ("fail", "inconclusive") and counts_by_workload[workload] < max(counts_by_workload.values()):
            raise ValueError(f"timing capture continued after a terminal workload: {workload}")
        if decision == "continue" and counts_by_workload[workload] < max(counts_by_workload.values()):
            raise ValueError(f"workload retired before its verdict was fixed: {workload}")
        result[workload] = {"decision": decision, "blocks": counts_by_workload[workload], "gates": gates}
    return result
