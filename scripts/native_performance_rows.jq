# Shared numerical gates only. Release acceptance also needs full cohort validation.
def native_regression_limit: 1.10;

def median:
  sort as $values
  | ($values | length) as $count
  | if ($count % 2) == 1 then
      $values[$count / 2 | floor]
    else
      (($values[$count / 2 - 1] + $values[$count / 2]) / 2)
    end;
def stratified_ratio($pairs; metric):
  def order_median($order):
    ($pairs.unseen | if type == "array" then . else .[$order] end) as $padding
    | ([$pairs.observed[] | select(.order == $order) | metric] + $padding) | median;
  order_median("reference-candidate") as $ab
  | order_median("candidate-reference") as $ba
  | (($ab * $ba) | sqrt);
def gated_metrics:
  ["median_ratio", "p99_ratio", "throughput_ratio", "allocation_ratio",
   "allocated_bytes_ratio", "peak_memory_ratio", "resident_memory_ratio",
   "cpu_cycles_ratio", "task_wakes_ratio"];
def scenario_gated_metrics:
  if (.scenario == "shutdown/abortive/live/1"
      or .scenario == "shutdown/abortive/live/8"
      or .scenario == "shutdown/abortive/burst/8"
      or .scenario == "shutdown/abortive/burst/64")
  then ["peak_memory_ratio", "resident_memory_ratio"]
  elif .scenario == "shutdown/abortive"
  then gated_metrics - ["peak_memory_ratio", "resident_memory_ratio"]
  else gated_metrics
  end;
def accepted($candidate; $comparison):
  $comparison.rationale_id != null
  and any($candidate.accepted_regressions[]?;
    .id == $comparison.rationale_id
    and .scenario == $comparison.scenario
    and (.review | type == "string" and test("\\S"))
    and (.metrics | if type == "array" then
      length > 0 and ((. - gated_metrics) | length == 0)
      else false end)
    and (($comparison.regressed_metrics - .metrics) | length == 0)
  );

# Bounds substitute limits for the missing ratios in each order. The completed
# comparator never pads either order.
def native_row_with_unseen($after; $windows; $candidate; $unseen):
  ($after | .pairs |= with_entries(. as $mode | .value =
    {observed: $mode.value, unseen: $unseen[$mode.key]})) as $after
  | {
    scenario: $after.scenario,
    median_ratio: stratified_ratio($after.pairs.normal;
      .candidate.latency_ns.p50 / .reference.latency_ns.p50),
    p99_ratio: stratified_ratio($after.pairs.normal;
      .candidate.latency_ns.p99 / .reference.latency_ns.p99),
    throughput_ratio: stratified_ratio($after.pairs.normal;
      .reference.throughput_per_second / .candidate.throughput_per_second),
    allocation_ratio: stratified_ratio($after.pairs.allocation;
      .candidate.allocations / .reference.allocations),
    allocated_bytes_ratio: stratified_ratio($after.pairs.allocation;
      .candidate.allocated_bytes / .reference.allocated_bytes),
    peak_memory_ratio: stratified_ratio($after.pairs.normal;
      if $windows then .candidate.peak_commit_bytes / .reference.peak_commit_bytes
      else .candidate.peak_memory_footprint_bytes / .reference.peak_memory_footprint_bytes end),
    resident_memory_ratio: stratified_ratio($after.pairs.normal;
      if $windows then .candidate.peak_working_set_bytes / .reference.peak_working_set_bytes
      else .candidate.peak_resident_bytes / .reference.peak_resident_bytes end),
    peak_live_heap_ratio: stratified_ratio($after.pairs.allocation;
      .candidate.peak_bytes / .reference.peak_bytes),
    cpu_cycles_ratio: stratified_ratio($after.pairs.normal;
      .candidate.cpu_cycles / .reference.cpu_cycles),
    task_wakes_ratio: stratified_ratio($after.pairs.normal;
      .candidate.task_wakes / .reference.task_wakes),
    rationale_id: ($after.rationale_id // null)
  }
  | .gated_metrics = scenario_gated_metrics
  | .diagnostic_metrics = (gated_metrics - .gated_metrics + ["peak_live_heap_ratio"])
  | .regressed_metrics = [
      .gated_metrics[] as $metric | select(.[$metric] > native_regression_limit) | $metric
    ]
  | .regressed = (.regressed_metrics | length > 0)
  | .accepted = (if .regressed then accepted($candidate; .) else false end);

def native_row_comparison($after; $windows; $candidate):
  native_row_with_unseen($after; $windows; $candidate; {normal: [], allocation: []});

# A fixed-count capture supplies one missing count for both orders. The
# short-budget experiment supplies the exact missing count for each order.
def native_order_padding(limit):
  if type == "number" then [range(.) | limit]
  else map_values([range(.) | limit]) end;

# The collector supplies validated alternating pairs in the active mode only.
# The inactive mode contributes zero to both checks; it is monitored separately.
def native_prefix_check($mode; $missing_per_order):
  . as $row
  | def bound(limit):
      ({normal: [0], allocation: [0]} | .[$mode] = ($missing_per_order | native_order_padding(limit))) as $unseen
      | native_row_with_unseen($row; true; null; $unseen);
  bound(0) as $lower
  | if $lower.regressed and ($lower.accepted | not) then
      {limit: native_regression_limit,
       lower_bounds: ([$lower.regressed_metrics[] | {key: ., value: $lower[.]}] | from_entries)}
    else {monitor: (bound(infinite) | .regressed and (.accepted | not))} end;

# Each observation is a fresh pair of processes. The operations within a
# process estimate its latency or throughput; they are not independent pairs.
def native_timing_metrics: ["median_ratio", "p99_ratio", "throughput_ratio"];
def native_timing_ratio($metric):
  (if $metric == "median_ratio" then [.candidate.latency_ns.p50, .reference.latency_ns.p50]
   elif $metric == "p99_ratio" then [.candidate.latency_ns.p99, .reference.latency_ns.p99]
   else [.reference.throughput_per_second, .candidate.throughput_per_second] end)
  | if all(.[]; type == "number" and isfinite and . > 0)
    then .[0] / .[1] else error("timing measurement must be positive and finite") end;

# Largest rank k with P(Binomial(n, 1/2) < k) <= 1/40. This bounds
# each order's median; adding the two error probabilities costs at most 5%.
def native_lower_rank($n):
  if $n == 5 then 1
  elif $n >= 6 and $n <= 21 then
    pow(2; $n) as $outcomes
    | reduce range(1; $n + 1) as $k
        ({rank: 0, count: 1, tail: 0};
         .tail += .count | if 40 * .tail <= $outcomes then .rank = $k else . end
         | .count = .count * ($n - $k + 1) / $k)
    | .rank
  else error("expected 5 to 21 independent launch pairs in each order") end;

def native_timing_bounds($pairs; $padding; $metric):
  def ratios($order):
    ([$pairs[] | select(.order == $order) | native_timing_ratio($metric)]
     + ($padding | if type == "array" then . else .[$order] end)) | sort;
  ratios("reference-candidate") as $ab | ratios("candidate-reference") as $ba
  | ($ab | length) as $n
  | if ($ba | length) != $n then error("timing decision requires balanced planned orders") else . end
  | native_lower_rank($n) as $k
  | [$ab[$k-1], $ba[$k-1]] as $low | [$ab[$n-$k], $ba[$n-$k]] as $high
  # With five pairs per order, an extreme has 1/32 one-sided error. Requiring
  # BOTH orders to clear the limit protects each direction without claiming
  # joint 95% coverage for two ranks. The result is not a two-sided 95% interval.
  | {pairs_per_order: $n, lower_rank: $k, upper_rank: ($n-$k+1),
     lower: (if $n == 5 then $low | min else ($low[0] * $low[1]) | sqrt end),
     upper: (if $n == 5 then $high | max else ($high[0] * $high[1]) | sqrt end)};

def native_row_v2($row; $windows; $candidate; $unseen; $test_timing; $same_source):
  if ($same_source | type) != "boolean" then error("expected verified same-source status") else . end
  | native_row_with_unseen($row; $windows; $candidate; $unseen)
  | .timing_bounds = (if $test_timing then
      [.gated_metrics[] as $m | select(native_timing_metrics | index($m))
       | {key: $m, value: native_timing_bounds($row.pairs.normal; $unseen.normal; $m)}] | from_entries
    else {} end)
  # When both roles have the same source, apparent speedups can expose an
  # unstable comparison too. Keep the old one-sided gates for other costs.
  | .below_control_metrics = [.timing_bounds | to_entries[]
      | select($same_source and .value.upper < 1 / native_regression_limit) | .key]
  | .regressed_metrics = ([.gated_metrics[] as $m
      | select((.timing_bounds[$m].lower // .[$m]) > native_regression_limit) | $m] + .below_control_metrics)
  | .inconclusive_metrics = [.timing_bounds | to_entries[]
      | select(.value.lower <= native_regression_limit
          and ($same_source == false or .value.upper >= 1 / native_regression_limit)
          and (.value.upper > native_regression_limit or ($same_source and .value.lower < 1 / native_regression_limit)))
      | .key]
  | .regressed = (.regressed_metrics | length > 0)
  | .accepted = (if .regressed and ($same_source == false or (.regressed_metrics - (.timing_bounds | keys)) == .regressed_metrics)
      then accepted($candidate; .) else false end)
  | .decision = (if .regressed and (.accepted | not) then "regression"
      elif .inconclusive_metrics != [] then "inconclusive" else "pass" end);

def native_row_comparison_v2($after; $windows; $candidate; $same_source):
  native_row_v2($after; $windows; $candidate; {normal: [], allocation: []}; true; $same_source);
def native_row_comparison_v2($after; $windows; $candidate):
  native_row_comparison_v2($after; $windows; $candidate; false);

# At any prefix, fill all remaining planned ranks first with zero, then with
# infinity. End early only if EVERY possible completion gives the same verdict.
# This does not introduce an additional statistical look or discard a slow run.
def native_timing_prefix($mode; $missing_per_order; $same_source):
  . as $row
  | if $mode != "normal" and $mode != "allocation" then error("unknown measurement mode") else . end
  | ($missing_per_order | if type == "number" then [., .]
     elif type == "object" and (keys == ["candidate-reference", "reference-candidate"]) then [.[]]
     else error("expected remaining pair counts for both orders") end) as $counts
  | if all($counts[]; type == "number" and . >= 0 and . <= 21 and floor == .)
    then . else error("invalid remaining pair count") end
  | def bound(limit):
      ({normal: [0], allocation: [0]} | .[$mode] = ($missing_per_order | native_order_padding(limit))) as $unseen
      | native_row_v2($row; true; null; $unseen; $mode == "normal"; $same_source);
  bound(0) as $low
  | (if $counts == [0, 0] then $low else bound(infinite) end) as $high
  | ($low.regressed_metrics - $low.below_control_metrics) as $above
  | $high.below_control_metrics as $below
  | (if $mode == "normal" and $counts == [0, 0] then
       {timing_bounds: ($low.timing_bounds | with_entries(.value.estimate = $low[.key]))}
     else {} end) as $measured
  | if ($above != [] or $below != []) then
      {decision: "regression", limit: native_regression_limit,
       lower_bounds: ([$above[] as $m | {key: $m, value: ($low.timing_bounds[$m].lower // $low[$m])}] | from_entries)}
      + (if $below == [] then {} else
          {upper_bounds: ([$below[] as $m | {key: $m, value: $high.timing_bounds[$m].upper}] | from_entries)} end)
      + $measured
    elif $counts == [0, 0] then
      {decision: $low.decision, limit: native_regression_limit, inconclusive_metrics: $low.inconclusive_metrics}
      + $measured
    elif $low.decision == "pass" and $high.decision == "pass" then {decision: "pass"}
    else {decision: "continue"} end;

def native_timing_prefix($mode; $missing_per_order):
  native_timing_prefix($mode; $missing_per_order; false);
