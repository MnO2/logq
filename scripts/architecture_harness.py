"""Run selected architecture contracts. Requires Python 3.9+ and POSIX."""
import argparse
import os
from pathlib import Path
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
SINK = "execution::pipeline::streaming_sink::tests::"
SUITES = {
    "binding": {
        "planner_metamorphic": [
            "group_by::nested_group_by_order_by_is_independent_of_select_order",
            "group_by::volatile_aggregates_and_order_by_stay_independent",
            "order_by::order_by_slot_group_provenance_and_out_of_band_hidden_sort_keys",
        ],
        "architecture_contracts": ["same_name_binds_group_in_having_and_output_in_order"],
        "verified_semantics": [
            "having_tells_keys_aggregates_and_output_columns_of_one_name_apart",
            "having_tells_the_keys_of_joined_tables_apart",
            "having_reads_paths_into_a_key",
            "having_outside_the_grouped_output_is_an_error",
            "order_by_reads_a_group_by_expression_from_its_key",
            "order_by_a_position_reads_a_column_that_another_one_replaces",
            "distinct_ignores_an_overwritten_group_by_key",
            "select_distinct_sorts_by_the_expressions_that_it_returns",
            "unnamed_output_columns_are_numbered_by_select_position",
        ],
    },
    "progress": {
        "lib": [
            SINK + "only_the_worker_with_the_next_chunk_waits_for_the_window",
            SINK + "a_batch_that_does_not_fit_passes_where_the_operators_above_can_spill",
            SINK + "morsel_streaming_tiny_budget_fails_without_deadlock_and_tight_budget_backpressures",
        ],
        "pipeline_execution": [
            "chunked_input_is_read_beside_a_join_that_fills_the_budget",
            "joined_batches_fit_the_same_budgets_at_every_thread_count",
            "morsel_streaming_preserves_first_failing_row_and_prefix_rows",
        ],
        "stdin_execution": [
            "stdin_prefix_limit_exits_immediately_on_open_pipe",
            "parallel_hash_join_budget_fallback_does_not_reopen_stdin",
        ],
    },
    "alignment": {
        "planner_metamorphic": [
            "setop_identity::setop_slot_group_isolation_and_user_slot_keys",
            "setop_identity::setop_late_error_preserves_uniform_prefix_positional_alignment",
            "setop_identity::setop_outer_arity_never_corrupts_inner_positional_slots",
        ],
        "architecture_contracts": ["union_right_alias_collision_preserves_both_positions"],
        "verified_semantics": ["round3_batch2a_setop_positional_alignment"],
        "setop_execution": [
            "heterogeneous_union_all_order_by_matches_row_without_panic",
            "heterogeneous_union_csv_and_table_align_columns_with_and_without_header",
            "except_deduplicates_left_rows_and_spills_with_empty_right",
            "union_all_limit_offset_pushdown_matches_row_oracle_and_preserves_lazy_errors",
        ],
        "join_execution": ["heterogeneous_union_in_join_and_qualified_aggregation_matches_row_oracle"],
    },
}


def check(target, names, timeout):
    selector = ["--lib"] if target == "lib" else ["--test", target]
    command = ["cargo", "test", "--locked", "--all-features", *selector, "--",
               "--exact", "--test-threads=1", "--format=pretty", "--color=never", *names]
    print("+", *command, flush=True)
    with subprocess.Popen(command, cwd=ROOT, start_new_session=True, text=True,
                          stdout=subprocess.PIPE, env=dict(os.environ, LOGQ_STDIN_ROW_READER="1")) as proc:
        try:
            output, _ = proc.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            print(proc.communicate()[0], flush=True)
            raise
    print(output, flush=True)
    missing = [name for name in names if f"test {name} ... ok" not in output.splitlines()]
    if proc.returncode or missing:
        sys.exit(f"{target}: failed, ignored or missing tests: {missing}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=SUITES)
    parser.add_argument("--timeout", type=int, default=300, help="seconds per Cargo invocation")
    parser.add_argument("--repeat", type=int, default=1)
    args = parser.parse_args()
    if min(args.repeat, args.timeout) < 1:
        parser.error("repeat and timeout must be positive")
    for iteration in range(args.repeat):
        for suite, targets in SUITES.items():
            if args.suite and args.suite != suite:
                continue
            print(f"[{iteration + 1}/{args.repeat}] {suite}", flush=True)
            for target, names in targets.items():
                try:
                    check(target, names, args.timeout)
                except subprocess.TimeoutExpired:
                    sys.exit(f"{suite}/{target}: timeout after {args.timeout}s (includes compilation)")


if __name__ == "__main__":
    main()
