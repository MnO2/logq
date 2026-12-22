"""Run the architecture contracts: the tests that fail if a removed design fault comes back.

A contract is a test by name. Renaming, ignoring or deleting it fails the run, as does a test that
fails or takes too long. Each suite protects one decision that has a single owner in the source:

  binding    what a name in a query means (src/logical/binding/)
  progress   what a parallel scan does next and how it ends (src/execution/pipeline/progress.rs)
  alignment  which column a position of a set operation is (src/logical/parser/setop.rs)
  optimizer  which rules move a condition or a LIMIT, for each query alone (src/logical/pushdowns.rs)
  positions  where the query writes the operation that failed (src/common/position.rs)
  faults     what a query gives back when a file or the budget fails it (src/execution/probe/)

All suites are deterministic except for thread scheduling, which --repeat samples. Wider checks are
separate: scripts/verify.sh (proofs and every test) and scripts/duckdb_diff_fuzz.py (random queries).
Requires Python 3.9+ and POSIX.
"""
import argparse
import contextlib
import os
import signal
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SINK = "execution::pipeline::streaming_sink::tests::"
PROGRESS = "execution::pipeline::progress::tests::"
CHUNKED = "execution::pipeline::chunked::"
GROUPING = "logical::binding::grouping::tests::"
PROJECTION = "logical::binding::projection::tests::"
RULES = "app::optimizer_probe::tests::"
POSITION = "common::position::tests::"
PROBE = "execution::probe::tests::"
FAULTS = "app::fault_probe::tests::"
SUITES = {
    "binding": {
        "lib": [
            PROJECTION + "a_name_is_its_last_column_and_a_position_is_the_one_that_stands_there",
            PROJECTION + "only_the_items_after_the_last_star_are_certain",
            GROUPING + "a_key_has_every_alias_that_select_gives_it",
            GROUPING + "an_alias_of_two_keys_is_the_first_of_them_in_group_by",
            GROUPING + "a_lost_alias_of_a_key_changes_what_the_items_read",
            GROUPING + "a_name_means_what_its_clause_says",
            GROUPING + "an_alias_that_group_by_names_does_not_change_what_its_item_is",
            GROUPING + "clauses_look_names_up_in_their_own_order",
            GROUPING + "the_group_as_variable_comes_before_names_that_are_implied",
            GROUPING + "order_by_carries_what_the_rows_do_not_hold",
            GROUPING + "group_columns_are_distinct_and_results_keep_the_written_names",
            GROUPING + "only_a_grouping_that_returns_the_select_list_needs_no_projection",
            GROUPING + "an_aggregate_is_computed_once_unless_it_is_volatile",
            GROUPING + "names_that_a_group_does_not_have_are_errors_in_every_clause",
        ],
        "planner_metamorphic": [
            "binding::reordering_select_items_changes_the_order_of_columns_only",
            "binding::reordering_select_items_does_not_hide_an_error",
            "binding::table_names_and_qualifiers_do_not_change_what_a_column_is",
            "binding::renaming_an_output_column_renames_the_field_only",
            "binding::a_block_returns_its_own_columns_to_the_query_around_it",
            "binding::group_as_collects_the_rows_of_the_input",
            "binding::every_alias_of_a_key_names_it_wherever_the_items_stand",
            "binding::an_alias_of_a_key_is_the_key_beside_every_other_clause",
            "binding::a_name_that_group_by_gives_comes_before_an_alias_of_select",
            "binding::a_name_that_is_no_alias_of_a_key_is_an_error_wherever_the_items_stand",
            "binding::an_alias_of_two_keys_is_the_first_of_them_in_group_by",
            "binding::what_a_group_by_alias_means_does_not_depend_on_the_rest_of_the_query",
            "binding::a_group_by_name_that_its_own_item_reads_is_the_input_column",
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
            PROGRESS + "a_window_admits_what_is_near_and_stops_what_is_useless",
            PROGRESS + "only_the_item_that_is_next_passes_a_full_budget",
            PROGRESS + "waits_end_with_a_failure_the_end_of_input_and_cancellation",
            PROGRESS + "a_consumer_does_not_wait_for_workers_that_are_gone",
            PROGRESS + "whoever_starts_the_workers_claims_first_morsels_without_waiting",
            PROGRESS + "model::no_order_of_events_leaves_a_scan_waiting",
            PROGRESS + "model::the_rules_that_hung_hang_in_the_model",
            PROGRESS + "files_model::no_order_of_events_leaves_a_scan_of_files_waiting_or_ends_it_wrongly",
            PROGRESS + "files_model::the_scan_that_hung_its_starter_is_in_the_model",
            PROGRESS + "files_model::rules_that_are_wrong_fail_in_the_model_of_files",
            CHUNKED + "tests::chunks_pass_one_at_a_time_while_the_budget_is_full",
            CHUNKED + "open_pipe_tests::stopping_takes_back_what_a_framer_holds_while_it_reads",
            CHUNKED + "open_pipe_tests::a_scan_that_is_stopped_before_its_pipe_has_a_writer_ends",
            "execution::memory::wait_tests::a_release_wakes_whoever_waits_for_it",
            "app::reservation_tests::a_query_gives_back_what_it_charged_however_it_ends",
            "execution::types::tests::multifile_json_aggregation_runs_filter_and_projection_in_shared_workers",
        ],
        "architecture_contracts": ["an_error_ends_a_query_whose_pipe_stays_open"],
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
        "lib": [
            PROJECTION + "columns_with_slots_of_their_own_are_all_held",
            GROUPING + "columns_with_slots_of_their_own_are_read_from_them",
        ],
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
    "optimizer": {
        "lib": [
            RULES + "a_mask_is_three_digits",
            RULES + "every_rule_can_be_turned_off_alone",
            RULES + "a_condition_of_having_goes_below_a_join_in_two_steps",
            RULES + "subqueries_and_branches_have_the_rules_of_their_query",
            RULES + "a_subquery_in_an_expression_has_the_rules_of_its_query",
            RULES + "a_rule_is_refused_only_where_it_had_something_to_rewrite",
            RULES + "all_rules_on_is_what_the_program_plans",
            RULES + "queries_that_are_planned_side_by_side_keep_their_own_rules",
        ],
    },
    "positions": {
        "lib": [
            POSITION + "a_position_is_an_offset_in_its_query",
            POSITION + "positions_do_not_tell_two_expressions_apart",
        ],
        "error_messages": [
            "an_error_marks_the_operation_that_failed_among_others_like_it",
            "of_two_failing_aggregates_the_earlier_row_decides",
            "a_place_is_counted_in_the_query_as_it_was_typed",
        ],
    },
    "faults": {
        "lib": [
            PROBE + "a_clean_run_notes_each_transfer_and_gives_the_file_back",
            PROBE + "a_short_or_an_interrupted_transfer_goes_on_where_it_stopped",
            PROBE + "a_transfer_that_cannot_go_on_is_an_error_and_ends_the_work",
            PROBE + "a_file_that_was_cut_stays_short_and_others_do_not",
            PROBE + "a_fault_after_the_last_event_changes_nothing",
            PROBE + "queries_that_run_at_the_same_time_do_not_see_each_other",
            PROBE + "a_charge_fits_up_to_the_last_byte",
            PROBE + "an_injected_refusal_leaves_every_charge_as_it_was",
            PROBE + "memory_is_given_back_whatever_is_refused",
            PROBE + "a_release_ends_the_wait_of_whoever_was_refused",
            PROBE + "a_file_is_open_until_its_last_segment_is_gone",
            FAULTS + "events_of_a_sort_can_fail",
            FAULTS + "events_of_a_grouping_can_fail",
            FAULTS + "events_of_distinct_can_fail",
            FAULTS + "events_of_a_join_can_fail",
            FAULTS + "events_of_a_set_operation_can_fail",
            "execution::spill::tests::each_changed_bit_of_a_frame_is_reported",
            FAULTS + "a_hole_in_the_file_of_a_sort_or_a_grouping_is_no_value",
            FAULTS + "a_hole_in_the_file_of_a_set_operation_or_a_join_is_no_value",
            FAULTS + "a_hole_in_the_file_of_an_aggregate_is_no_value",
            FAULTS + "a_reader_that_goes_away_leaves_nothing_behind",
            FAULTS + "a_parallel_scan_goes_on_after_a_refusal",
            FAULTS + "a_fault_in_one_query_does_not_reach_another",
        ],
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
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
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
