"""Tests of the comparison helpers of `duckdb_diff_fuzz.py`.

Run with `python3 -m unittest discover -s scripts -p 'test_*.py'`.
"""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import duckdb_diff_fuzz as fuzz  # noqa: E402


def case(ordered: bool = False, allow_approx: bool = False) -> fuzz.FuzzCase:
    return fuzz.FuzzCase(0, "test", "select 1", "select 1", ("t",), ordered, allow_approx=allow_approx)


class OracleValuesTest(unittest.TestCase):
    """`values_equal` compares a DuckDB value with a logq value."""

    def test_integers_are_compared_exactly(self) -> None:
        for n in (0, 7, 10**9, 2**53, 2**63 - 2, -(2**63) + 1):
            with self.subTest(n=n):
                self.assertTrue(fuzz.values_equal(n, n))
                self.assertFalse(fuzz.values_equal(n, n + 1))
                self.assertFalse(fuzz.values_equal(n + 1, n))

    def test_hugeint_strings_are_compared_exactly(self) -> None:
        # DuckDB prints HUGEINT, the type of SUM(BIGINT), as a string.
        self.assertTrue(fuzz.values_equal("9007199254740993", 9007199254740993, allow_hugeint_str=True))
        self.assertFalse(fuzz.values_equal("9007199254740993", 9007199254740992, allow_hugeint_str=True))
        self.assertFalse(fuzz.values_equal("1000000001", 1000000000, allow_hugeint_str=True))
        # Without the flag a string is a string.
        self.assertFalse(fuzz.values_equal("7", 7))

    def test_an_integral_double_is_the_integer_it_holds(self) -> None:
        # DuckDB returns DOUBLE where logq returns Int64 (`round`, `floor`), and the other way round.
        self.assertTrue(fuzz.values_equal(3.0, 3))
        self.assertTrue(fuzz.values_equal(3, 3.0))
        self.assertTrue(fuzz.values_equal(-0.0, 0))
        # Up to 2**53 every integer is a double: one more or less is another number.
        self.assertFalse(fuzz.values_equal(1e9, 10**9 + 1))
        self.assertFalse(fuzz.values_equal(10**9 + 1, 1e9))
        self.assertFalse(fuzz.values_equal(float(2**53), 2**53 - 1))

    def test_a_double_past_2_53_stands_for_the_integers_that_round_to_it(self) -> None:
        self.assertTrue(fuzz.values_equal(float(2**53), 2**53 + 1))
        self.assertTrue(fuzz.values_equal(2**60 + 1, float(2**60)))
        self.assertFalse(fuzz.values_equal(float(2**60), 2**60 + 2**40))

    def test_doubles_keep_their_tolerance(self) -> None:
        self.assertTrue(fuzz.values_equal(0.1 + 0.2, 0.3))
        self.assertTrue(fuzz.values_equal(1.0000000000000002, 1))
        self.assertTrue(fuzz.values_equal(1e9, 1e9 + 0.5))
        self.assertFalse(fuzz.values_equal(1.5, 1.6))
        self.assertFalse(fuzz.values_equal(1.5, 1))

    def test_approximate_cases_tolerate_integers_too(self) -> None:
        self.assertTrue(fuzz.values_equal(1000, 1005, approx=True))
        self.assertFalse(fuzz.values_equal(1000, 1100, approx=True))

    def test_other_values(self) -> None:
        self.assertTrue(fuzz.values_equal(None, None))
        self.assertFalse(fuzz.values_equal(None, 0))
        self.assertFalse(fuzz.values_equal(True, 1))
        self.assertFalse(fuzz.values_equal(1, True))
        self.assertTrue(fuzz.values_equal("a", "a"))
        self.assertTrue(fuzz.values_equal(float("nan"), float("nan")))

    def test_nested_values_follow_the_same_rules(self) -> None:
        self.assertTrue(fuzz.values_equal({"a": [10**9, {"b": 2.0}]}, {"a": [10**9, {"b": 2}]}))
        self.assertFalse(fuzz.values_equal({"a": [10**9]}, {"a": [10**9 + 1]}))
        self.assertFalse(fuzz.values_equal([{"a": 2**53}], [{"a": 2**53 + 1}]))
        self.assertTrue(fuzz.values_equal({"s": "12"}, {"s": 12}, allow_hugeint_str=True))
        self.assertFalse(fuzz.values_equal({"s": "12"}, {"s": 13}, allow_hugeint_str=True))


class OracleRowsTest(unittest.TestCase):
    """`compare_results` pairs the rows of DuckDB with the rows of logq."""

    def test_a_count_that_is_one_off_is_reported(self) -> None:
        for n in (10**9, 2**53):
            with self.subTest(n=n):
                diff = fuzz.compare_results([{"c": n}], [{"c": n + 1}], case(), from_duckdb=True)
                self.assertIsNotNone(diff)
                self.assertIn("col `c` mismatch", diff)

    def test_a_sum_that_is_one_off_is_reported(self) -> None:
        diff = fuzz.compare_results([{"s": str(2**62)}], [{"s": 2**62 + 1}], case(), from_duckdb=True)
        self.assertIsNotNone(diff)
        self.assertIsNone(fuzz.compare_results([{"s": str(2**62)}], [{"s": 2**62}], case(), from_duckdb=True))

    def test_unordered_rows_are_paired_by_their_exact_integers(self) -> None:
        # As doubles the two keys are one number, and the rows would keep the order they came in.
        big = 2**53
        expected = [{"k": big + 1}, {"k": big}]
        actual = [{"k": big}, {"k": big + 1}]
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=True))
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=False))
        # A second column must not decide the order of two keys that differ.
        expected = [{"k": big + 1, "v": 1}, {"k": big, "v": 2}]
        actual = [{"k": big, "v": 2}, {"k": big + 1, "v": 1}]
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=True))
        # The same keys as DuckDB prints a HUGEINT.
        expected = [{"k": str(2**62 + 1), "v": 1}, {"k": str(2**62), "v": 2}]
        actual = [{"k": 2**62, "v": 2}, {"k": 2**62 + 1, "v": 1}]
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=True))

    def test_unordered_rows_mix_integers_and_doubles(self) -> None:
        expected = [{"k": 2.5}, {"k": 2}, {"k": None}, {"k": 3.0}, {"k": "x"}]
        actual = [{"k": 3}, {"k": "x"}, {"k": 2.5}, {"k": None}, {"k": 2.0}]
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=True))

    def test_ordered_rows_are_compared_in_place(self) -> None:
        expected = [{"k": 1}, {"k": 2}]
        actual = [{"k": 2}, {"k": 1}]
        self.assertIsNotNone(fuzz.compare_results(expected, actual, case(ordered=True), from_duckdb=True))
        self.assertIsNone(fuzz.compare_results(expected, actual, case(), from_duckdb=True))


if __name__ == "__main__":
    unittest.main()
