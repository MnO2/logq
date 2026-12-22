import unittest
from subprocess import CompletedProcess, TimeoutExpired
from unittest.mock import patch

import optimizer_error_harness as h


class Contracts(unittest.TestCase):
    def test_prefix_and_first_error(self):
        expected = h.Outcome(1, b'{"id":1}\n', "cast:24")
        for status, stdout, stderr in [
            (1, expected.stdout, b"error: Type Mismatch\n  --> query:1:24\n"),
            (1, b"", b"error: Type Mismatch\n  --> query:1:24\n"),
            (1, expected.stdout, b"error: Type Mismatch\n  --> query:1:240\n"),
            (1, expected.stdout, b"panicked\nerror: Type Mismatch\n  --> query:1:24\n"),
            (-9, expected.stdout, b"error: Type Mismatch\n  --> query:1:24\n"),
        ]:
            actual = h.classify(CompletedProcess([], status, stdout, stderr))
            self.assertEqual(
                actual == expected,
                status == 1
                and stdout == expected.stdout
                and stderr == b"error: Type Mismatch\n  --> query:1:24\n",
            )
        self.assertEqual(
            h.classify(
                CompletedProcess(
                    [], 1, b"", b"error: Reader Error: stdin:3: invalid JSON input\n"
                )
            ).error,
            "json:3",
        )

    def test_seed(self):
        self.assertEqual(
            list(h.cases(42, 1)), list(h.cases(42, 2))[: len(list(h.cases(42, 1)))]
        )
        self.assertNotEqual(list(h.cases(42, 1)), list(h.cases(43, 1)))

    def test_both_wrong(self):
        ok = h.Outcome(0, b"", "")
        bad = h.Outcome(1, b"", "cast:4")
        self.assertFalse(h.mismatches(ok, {"on": ok, "off": ok}))
        self.assertEqual(set(h.mismatches(ok, {"on": bad, "off": bad})), {"on", "off"})
        self.assertEqual(set(h.mismatches(ok, {"on": bad, "off": ok})), {"on"})

    @patch(
        "optimizer_error_harness.subprocess.run", side_effect=TimeoutExpired("logq", 1)
    )
    def test_timeout(self, run):
        self.assertEqual(h.execute(["logq"], b"", {}).error, "timeout")
