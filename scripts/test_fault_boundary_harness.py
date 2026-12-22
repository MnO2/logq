import subprocess
import unittest
from unittest.mock import patch

import fault_boundary_harness as h


class Contracts(unittest.TestCase):
    def test_boundary(self):
        for op in h.SQL:
            self.assertEqual(
                [h.forced(op, n, 4) for n in (3, 4, 5)], [False, op == "sort", True]
            )

    def test_oracle(self):
        self.assertEqual(h.answer("join", [5, 1, 3]), b'{"x":1}\n{"x":3}\n')
        self.assertEqual(h.answer("setop", [5, 1, 3]), b'{"id":5}\n')
        self.assertEqual(h.answer("sort", [5, 1, 3]), b'{"id":5}\n{"id":3}\n{"id":1}\n')

    def test_fault(self):
        ok = b'{"id":1}\n{"id":2}\n'
        fault = b"error: temporary spill file: Not a directory (os error 20)"
        self.assertTrue(h.matches((1, b"", fault), "create", ok))
        write = b"error: temporary spill file: File too large (os error 27)"
        self.assertTrue(h.matches((1, b"", write), "write", ok))
        self.assertFalse(h.matches((1, b"", write), "create", ok))
        self.assertFalse(h.matches((1, b"", fault), "write", ok))
        for bad in [
            (0, b"", fault),
            (1, b"", b"other"),
            (1, b"", fault + b"\npanicked"),
            (-9, b"", fault),
            (1, ok, fault),
        ]:
            self.assertFalse(h.matches(bad, "create", ok))
        for bad in (ok[:-1], ok[::-1], ok.replace(b"1", b"1.0")):
            self.assertFalse(h.matches((0, bad, b""), "ok", ok))
        oom = b"error: query exceeded memory budget (--max-memory)"
        self.assertTrue(h.matches((1, ok[:9], oom), "prefix", ok))
        for bad in (b"", ok[:5], ok[9:], ok):
            self.assertFalse(h.matches((1, bad, oom), "prefix", ok))

    @patch(
        "fault_boundary_harness.subprocess.run",
        side_effect=subprocess.TimeoutExpired("logq", 1),
    )
    def test_timeout(self, run):
        self.assertFalse(h.matches(h.execute([], {}), "create", b""))
