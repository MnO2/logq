import unittest

import metamorphic_harness as h


class Contracts(unittest.TestCase):
    def test_replay_and_diversity(self):
        a = list(h.cases(42, 3))
        self.assertEqual(a, list(h.cases(42, 3)))
        self.assertEqual(a[: len(h.FAMILIES)], list(h.cases(42, 1)))
        self.assertNotEqual(a, list(h.cases(43, 3)))
        self.assertEqual(len(a), 3 * len(h.FAMILIES))
        for _, _, _, base, variant in a:
            self.assertNotEqual(base[0], variant[0])
            for sql, expected in (base, variant):
                self.assertTrue(expected, sql)
                self.assertEqual(len(expected), len({r["a"] for r in expected}))
            self.assertEqual(len(base[1]), len(variant[1]))
            for x, y in zip(base[1], variant[1]):
                self.assertEqual(x, {k: y[k] for k in x})

    def test_strict(self):
        expected = [{"a": 1, "b": 2}]
        h.check(b'{"a":1,"b":2}\n', expected)
        for bad in (
            b"",
            b'{"a":1.0,"b":2}',
            b'{"a":true,"b":2}',
            b'{"b":2,"a":1}',
            b'{"a":1,"b":2,"b":2}',
            b'{"a":1,"b":3}',
            b"[]",
            b"bad",
        ):
            with self.assertRaises(ValueError, msg=bad):
                h.check(bad, expected)

    def test_shadowing(self):
        pairs = {name: (base, variant) for _, name, _, base, variant in h.cases(42, 1)}
        for name in ("permute", "duplicate", "qualified"):
            for _, rows in pairs[name]:
                self.assertTrue(all(r["r"] == r["a"] + 1 for r in rows))
        for _, rows in pairs["explicit"]:
            self.assertTrue(all(r["r"] != r["a"] + 1 for r in rows))
