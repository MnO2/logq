"""The harness has to notice every way in which a contract can stop protecting anything."""
import contextlib
import importlib.util
import io
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time
import unittest

HARNESS = Path(__file__).with_name("architecture_harness.py")
spec = importlib.util.spec_from_file_location("architecture_harness", HARNESS)
harness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(harness)


@unittest.skipUnless(os.name == "posix", "the harness needs POSIX process groups")
class CheckTest(unittest.TestCase):
    """`check` against a `cargo` that prints what the test says."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        path = os.environ["PATH"]
        os.environ["PATH"] = f"{directory.name}{os.pathsep}{path}"
        self.addCleanup(os.environ.__setitem__, "PATH", path)

    def cargo(self, script):
        program = self.directory / "cargo"
        program.write_text("#!/bin/sh\n" + script)
        program.chmod(program.stat().st_mode | stat.S_IXUSR)

    def check(self, names, timeout=20):
        with contextlib.redirect_stdout(io.StringIO()):
            harness.check("lib", names, timeout)

    def test_every_named_test_has_to_pass(self):
        self.cargo("echo 'test a ... ok'; echo 'test b ... ok'")
        self.check(["a", "b"])

    def test_a_missing_ignored_or_failed_test_is_a_failure(self):
        for output in ("test a ... ok", "test a ... ok\ntest b ... ignored", "test a ... ok\ntest bb ... ok"):
            self.cargo(f"cat <<'END'\n{output}\nEND\n")
            with self.assertRaises(SystemExit) as raised:
                self.check(["a", "b"])
            self.assertIn("'b'", str(raised.exception.code))

    def test_a_failing_run_is_a_failure_even_if_every_test_passed(self):
        self.cargo("echo 'test a ... ok'; exit 101")
        with self.assertRaises(SystemExit):
            self.check(["a"])

    def test_a_timeout_ends_the_children_too(self):
        pid = self.directory / "child"
        self.cargo(f"sleep 60 & echo $! > {pid}; wait")
        with self.assertRaises(subprocess.TimeoutExpired):
            self.check(["a"], timeout=1)
        child = int(pid.read_text())
        for _ in range(100):
            try:
                os.kill(child, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)
        self.fail("a test process is left behind")


class SuitesTest(unittest.TestCase):
    def test_every_contract_is_in_the_source_once(self):
        source = "\n".join(
            path.read_text(encoding="utf-8")
            for directory in ("src", "tests")
            for path in sorted((harness.ROOT / directory).rglob("*.rs"))
        )
        for suite, targets in harness.SUITES.items():
            for target, names in targets.items():
                self.assertEqual(len(names), len(set(names)), f"{suite}/{target} repeats a test")
                for name in names:
                    self.assertIn(f"fn {name.rsplit('::', 1)[-1]}(", source, f"{suite}/{target}")

    def test_arguments_have_to_make_sense(self):
        for arguments in (["--suite", "nothing"], ["--repeat", "0"], ["--timeout", "0"]):
            run = subprocess.run([sys.executable, str(HARNESS), *arguments], capture_output=True)
            self.assertEqual(run.returncode, 2, arguments)


if __name__ == "__main__":
    unittest.main()
