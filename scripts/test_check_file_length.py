import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


EXEMPTION = b"// file-length-exemption: The parser and its grammar share token definitions.\n"


class FileLengthTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        self.script = self.root / "scripts" / "check-file-length.py"
        self.script.parent.mkdir()
        shutil.copyfile(Path(__file__).with_name(self.script.name), self.script)

    def track(self, path, content):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(content)
        subprocess.run(["git", "add", "--", path], cwd=self.root, check=True)

    def check(self, expected_code):
        result = subprocess.run(
            [sys.executable, self.script],
            cwd=self.script.parent,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, expected_code, result.stdout + result.stderr)
        return result.stdout

    def test_accepts_exactly_1000_lines(self):
        self.track("limit.rs", b"\n" * 1000)
        output = self.check(0)
        self.assertEqual(len(output.strip().splitlines()), 1)
        self.assertNotIn("limit.rs", output)

    def test_reports_1001_lines_when_started_in_a_subdirectory(self):
        self.track("src/long name.rs", b"\n" * 1001)
        self.assertIn("src/long name.rs: 1001: over 1000", self.check(1))

    def test_accepts_a_first_line_reason_over_the_limit(self):
        self.track("parser.rs", EXEMPTION + b"\n" * 1000)
        self.assertNotIn("parser.rs", self.check(0))

    def test_rejects_an_empty_reason(self):
        self.track("empty.rs", b"// file-length-exemption:  \t\n" + b"\n" * 1000)
        self.assertIn("empty.rs: 1001: empty exemption reason", self.check(1))

    def test_rejects_a_stale_exemption_at_the_limit(self):
        self.track("short.rs", EXEMPTION + b"\n" * 999)
        self.assertIn("short.rs: 1000: remove the exemption", self.check(1))

    def test_rejects_a_late_exemption(self):
        self.track("late.rs", b"\n" * 1000 + EXEMPTION)
        self.assertIn("late.rs: 1001: exemption on line 1001", self.check(1))

    def test_reports_both_duplicate_and_misplaced_exemptions(self):
        self.track("twice.rs", EXEMPTION * 2 + b"\n" * 999)
        output = self.check(1)
        self.assertIn("twice.rs: 1001: more than one exemption", output)
        self.assertIn("twice.rs: 1001: exemption on line 2", output)

    def test_counts_crlf_once(self):
        self.track("windows.rs", b"// line\r\n" * 1001)
        self.assertIn("windows.rs: 1001: over 1000", self.check(1))

    def test_counts_an_unterminated_last_line(self):
        self.track("last.rs", b"\n" * 1000 + b"// last")
        self.assertIn("last.rs: 1001: over 1000", self.check(1))

    def test_reports_every_failing_file(self):
        self.track("first.rs", EXEMPTION)
        self.track("second.rs", b"\n" * 1002)
        output = self.check(1)
        self.assertIn("first.rs: 1: remove the exemption", output)
        self.assertIn("second.rs: 1002: over 1000", output)

    def test_ignores_only_root_vendor_untracked_and_non_rust_files(self):
        self.track("vendor/lib.rs", b"\n" * 1001)
        self.track("src/vendor/lib.rs", b"\n" * 1001)
        self.track("notes.txt", b"\n" * 1001)
        (self.root / "local.rs").write_bytes(b"\n" * 1001)
        output = self.check(1).splitlines()
        self.assertEqual(len(output), 1)
        self.assertTrue(output[0].startswith("src/vendor/lib.rs: 1001: "), output)
