"""Run with: python -m unittest discover tests"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "prefetch_oodle.py"

# Like the real pyuepak: importing the package already downloads the library.
FAKE_INIT = "from .entry import READY\n"
FAKE_ENTRY = "from .oodle import fetch_oodle\nREADY = fetch_oodle()\n"
FAKE_OODLE = '''
import os
from pathlib import Path
from types import SimpleNamespace

OODLE_PLATFORM = SimpleNamespace(name="fake_oodle.dll")
STATE = Path(__file__).parent

def fetch_oodle():
    library = STATE / OODLE_PLATFORM.name
    if library.exists():
        return library
    counter = STATE / "downloads.txt"
    done = int(counter.read_text()) if counter.exists() else 0
    counter.write_text(str(done + 1))
    if done < int(os.environ["FAKE_FAILURES"]):
        raise OSError("HTTP Error 503: Backend.max_conn reached")
    library.write_text("library")
    return library
'''


class PrefetchOodleTest(unittest.TestCase):
    def run_script(self, *, failures: int, attempts: int, installed: bool = True):
        with tempfile.TemporaryDirectory() as folder:
            package = Path(folder) / "pyuepak"
            package.mkdir()
            source = FAKE_INIT if installed else "import package_that_is_not_installed\n"
            (package / "__init__.py").write_text(source)
            (package / "entry.py").write_text(FAKE_ENTRY)
            (package / "oodle.py").write_text(FAKE_OODLE)
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--attempts", str(attempts), "--delay", "0"],
                env={**os.environ, "PYTHONPATH": folder, "FAKE_FAILURES": str(failures)},
                capture_output=True,
                text=True,
                timeout=30,
            )
            counter = package / "downloads.txt"
            return result, int(counter.read_text()) if counter.exists() else 0

    def test_succeeds_without_retry(self):
        result, downloads = self.run_script(failures=0, attempts=3)
        self.assertEqual((result.returncode, downloads), (0, 1), result.stderr)

    def test_retries_a_download_that_fails_during_import(self):
        result, downloads = self.run_script(failures=2, attempts=3)
        self.assertEqual((result.returncode, downloads), (0, 3), result.stderr)
        self.assertEqual(result.stdout.count("::warning::"), 2)

    def test_gives_up_after_the_last_attempt(self):
        result, downloads = self.run_script(failures=9, attempts=3)
        self.assertEqual((result.returncode, downloads), (1, 3), result.stderr)
        self.assertIn("after 3 attempts: HTTP Error 503", result.stderr)

    def test_does_not_retry_a_missing_package(self):
        result, downloads = self.run_script(failures=0, attempts=3, installed=False)
        self.assertEqual((result.returncode, downloads), (1, 0))
        self.assertNotIn("::warning::", result.stdout)


if __name__ == "__main__":
    unittest.main()
