"""Run with: python -m unittest discover tests"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "prefetch_oodle.py"

# Like the real pyuepak: importing the package already downloads the library, and an existing file isn't checked.
FAKE_INIT = "from .entry import READY\n"
FAKE_ENTRY = "from .oodle import fetch_oodle\nREADY = fetch_oodle()\n"
FAKE_OODLE = '''
import os
from pathlib import Path
from types import SimpleNamespace

OODLE_PLATFORM = SimpleNamespace(name="fake_oodle.dll")
STATE = Path(__file__).parent

def check_hash(data):
    if data != b"library":
        raise ValueError("wrong checksum")

def fetch_oodle():
    library = STATE / OODLE_PLATFORM.name
    if library.exists():
        return library
    counter = STATE / "downloads.txt"
    done = int(counter.read_text()) if counter.exists() else 0
    counter.write_text(str(done + 1))
    if done < int(os.environ["FAKE_FAILURES"]):
        raise OSError("HTTP Error 503: Backend.max_conn reached")
    library.write_bytes(b"library")
    return library
'''


class PrefetchOodleTest(unittest.TestCase):
    def run_script(self, *, failures: int, attempts: int, installed: bool = True, cached: bytes | None = None, cache: bool = True):
        """Return the result, the number of downloads, the installed library and the cached one."""
        with tempfile.TemporaryDirectory() as folder:
            package, cache_dir = Path(folder) / "pyuepak", Path(folder) / "cache"
            if installed:
                package.mkdir()
                (package / "__init__.py").write_text(FAKE_INIT)
                (package / "entry.py").write_text(FAKE_ENTRY)
                (package / "oodle.py").write_text(FAKE_OODLE)
            if cached is not None:
                cache_dir.mkdir()
                (cache_dir / "fake_oodle.dll").write_bytes(cached)
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--attempts", str(attempts), "--delay", "0",
                 *(["--cache-dir", str(cache_dir)] if cache else [])],
                env={**os.environ, "PYTHONPATH": folder, "FAKE_FAILURES": str(failures)},
                capture_output=True,
                text=True,
                timeout=30,
            )

            def read(path: Path) -> bytes | None:
                return path.read_bytes() if path.exists() else None

            self.libraries = read(package / "fake_oodle.dll"), read(cache_dir / "fake_oodle.dll")
            return result, int(read(package / "downloads.txt") or 0)

    def test_succeeds_without_retry(self):
        result, downloads = self.run_script(failures=0, attempts=3)
        self.assertEqual((result.returncode, downloads), (0, 1), result.stderr)

    def test_retries_a_failed_download(self):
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

    def test_download_is_kept_for_the_next_job(self):
        self.run_script(failures=1, attempts=3)
        self.assertEqual(self.libraries, (b"library", b"library"))

    def test_cached_library_needs_no_download(self):
        result, downloads = self.run_script(failures=9, attempts=1, cached=b"library")
        self.assertEqual((result.returncode, downloads), (0, 0), result.stderr)
        self.assertEqual(self.libraries, (b"library", b"library"))

    def test_damaged_cache_is_replaced(self):
        result, downloads = self.run_script(failures=0, attempts=1, cached=b"libr")
        self.assertEqual((result.returncode, downloads), (0, 1), result.stderr)
        self.assertEqual(self.libraries, (b"library", b"library"))
        self.assertEqual(result.stdout.count("::warning::"), 1)

    def test_damaged_cache_is_never_installed(self):
        result, _ = self.run_script(failures=9, attempts=2, cached=b"libr")
        self.assertEqual(result.returncode, 1)
        self.assertIsNone(self.libraries[0])

    def test_works_without_cache(self):
        result, downloads = self.run_script(failures=0, attempts=1, cache=False)
        self.assertEqual((result.returncode, downloads), (0, 1), result.stderr)
        self.assertEqual(self.libraries, (b"library", None))


if __name__ == "__main__":
    unittest.main()
