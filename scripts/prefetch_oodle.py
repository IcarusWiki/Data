#!/usr/bin/env python3
"""
Get pyuepak's Oodle library once, with retries, before anything imports pyuepak.

pyuepak fetches oo2core from GitHub the first time it is imported and keeps it
next to its own package. That server is overloaded at times (HTTP 503, 504), and
a failed download used to fail the whole job. This script retries, and keeps the
library in --cache-dir, which the workflow stores in GitHub's cache. So one
successful download serves all jobs.

pyuepak checks the SHA-256 only when it downloads, so this script checks the
cached file with the same function.

Usage:
    python scripts/prefetch_oodle.py [--cache-dir DIR] [--attempts 7] [--delay 5]
"""

from __future__ import annotations

import argparse
import importlib.util
import shutil
import sys
import time
from pathlib import Path


def load_oodle_module():
    """Load pyuepak/oodle.py by itself: importing the package would already download the library."""
    package = importlib.util.find_spec("pyuepak")
    if package is None or not package.submodule_search_locations:
        raise ImportError("pyuepak is not installed")
    path = Path(package.submodule_search_locations[0]) / "oodle.py"
    spec = importlib.util.spec_from_file_location("pyuepak_oodle_only", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up there
    spec.loader.exec_module(module)
    return module


def install_cached(cached: Path, target: Path, check_hash) -> bool:
    """Copy the cached library next to pyuepak, unless it is missing or damaged."""
    if not cached.is_file():
        return False
    data = cached.read_bytes()
    try:
        check_hash(data)
    except Exception as exc:  # noqa: BLE001
        print(f"::warning::The cached Oodle library is damaged and will be downloaded again: {exc}")
        return False
    target.write_bytes(data)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument("--cache-dir", type=Path, help="Folder that keeps the library between jobs")
    parser.add_argument("--attempts", type=int, default=7)
    parser.add_argument("--delay", type=float, default=5.0, help="Seconds before the first retry; doubles each time.")
    args = parser.parse_args()

    try:
        oodle = load_oodle_module()
        name, check_hash, fetch_oodle = oodle.OODLE_PLATFORM.name, oodle.check_hash, oodle.fetch_oodle
    except (ImportError, OSError, AttributeError) as exc:
        print(f"::error::Unable to load pyuepak's oodle.py: {exc}", file=sys.stderr)
        return 1

    target = Path(oodle.__file__).resolve().parent / name
    cached = args.cache_dir / name if args.cache_dir else None
    if cached and not target.exists() and install_cached(cached, target, check_hash):
        print(f"Oodle ready from the cache: {target}")
        return 0

    delay = args.delay
    for attempt in range(1, args.attempts + 1):
        try:
            path = fetch_oodle()  # no-op if the file is already there; checks the SHA-256 otherwise
            break
        except Exception as exc:  # noqa: BLE001
            if attempt == args.attempts:
                print(f"::error::Fetching the Oodle library failed after {attempt} attempts: {exc}", file=sys.stderr)
                return 1
            print(f"::warning::Fetching the Oodle library failed (attempt {attempt}/{args.attempts}): {exc}; retrying in {delay:.0f}s")
            time.sleep(delay)
            delay *= 2
    if cached:
        cached.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, cached)
    print(f"Oodle ready: {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
