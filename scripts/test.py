"""Build and run regressions, or test an existing output directory."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
SUITES = {
    "unit": ("test_units.py", "test_native.py"),
    "integration": ("test_integration.py", "test_workers.py"),
    "all": ("test_*.py",),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--build-dir", default=os.environ.get("MOJOLT_BUILD_DIR", "build"))
    parser.add_argument("--suite", choices=SUITES, default="all")
    args = parser.parse_args()
    output = Path(args.build_dir).resolve()
    os.environ["MOJOLT_BUILD_DIR"] = str(output)
    if not args.no_build:
        subprocess.run([sys.executable, str(ROOT / "scripts/build.py"), "--build-dir", str(output)],
                       cwd=ROOT, check=True)
    suite = unittest.TestSuite()
    loader = unittest.TestLoader()
    for pattern in SUITES[args.suite]:
        suite.addTests(loader.discover(str(ROOT / "tests"), pattern=pattern))
    if suite.countTestCases() == 0:
        raise SystemExit("No tests discovered")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()
