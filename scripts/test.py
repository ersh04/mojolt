"""Собрать и выполнить регрессионные тесты либо проверить готовый каталог сборки."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
SUITES = {
    "unit": ("test_units.py", "test_native.py"),
    "integration": ("test_integration.py", "test_workers.py", "test_tls.py", "test_uring.py"),
    "all": ("test_*.py",),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--io-backend", choices=("epoll", "io_uring", "auto"), default=os.environ.get("MOJOLT_IO_BACKEND", "epoll"))
    parser.add_argument("--tls", choices=("off", "openssl"), default=os.environ.get("MOJOLT_TLS", "off"))
    parser.add_argument("--build-dir", default=os.environ.get("MOJOLT_BUILD_DIR", "build"))
    parser.add_argument("--suite", choices=SUITES, default="all")
    args = parser.parse_args()
    output = Path(args.build_dir).resolve()
    os.environ["MOJOLT_BUILD_DIR"] = str(output)
    os.environ["MOJOLT_IO_BACKEND"] = args.io_backend
    if not args.no_build:
        subprocess.run([sys.executable, str(ROOT / "scripts/build.py"), "--build-dir", str(output), "--tls", args.tls],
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
