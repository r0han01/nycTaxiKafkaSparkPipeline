#!/usr/bin/env python3
"""
Run NYC Taxi producer unit tests
"""
import unittest
from pathlib import Path


def main() -> bool:
    project_root = Path(__file__).resolve().parents[2]
    tests_root = project_root / 'tests' / 'nycTaxiReplayProducer'
    loader = unittest.TestLoader()
    suite = loader.discover(str(tests_root), pattern='test*.py')
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return result.wasSuccessful()


if __name__ == "__main__":
    print("Running Test Suite")
    ok = main()
    raise SystemExit(0 if ok else 1)


