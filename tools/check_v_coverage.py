#!/usr/bin/env python3
"""Gate per-file line coverage from `v cover --json` using exact report paths."""

import argparse
import json
from fractions import Fraction
from pathlib import Path


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key!r}")
        result[key] = value
    return result


def invalid_constant(value):
    raise ValueError(f"invalid JSON numeric constant: {value}")


def coverage(report):
    data = json.loads(report.read_text(encoding="utf-8"), object_pairs_hook=unique_keys,
                      parse_constant=invalid_constant)
    if not isinstance(data, dict) or not isinstance(data.get("files"), list):
        raise ValueError("expected a v cover report with a files array")
    files = {}
    for row in data["files"]:
        if not isinstance(row, dict) or not isinstance(row.get("file"), str) or not row["file"]:
            raise ValueError("invalid file entry")
        path, covered, points = row["file"], row.get("covered"), row.get("points")
        if path in files or type(covered) is not int or type(points) is not int or not 0 <= covered <= points:
            raise ValueError(f"duplicate file or invalid coverage counts: {path!r}")
        files[path] = covered, points
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--fail-under", required=True, metavar="PERCENT")
    parser.add_argument("--expect", action="append", required=True, metavar="PATH")
    args = parser.parse_args()
    try:
        threshold = Fraction(args.fail_under)
        if not 0 <= threshold <= 100 or not all(args.expect):
            raise ValueError("threshold must be in [0, 100] and expected paths must be nonempty")
        files = coverage(args.report)
    except (OSError, ValueError, ZeroDivisionError) as err:
        parser.error(str(err))
    expected = sorted(set(args.expect))
    failed = not any(files.get(path, (0, 0))[1] for path in expected)
    if failed:
        print("No instrumented points for the expected files")
    for path in expected:
        if path not in files:
            print(f"{path}: 0.00% (missing)")
            failed |= threshold > 0
            continue
        covered, points = files[path]
        if not points:
            print(f"{path}: no instrumented points")
            failed = True
            continue
        percentage = Fraction(100 * covered, points)
        print(f"{path}: {float(percentage):.2f}% ({covered}/{points})")
        failed |= percentage < threshold
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
