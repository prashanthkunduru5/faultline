"""Command line: python -m faultline [--bug NAME] [--runs N] [--html FILE]"""
import argparse
import sys
import time

from .model import BUGS
from .report import write_report
from .search import hunt, shrink


def main():
    parser = argparse.ArgumentParser(prog="faultline", description=__doc__)
    parser.add_argument("--bug", choices=BUGS, help="look at one bug only")
    parser.add_argument("--runs", type=int, default=5_000, help="random runs per version")
    parser.add_argument("--html", help="write a visual replay to this file")
    args = parser.parse_args()

    started = time.time()
    failure = hunt(None, args.runs)
    if failure:
        print(f"The correct pipeline failed at seed {failure.seed}: {failure.problems}")
        return 1
    print(f"Correct pipeline: {args.runs:,} random runs, 0 problems ({time.time() - started:.1f}s)\n")

    failures, missed = [], []
    for bug in [args.bug] if args.bug else BUGS:
        failure = hunt(bug, args.runs)
        if not failure:
            missed.append(bug)
            print(f"{bug}: not found in {args.runs:,} runs\n")
            continue
        small = shrink(failure)
        failures.append(small)
        payments = sum(map(len, small.partitions))
        print(f"{bug}: {BUGS[bug]}")
        print(f"  Found on run {small.seed + 1}. Shrunk from {small.original_steps} steps "
              f"to {len(small.trace)}, with {payments} payment{'s' if payments != 1 else ''}.")
        for kind, text in small.problems:
            print(f"  {kind}: {text}")
        for step in small.trace:
            if step["kind"] in ("fault", "cleanup", "drop"):
                print(f"  Cause: {step['text']}")
        print()

    if args.html:
        write_report(failures, args.runs, args.html)
        print(f"Replay written to {args.html}")
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())
