"""Search random runs for a failure, then shrink it to the smallest one."""
import random
from dataclasses import dataclass

from .model import FAULT_FROM, Payment, Pipeline


@dataclass
class Failure:
    bug: str | None
    seed: int
    partitions: list
    decisions: list
    problems: list
    trace: list
    original_steps: int = 0


def make_payments(rng, partitions=2, per_partition=6):
    """Slightly out-of-order payments, including some producer retries."""
    logs = []
    for p in range(partitions):
        log = []
        for i in range(per_partition):
            log.append(Payment(f"P{p}{i}", rng.choice("ABC"), rng.randrange(1, 10) * 10,
                               i * 5 + rng.randrange(0, 5)))
            if rng.random() < 0.15:
                log.append(log[-1])
        logs.append(log)
    return logs


def execute(partitions, decisions, bug):
    """Replay a run. When the decisions run out, take the safe first action."""
    remaining = iter(decisions)
    return Pipeline(partitions, lambda: next(remaining, 0), bug).run()


def hunt(bug=None, runs=2_000, first_seed=0):
    """Return the first failing run, or None if every run was correct."""
    for seed in range(first_seed, first_seed + runs):
        rng = random.Random(seed)
        partitions = make_payments(rng)
        decisions = []

        def decide():
            decisions.append(rng.randrange(1000))
            return decisions[-1]

        job = Pipeline(partitions, decide, bug).run()
        if job.problems():
            return Failure(bug, seed, partitions, decisions, job.problems(), job.trace, len(job.trace))
    return None


def nearby(decisions):
    """The same decisions, then versions with the last fault moved or swapped.

    Removing a payment shortens the run, so the fault that broke it has to
    move earlier to hit the same moment.
    """
    yield decisions
    for cut in range(1, 16):
        yield decisions[cut:]
    last = max((i for i, d in enumerate(decisions) if d >= FAULT_FROM), default=None)
    if last is None:
        return
    for cut in range(min(last, 16)):
        for fault in range(FAULT_FROM, FAULT_FROM + 3):
            yield decisions[:last - cut] + [fault]


def shrink(failure):
    """Remove payments and decisions while the run still fails.

    Smaller means fewer steps first, then fewer unusual decisions.
    """
    partitions, decisions = failure.partitions, failure.decisions

    def size(logs, picks):
        job = execute(logs, picks, failure.bug)
        if not job.problems():
            return None
        return len(job.trace), sum(1 for d in picks if d), len(picks)

    best = size(partitions, decisions)

    def attempt(logs, picks):
        nonlocal partitions, decisions, best
        new = size(logs, picks)
        if new and new < best:
            partitions, decisions, best = logs, picks, new
            return True
        return False

    improved = True
    while improved:
        improved = False
        for p in range(len(partitions)):
            for i in reversed(range(len(partitions[p]))):
                logs = [list(log) for log in partitions]
                del logs[p][i]
                improved |= any(attempt(logs, picks) for picks in nearby(decisions))
        chunk = max(1, len(decisions) // 2)
        while chunk:
            start = 0
            while start < len(decisions):
                end = start + chunk
                if attempt(partitions, decisions[:start] + decisions[end:]):
                    improved = True
                    continue
                zeros = [0] * len(decisions[start:end])
                quieter = decisions[:start] + zeros + decisions[end:]
                improved |= any(attempt(partitions, picks) for picks in nearby(quieter))
                start = end
            chunk //= 2

    job = execute(partitions, decisions, failure.bug)
    return Failure(failure.bug, failure.seed, partitions, decisions, job.problems(), job.trace,
                   failure.original_steps)
