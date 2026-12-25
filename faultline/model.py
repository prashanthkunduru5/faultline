"""A small, fully deterministic model of an exactly-once streaming job.

Partitioned log -> sources -> keyed shuffle -> windowed sums -> table.

It has the parts where exactly-once usually goes wrong: checkpoint barriers,
event-time watermarks, staged files, and commits whose reply can get lost.
Every scheduling decision comes from a list of numbers, so any run can be
replayed exactly.
"""
from collections import Counter, deque
from copy import deepcopy
from dataclasses import dataclass

WINDOW = 10        # event-time window size
DISORDER = 4       # how far out of order one partition can be
END = 10**9        # watermark that means "no more data"
FAULT_FROM = 950   # decisions at or above this try to inject a fault

BUGS = {
    "blind_retry": "Retries a commit without checking if it already worked",
    "no_dedupe": "Trusts the producer never to send a payment twice",
    "max_watermark": "Uses the fastest partition's watermark instead of the slowest",
    "first_barrier": "Snapshots state at the first barrier instead of waiting for all",
    "early_commit": "Commits files before the checkpoint is complete",
    "forgotten_commit": "Forgets files that were staged but not committed before a crash",
    "eager_cleanup": "Orphan cleanup deletes files that are still waiting to be committed",
}


@dataclass(frozen=True)
class Payment:
    id: str
    account: str
    amount: int
    time: int


class Table:
    """Iceberg-style table: rows are visible only once their file is committed."""

    def __init__(self):
        self.files = {}      # every file in storage: name -> rows
        self.snapshots = []  # one (checkpoint id, file names) entry per commit

    @property
    def last_checkpoint(self):
        return max((c for c, _ in self.snapshots), default=0)

    @property
    def committed(self):
        return [name for _, names in self.snapshots for name in names]

    def rows(self):
        return [row for name in self.committed for row in self.files.get(name, [])]


class Aggregator:
    """Sums payments per account and window, with barrier alignment."""

    def __init__(self, inputs):
        self.sums = {}
        self.seen = set()
        self.watermarks = [-1] * inputs
        self.ready = []        # closed windows, not staged yet
        self.barriers = set()  # inputs whose barrier has arrived

    def state(self):
        return deepcopy((self.sums, self.seen, self.watermarks, self.ready))

    def restore(self, state):
        self.sums, self.seen, self.watermarks, self.ready = deepcopy(state)
        self.barriers = set()


class Pipeline:
    def __init__(self, partitions, decide, bug=None, aggregators=2, max_crashes=3):
        self.log = partitions
        self.decide = decide
        self.bug = bug
        self.inputs = len(partitions)
        self.aggs = [Aggregator(self.inputs) for _ in range(aggregators)]
        self.offsets = [0] * self.inputs
        self.channels = {(p, a): deque() for p in range(self.inputs) for a in range(aggregators)}
        self.table = Table()
        self.crashes_left = max_crashes
        self.next_id = 1
        self.running = None    # checkpoint in progress
        self.completed = {}    # durable: checkpoint id -> staged file names
        self.uncommitted = []  # completed checkpoints waiting for the table
        self.restore_point = (list(self.offsets), [a.state() for a in self.aggs])
        self.dirty = False
        self.trace = []

    # ---- scheduling -----------------------------------------------------

    def run(self, max_steps=20_000):
        for _ in range(max_steps):
            normal, faults = self.actions()
            if not normal:
                return self
            pick = self.decide()
            pool = faults if faults and pick >= FAULT_FROM else normal
            action, *args = pool[pick % len(pool)]
            self.record(action(*args))
        raise RuntimeError("the job did not finish")

    def actions(self):
        """Possible next steps. Always taking the first one finishes the job."""
        normal = []
        for (p, a), channel in self.channels.items():
            if channel and p not in self.aggs[a].barriers:
                normal.append((self.deliver, p, a))
        if self.uncommitted:
            normal.append((self.commit,))
        if self.running:
            for p in range(self.inputs):
                if p not in self.running["offsets"]:
                    normal.append((self.send_barrier, p))
        for p in range(self.inputs):
            if self.offsets[p] <= len(self.log[p]):
                normal.append((self.read, p))
        if self.dirty and not self.running:
            normal.append((self.start_checkpoint,))

        faults = []
        if self.crashes_left:
            faults.append((self.crash,))
            if self.uncommitted:
                faults.append((self.commit_without_reply,))
        if self.orphans():
            faults.append((self.clean_orphans,))
        return normal, faults

    # ---- data path ------------------------------------------------------

    def read(self, p):
        offset = self.offsets[p]
        self.offsets[p] += 1
        self.dirty = True
        if offset == len(self.log[p]):
            self.broadcast(p, ("watermark", END))
            return "read", f"Partition {p} has no more payments"
        pay = self.log[p][offset]
        target = sum(map(ord, pay.account)) % len(self.aggs)
        self.channels[p, target].append(("payment", pay))
        newest = max(x.time for x in self.log[p][: offset + 1])
        self.broadcast(p, ("watermark", newest - DISORDER))
        return "read", f"Partition {p} reads {pay.id} (account {pay.account}, ${pay.amount})"

    def broadcast(self, p, message):
        for a in range(len(self.aggs)):
            self.channels[p, a].append(message)

    def deliver(self, p, a):
        kind, value = self.channels[p, a].popleft()
        agg = self.aggs[a]
        if kind == "payment":
            return self.add(agg, a, value)
        if kind == "barrier":
            return self.align(agg, p, a, value)
        agg.watermarks[p] = max(agg.watermarks[p], value)
        return self.close_windows(agg, a)

    def watermark(self, agg):
        combine = max if self.bug == "max_watermark" else min
        return combine(agg.watermarks)

    def add(self, agg, a, pay):
        if self.bug != "no_dedupe":
            if pay.id in agg.seen:
                return "skip", f"Aggregator {a} skips {pay.id}, already counted"
            agg.seen.add(pay.id)
        start = pay.time // WINDOW * WINDOW
        if start + WINDOW <= self.watermark(agg):
            return "drop", f"Aggregator {a} drops {pay.id}: its window is already closed"
        key = (pay.account, start)
        agg.sums[key] = agg.sums.get(key, 0) + pay.amount
        return "add", f"Aggregator {a} adds {pay.id} to account {pay.account}, window {start}"

    def close_windows(self, agg, a):
        closed = sorted(k for k in agg.sums if k[1] + WINDOW <= self.watermark(agg))
        for key in closed:
            agg.ready.append((*key, agg.sums.pop(key)))
        if not closed:
            return "time", f"Aggregator {a} moves its clock"
        names = ", ".join(f"{account}@{start}" for account, start in closed)
        return "close", f"Aggregator {a} closes {names}"

    # ---- checkpoints ----------------------------------------------------

    def start_checkpoint(self):
        cid, self.next_id = self.next_id, self.next_id + 1
        self.running = {"id": cid, "offsets": {}, "states": {}, "files": []}
        self.dirty = False
        return "checkpoint", f"Checkpoint {cid} starts"

    def send_barrier(self, p):
        self.running["offsets"][p] = self.offsets[p]
        self.broadcast(p, ("barrier", self.running["id"]))
        return "barrier", f"Partition {p} sends the barrier for checkpoint {self.running['id']}"

    def align(self, agg, p, a, cid):
        if self.bug == "first_barrier":
            if not self.running or cid != self.running["id"]:
                return "barrier", f"Aggregator {a} ignores an old barrier"
            if a in self.running["states"]:
                return self.finish("barrier", f"Aggregator {a} ignores a later barrier")
            return self.snapshot(agg, a, cid)
        agg.barriers.add(p)
        if len(agg.barriers) < self.inputs:
            return "barrier", f"Aggregator {a} pauses partition {p} and waits for the other barriers"
        agg.barriers = set()
        return self.snapshot(agg, a, cid)

    def snapshot(self, agg, a, cid):
        name = f"file-{cid}-{a}"
        rows, agg.ready = agg.ready, []
        if rows:
            self.table.files[name] = rows
            if self.bug == "early_commit":
                self.table.snapshots.append((cid, [name]))
            else:
                self.running["files"].append(name)
        self.running["states"][a] = agg.state()
        text = f"Aggregator {a} saves its state" + (f" and stages {name}" if rows else "")
        return self.finish("snapshot", text)

    def finish(self, kind, text):
        """The checkpoint is complete once every source and aggregator has reported."""
        done = self.running
        if len(done["states"]) < len(self.aggs) or len(done["offsets"]) < self.inputs:
            return kind, text
        self.running = None
        cid = done["id"]
        self.restore_point = (
            [done["offsets"][p] for p in range(self.inputs)],
            [done["states"][a] for a in range(len(self.aggs))],
        )
        self.completed[cid] = done["files"]
        if done["files"]:
            self.uncommitted.append(cid)
        return "complete", f"{text}. Checkpoint {cid} is complete"

    # ---- commits --------------------------------------------------------

    def write_snapshot(self, cid):
        """Commit once per checkpoint. The table remembers which ones it has."""
        if self.bug != "blind_retry" and cid <= self.table.last_checkpoint:
            return False
        self.table.snapshots.append((cid, self.completed[cid]))
        return True

    def commit(self):
        cid = self.uncommitted.pop(0)
        if self.write_snapshot(cid):
            return "commit", f"Checkpoint {cid} is committed to the table"
        return "commit", f"Checkpoint {cid} was already in the table, nothing to do"

    # ---- faults ---------------------------------------------------------

    def commit_without_reply(self):
        self.crashes_left -= 1
        cid = self.uncommitted[0]
        self.write_snapshot(cid)
        return "fault", f"Checkpoint {cid} is committed, but the reply gets lost. The job will retry"

    def crash(self):
        self.crashes_left -= 1
        offsets, states = self.restore_point
        self.offsets = list(offsets)
        for agg, state in zip(self.aggs, states):
            agg.restore(state)
        for channel in self.channels.values():
            channel.clear()
        self.running = None
        self.dirty = True
        latest = max(self.completed, default=0)
        if self.bug == "forgotten_commit":
            self.uncommitted = []
        elif self.bug == "blind_retry":
            self.uncommitted = [latest] if self.completed.get(latest) else []
        else:
            done = self.table.last_checkpoint
            self.uncommitted = [c for c, files in sorted(self.completed.items()) if files and c > done]
        return "fault", f"The job crashes and restarts from checkpoint {latest or 'zero'}"

    def orphans(self):
        """Files in storage that cleanup thinks nobody needs."""
        keep = set(self.table.committed)
        if self.bug != "eager_cleanup":
            keep.update(f for c in self.uncommitted for f in self.completed[c])
            keep.update(self.running["files"] if self.running else [])
        return [f for f in self.table.files if f not in keep]

    def clean_orphans(self):
        names = self.orphans()
        for name in names:
            del self.table.files[name]
        return "cleanup", f"Orphan cleanup deletes {', '.join(names)}"

    # ---- result ---------------------------------------------------------

    def record(self, event):
        kind, text = event
        self.trace.append({
            "kind": kind,
            "text": text,
            "offsets": [min(o, len(log)) for o, log in zip(self.offsets, self.log)],
            "channels": [[f"{p}", f"{a}", [self.label(m) for m in c]] for (p, a), c in self.channels.items()],
            "aggs": [
                {"sums": [[k[0], k[1], v] for k, v in sorted(g.sums.items())],
                 "ready": [list(r) for r in g.ready], "paused": sorted(g.barriers)}
                for g in self.aggs
            ],
            "waiting": [f for c in self.uncommitted for f in self.completed[c]],
            "table": [[list(r) for r in self.table.files.get(f, [])] for f in self.table.committed],
        })

    @staticmethod
    def label(message):
        kind, value = message
        return value.id if kind == "payment" else "|" if kind == "barrier" else "."

    def problems(self):
        """Compare the table with the right answer, one row at a time."""
        unique = {pay.id: pay for log in self.log for pay in log}
        expected = Counter()
        for pay in unique.values():
            expected[pay.account, pay.time // WINDOW * WINDOW] += pay.amount
        actual = {}
        for account, start, total in self.table.rows():
            actual.setdefault((account, start), []).append(total)
        found = []
        for key in sorted(expected.keys() | actual.keys()):
            totals, where = actual.get(key, []), f"account {key[0]}, window {key[1]}"
            if not totals:
                found.append(("MISSING", f"{where}: ${expected[key]} never reached the table"))
            elif sum(totals) > expected[key]:
                found.append(("OVERCOUNT", f"{where}: ${sum(totals)} in the table, should be ${expected[key]}"))
            elif sum(totals) < expected[key]:
                found.append(("UNDERCOUNT", f"{where}: ${sum(totals)} in the table, should be ${expected[key]}"))
        return found
