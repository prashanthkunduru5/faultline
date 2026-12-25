"""Write failures as one self-contained HTML page with a step-by-step replay."""
import json
from pathlib import Path

from .model import BUGS


def write_report(failures, runs, path):
    data = {
        "runs": runs,
        "failures": [
            {
                "bug": f.bug,
                "about": BUGS[f.bug],
                "found": f.seed + 1,
                "before": f.original_steps,
                "logs": [[[p.id, p.account, p.amount, p.time] for p in log] for log in f.partitions],
                "problems": f.problems,
                "trace": f.trace,
            }
            for f in failures
        ],
    }
    template = Path(__file__).with_name("template.html").read_text(encoding="utf-8")
    payload = json.dumps(data, separators=(",", ":")).replace("<", "\\u003c")
    Path(path).write_text(template.replace("__DATA__", payload), encoding="utf-8")
