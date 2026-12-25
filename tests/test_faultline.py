import pytest

from faultline.model import BUGS, Payment
from faultline.report import write_report
from faultline.search import execute, hunt, shrink


def test_correct_pipeline_survives_random_faults():
    assert hunt(None, runs=3_000) is None


@pytest.mark.parametrize("bug", BUGS)
def test_every_bug_is_found_and_shrunk(bug):
    failure = hunt(bug, runs=5_000)
    assert failure, f"{bug} was not found"
    small = shrink(failure)
    assert small.problems
    assert len(small.trace) < len(failure.trace)


@pytest.mark.parametrize("bug", BUGS)
def test_the_correct_pipeline_survives_the_shrunk_failure(bug):
    small = shrink(hunt(bug, runs=5_000))
    assert execute(small.partitions, small.decisions, None).problems() == []


def test_a_replay_is_identical():
    small = shrink(hunt("blind_retry", runs=5_000))
    assert execute(small.partitions, small.decisions, small.bug).trace == small.trace


def test_the_checker_notices_wrong_rows():
    job = execute([[Payment("P1", "A", 10, 1)], [Payment("P2", "B", 20, 2)]], [], None)
    assert job.problems() == []
    name = job.table.committed[0]
    job.table.files[name] = []
    assert job.problems()[0][0] == "MISSING"


def test_report_is_written(tmp_path):
    path = tmp_path / "report.html"
    write_report([shrink(hunt("no_dedupe"))], 10, path)
    page = path.read_text(encoding="utf-8")
    assert "__DATA__" not in page and "no_dedupe" in page
