from datetime import UTC, datetime
from uuid import uuid4

import pytest

from dataflow.automation.models import Attempt, PipelineExecution
from dataflow.automation.service import Failure, finish
from dataflow.config import Settings


def test_retry_backoff_is_exponential_bounded_and_persisted() -> None:
    settings = Settings(automation_retry_base_seconds=2, automation_retry_max_seconds=3)
    failure = Failure("temporary", "Temporary failure.", True)
    for number, delay in [(1, 2), (2, 3), (3, None)]:
        row = PipelineExecution(attempt_count=number, max_attempts=3, status="running")
        attempt = Attempt(number=number, status="running")
        finish(row, attempt, failure, settings)
        assert attempt.status == "failed"
        if delay is None:
            assert row.status == "failed" and row.next_attempt_at is None and row.finished_at
        else:
            assert row.status == "retry_wait" and row.finished_at is None
            assert (row.next_attempt_at - attempt.finished_at).total_seconds() == delay


@pytest.mark.anyio
async def test_scheduler_disabled_never_acquires_leadership(monkeypatch):
    from dataflow.automation import scheduler

    def unexpected(*_args):
        pytest.fail("Disabled scheduler must not acquire a database lock.")

    monkeypatch.setattr(scheduler, "automation_lock", unexpected)
    assert not await scheduler.run_scheduler(None, Settings(automation_scheduler_enabled=False))


def test_persisted_schedule_reconciliation_and_default_controls():
    from dataflow.automation.scheduler import reconcile

    class Scheduler:
        def __init__(self):
            self.jobs = {}

        def add_job(self, _trigger, kind, **kwargs):
            assert kind == "interval"
            self.jobs[kwargs["id"]] = kwargs

        def remove_job(self, identifier):
            del self.jobs[identifier]

    scheduler = Scheduler()
    interrupted, ordinary = uuid4(), uuid4()
    before = datetime.now(UTC)
    installed = reconcile(scheduler, {}, {interrupted: (60, True), ordinary: (90, False)}, None)
    assert scheduler.jobs[str(interrupted)]["next_run_time"] >= before
    assert scheduler.jobs[str(ordinary)]["max_instances"] == 1
    assert scheduler.jobs[str(ordinary)]["coalesce"] is True
    assert "next_run_time" not in scheduler.jobs[str(ordinary)]
    installed = reconcile(scheduler, installed, {ordinary: (120, False)}, None)
    assert str(interrupted) not in scheduler.jobs
    assert scheduler.jobs[str(ordinary)]["seconds"] == 120
    assert installed == {ordinary: 120}
