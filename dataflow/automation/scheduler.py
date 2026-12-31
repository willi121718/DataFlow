import asyncio
import logging
from datetime import UTC, datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from dataflow.config import Settings
from dataflow.database import create_database_engine

from .locking import automation_lock
from .models import Job, PipelineExecution
from .schemas import JobProblem
from .service import ACTIVE, run_job

logger = logging.getLogger(__name__)


def scheduled_jobs(sessions: sessionmaker[Session], minimum: int) -> dict:
    active = (
        select(PipelineExecution.id)
        .where(PipelineExecution.job_id == Job.id, PipelineExecution.status.in_(ACTIVE))
        .exists()
    )
    with sessions() as session:
        return {
            identifier: (seconds, resume)
            for identifier, seconds, resume in session.execute(
                select(Job.id, Job.interval_seconds, active).where(
                    Job.enabled, Job.interval_seconds >= minimum
                )
            )
        }


def reconcile(scheduler: AsyncIOScheduler, previous: dict, desired: dict, trigger) -> dict:
    for identifier in previous.keys() - desired.keys():
        scheduler.remove_job(str(identifier))
    for identifier, (seconds, resume) in desired.items():
        if previous.get(identifier) == seconds:
            continue
        immediate = {"next_run_time": datetime.now(UTC)} if resume else {}
        scheduler.add_job(
            trigger,
            "interval",
            seconds=seconds,
            args=[identifier],
            id=str(identifier),
            replace_existing=True,
            coalesce=True,
            max_instances=1,
            misfire_grace_time=30,
            **immediate,
        )
    return {identifier: seconds for identifier, (seconds, _) in desired.items()}


async def run_scheduler(
    sessions: sessionmaker[Session],
    settings: Settings,
    stop: asyncio.Event | None = None,
) -> bool:
    if not settings.automation_scheduler_enabled:
        logger.info("Scheduler is disabled.")
        return False
    stop = stop if stop is not None else asyncio.Event()
    active: set[asyncio.Task] = set()
    with automation_lock(sessions, "scheduler") as leader:
        if leader is None:
            logger.warning("A scheduler instance already holds leadership.")
            return False
        backend_id = leader.scalar(select(func.pg_backend_pid()))
        leader.commit()
        scheduler = AsyncIOScheduler(timezone=UTC, event_loop=asyncio.get_running_loop())

        async def trigger(job_id):
            if stop.is_set():
                return
            task = asyncio.current_task()
            active.add(task)
            try:
                result, _ = await run_job(sessions, settings, job_id, "scheduled")
                logger.info("Scheduled execution finished", extra={"execution_id": str(result.id)})
            except JobProblem as error:
                logger.info(
                    "Scheduled trigger skipped", extra={"code": error.code, "job_id": str(job_id)}
                )
            except Exception:
                logger.error("Scheduled trigger failed", extra={"job_id": str(job_id)})
            finally:
                active.discard(task)

        scheduler.start()
        installed: dict = {}
        try:
            while not stop.is_set():
                if leader.invalidated or leader.scalar(select(func.pg_backend_pid())) != backend_id:
                    logger.error("Scheduler lost its database leadership connection.")
                    return False
                leader.commit()
                installed = reconcile(
                    scheduler,
                    installed,
                    scheduled_jobs(sessions, settings.automation_min_interval_seconds),
                    trigger,
                )
                try:
                    await asyncio.wait_for(
                        stop.wait(), timeout=settings.automation_scheduler_refresh_seconds
                    )
                except TimeoutError:
                    continue
        except SQLAlchemyError:
            logger.error("Scheduler stopped after a database operation failed.")
            return False
        finally:
            stop.set()
            scheduler.pause()
            if active:
                await asyncio.gather(*active, return_exceptions=True)
            scheduler.shutdown(wait=False)
        return True


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    if not settings.automation_scheduler_enabled:
        logger.info("Scheduler is disabled.")
        return 0
    if settings.database_url is None:
        logger.error("Configure the dedicated DataFlow PostgreSQL database.")
        return 1
    engine = create_database_engine(settings.database_url)
    try:
        return 0 if asyncio.run(run_scheduler(sessionmaker(engine), settings)) else 1
    except KeyboardInterrupt:
        return 0
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
