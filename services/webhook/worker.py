import asyncio
import os
import uuid

import httpx
from celery import Celery, Task
from sqlalchemy import update
from sqlalchemy.ext.asyncio import create_async_engine

from models import PullRequest, Settings

redis_url = os.environ.get("REDIS_URL", "redis://redis:6379/0")
app = Celery("webhook", broker=redis_url, backend=redis_url)
app.conf.task_routes = {
    "analyze_pr": {"queue": "webhook"},
    "trigger_learning": {"queue": "learning"},
}


async def _mark_failed(pr_id: str) -> None:
    engine = create_async_engine(Settings().database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                update(PullRequest)
                .where(PullRequest.id == uuid.UUID(pr_id), PullRequest.status != "reviewed")
                .values(status="failed")
            )
    finally:
        await engine.dispose()


class AnalyzeTask(Task):
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        # Runs once all retries are used up. "failed" lets a redelivered webhook start over.
        asyncio.run(_mark_failed(args[0]))


@app.task(
    name="analyze_pr",
    base=AnalyzeTask,
    autoretry_for=(httpx.HTTPError,),
    retry_backoff=10,
    retry_backoff_max=300,
    max_retries=5,
)
def analyze_pr(pr_id: str, pr_number: int, repo_full_name: str, head_sha: str, installation_id: int):
    with httpx.Client() as client:
        response = client.post(
            "http://orchestrator:8002/analyze",
            json={
                "pr_id": pr_id,
                "pr_number": pr_number,
                "repo_full_name": repo_full_name,
                "head_sha": head_sha,
                "installation_id": installation_id,
            },
            timeout=120,
        )
        response.raise_for_status()


@app.task(name="trigger_learning")
def trigger_learning(repo_full_name: str, pr_id: str):
    with httpx.Client() as client:
        client.post(
            "http://learner:8004/learn",
            json={"repo_full_name": repo_full_name, "pr_id": pr_id},
            timeout=60,
        )
