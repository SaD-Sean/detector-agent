"""Versioned server control API. No simulator or ESA imports."""

from contextlib import asynccontextmanager
import secrets

from fastapi import Depends, FastAPI, Header, HTTPException, Query

from . import __version__
from .models import FinishRequest, TaskRequest
from .service import CapacityError, Conflict, Manager


def create_app(directory="agent_runs", *, algorithms=None, token=None, **options):
    manager = Manager(directory, algorithms, **options)

    @asynccontextmanager
    async def lifespan(app):
        await manager.open()
        try:
            yield
        finally:
            await manager.close()

    def authorize(authorization: str | None = Header(default=None)):
        if token and not secrets.compare_digest((authorization or "").encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "需要有效的 Bearer token", headers={"WWW-Authenticate": "Bearer"})

    app = FastAPI(title="Telemetry Detector Agent", version=__version__, lifespan=lifespan,
                  dependencies=[Depends(authorize)])
    app.state.manager = manager

    def require(task_id):
        try:
            return manager.get(task_id)
        except KeyError:
            raise HTTPException(404, "任务不存在") from None

    @app.get("/v1/capabilities")
    async def capabilities():
        return dict(protocol_version="1.0", agent_version=__version__,
                    result_protocol="algorithm_json_v1",
                    telemetry_protocol="sdk_udp_v1", max_datagram_bytes=1200,
                    max_active_tasks=manager.max_tasks,
                    algorithms=[item.public() for item in manager.algorithms.values()])

    @app.post("/v1/tasks", status_code=202)
    async def create(request: TaskRequest):
        try:
            return manager.create(request)
        except CapacityError as exc:
            raise HTTPException(429, str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/v1/tasks")
    async def tasks(limit: int = Query(default=50, ge=1, le=200)):
        return {"tasks": [manager.get(item["task_id"]) for item in manager.store.tasks(limit)]}

    @app.get("/v1/tasks/{task_id}")
    async def task(task_id: str):
        return require(task_id)

    @app.post("/v1/tasks/{task_id}/finish", status_code=202)
    async def finish(task_id: str, request: FinishRequest):
        snapshot = require(task_id)
        active = manager.active.get(task_id)
        if active is None:
            if snapshot.get("finish_request") == request.model_dump():
                return snapshot
            raise HTTPException(409, "任务已结束，不能更改结束参数")
        try:
            active.finish(request)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return manager.get(task_id)

    @app.post("/v1/tasks/{task_id}/cancel")
    async def cancel(task_id: str):
        require(task_id)
        return await manager.cancel(task_id)

    @app.get("/v1/tasks/{task_id}/reports")
    async def reports(task_id: str, after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=200)):
        require(task_id)
        items = manager.store.reports(task_id, after, limit)
        return dict(reports=items, next_cursor=items[-1]["cursor"] if items else after)

    @app.get("/v1/tasks/{task_id}/results")
    async def results(task_id: str, after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=200)):
        require(task_id)
        items = manager.store.results(task_id, after, limit)
        return dict(results=items, next_cursor=items[-1]["cursor"] if items else after)

    @app.post("/v1/tasks/{task_id}/results/retry")
    @app.post("/v1/tasks/{task_id}/reports/retry")
    async def retry(task_id: str):
        require(task_id)
        return {"queued": manager.store.retry(task_id)}

    @app.get("/v1/tasks/{task_id}/events")
    async def events(task_id: str, after: int = Query(default=0, ge=0)):
        require(task_id)
        active = manager.active.get(task_id)
        if active is None:
            return dict(events=[], next_cursor=after, expired=True)
        items = [item for item in active.events if item["cursor"] > after]
        first = active.events[0]["cursor"] if active.events else active.event_cursor + 1
        return dict(events=items, next_cursor=items[-1]["cursor"] if items else after,
                    expired=after < first - 1)

    return app
