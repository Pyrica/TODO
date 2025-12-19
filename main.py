from __future__ import annotations

import asyncio
import json
import time

from fastapi import (
    FastAPI,
    Request,
    HTTPException,
    BackgroundTasks,
    Depends,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlmodel import SQLModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from db import engine, get_db, TaskModel
from ws_manager import manager
from generator import auto_parser, run_task_generator_once


app = FastAPI(title="TODO API", version="1.0")
parser_task = None


class TaskCreate(BaseModel):
    title: str
    description: str


class TaskUpdate(BaseModel):
    title: str | None = None
    description: str | None = None
    done: bool | None = None


class Task(BaseModel):
    id: int
    title: str
    description: str
    done: bool = False


@app.on_event("startup")
async def on_startup():
    global parser_task
    async with engine.begin() as conn:
        await conn.run_sync(
            SQLModel.metadata.create_all
        )
    parser_task = asyncio.create_task(auto_parser())


@app.on_event("shutdown")
async def on_shutdown():
    global parser_task
    if parser_task and not parser_task.done():
        parser_task.cancel()
        try:
            await asyncio.wait_for(parser_task, timeout=5)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"]
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    start_time = time.time()
    response = await call_next(request)
    process_time = time.time() - start_time
    response.headers["X-Process-Time"] = str(process_time)
    print(f"Request to {request.url.path} processed in {process_time:.4f} seconds")
    return response


@app.get("/tasks", response_model=list[Task])
async def get_tasks_endpoint(db: AsyncSession = Depends(get_db)):
    stmnt = select(TaskModel)
    result = await db.execute(stmnt)
    return result.scalars().all()


@app.get("/tasks/{task_id}", response_model=Task)
async def get_task_endpoint(task_id: int, db: AsyncSession = Depends(get_db)):
    obj = await db.get(TaskModel, task_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Tasks not found")
    return obj


@app.post("/tasks", response_model=Task, status_code=201)
async def create_task_endpoint(task: TaskCreate, db: AsyncSession = Depends(get_db)):
    new_task = TaskModel(title=task.title, description=task.description)
    db.add(new_task)
    await db.commit()
    await db.refresh(new_task)

    await manager.broadcast_to_channel(
        "tasks",
        json.dumps({"event": "task_created", "task": new_task.model_dump()}, ensure_ascii=False)
    )
    return new_task


@app.patch("/tasks/{task_id}", response_model=Task)
async def update_task_endpoint(task_id: int, updated: TaskUpdate, db: AsyncSession = Depends(get_db)):
    stmt = select(TaskModel).where(TaskModel.id == task_id)
    result = await db.execute(stmt)
    task_obj = result.scalar_one_or_none()
    if task_obj is None:
        raise HTTPException(status_code=404, detail="Tasks not found")

    old_done_status = task_obj.done

    if updated.title is not None:
        task_obj.title = updated.title
    if updated.description is not None:
        task_obj.description = updated.description
    if updated.done is not None:
        task_obj.done = updated.done

    await db.commit()
    await db.refresh(task_obj)

    if updated.done is not None and old_done_status != task_obj.done:
        await manager.broadcast_to_channel(
            "tasks",
            json.dumps(
                {"event": "task_status_changed", "task": task_obj.model_dump(), "previous_done": old_done_status},
                ensure_ascii=False
            )
        )
    return task_obj


@app.delete("/tasks/{task_id}", status_code=204)
async def delete_task_endpoint(task_id: int, db: AsyncSession = Depends(get_db)):
    obj = await db.get(TaskModel, task_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Tasks not found")
    await db.delete(obj)
    await db.commit()
    return None


@app.post("/task-generator/run")
async def task_generator_run(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_task_generator_once)
    return {"status": "queued"}


@app.websocket("/ws/tasks")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            await manager.handle(data, websocket)
    except WebSocketDisconnect:
        await manager.disconnect(websocket)
