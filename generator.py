from __future__ import annotations

import asyncio
import json

import httpx

from db import DBSession, TaskModel
from ws_manager import manager


async def run_task_generator_once():
    url = "https://dummyjson.com/todos?limit=3"

    async with httpx.AsyncClient(timeout=10) as client:
        r = await client.get(url)
        r.raise_for_status()
        data = r.json()

    items = data.get("todos", [])

    db = DBSession()
    try:
        created = 0
        for it in items:
            db.add(TaskModel(
                title=str(it.get("todo", "auto task"))[:200],
                description="generated via httpx",
                done=bool(it.get("completed", False)),
            ))
            created += 1

        await db.commit()

        await manager.broadcast_to_channel(
            "tasks",
            json.dumps({"event": "generator_created", "count": created}, ensure_ascii=False)
        )
    finally:
        await db.close()


async def auto_parser():
    while True:
        try:
            await run_task_generator_once()
        except Exception as e:
            print("auto_parser error:", repr(e))
            await asyncio.sleep(60)
        await asyncio.sleep(60)
