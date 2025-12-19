from __future__ import annotations

from fastapi import WebSocket


class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    async def handle(self, data: str, websocket: WebSocket):
        if data == "spec":
            await websocket.send_text("spec ok")
        elif data == "close":
            await self.disconnect(websocket)
        else:
            await websocket.send_text(data)

    async def disconnect(self, websocket: WebSocket):
        try:
            await websocket.close()
        except Exception:
            pass
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast_to_channel(self, channel: str, message: str):
        dead = []
        for ws in list(self.active_connections):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            if ws in self.active_connections:
                self.active_connections.remove(ws)


manager = ConnectionManager()
