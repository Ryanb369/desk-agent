"""Tiny in-process pub/sub used by /ws/events. Payloads are compact task dicts only."""
from __future__ import annotations

import asyncio
import json
from typing import Any, Callable

from fastapi import WebSocket


class EventHub:
    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()
        self.taps: list[Callable[[dict], None]] = []  # in-process listeners, called with every payload
        self._lock = asyncio.Lock()

    async def register(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.add(ws)

    async def unregister(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(ws)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        for tap in list(self.taps):
            tap(payload)
        data = json.dumps(payload, default=str)
        async with self._lock:
            clients = list(self._clients)
        dead = []
        for ws in clients:
            try:
                await ws.send_text(data)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                for ws in dead:
                    self._clients.discard(ws)
