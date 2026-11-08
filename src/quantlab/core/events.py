"""In-process event bus (CORE-006): notifications for the API server's WebSocket.

Publishers never block: each subscriber has a bounded buffer and a slow one loses its oldest events and is
told how
many. Events are notifications, never a source of truth or a way to request an action. Orders are not
driven by this
bus: other processes (CLI, supervisor) do not share it.
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

_BUFFER = 1000


@dataclass(frozen=True)
class Event:
    topic: str
    data: dict[str, Any]
    at: str


class Subscription:
    def __init__(self, bus: EventBus, topics: frozenset[str] | None) -> None:
        self._bus = bus
        self._topics = topics
        self._queue: deque[Event] = deque(maxlen=_BUFFER)
        self._dropped = 0

    def _offer(self, event: Event) -> None:
        if self._topics is not None and event.topic not in self._topics:
            return
        if len(self._queue) == self._queue.maxlen:
            self._dropped += 1
        self._queue.append(event)

    def drain(self) -> tuple[list[Event], int]:
        """Everything buffered since the last call, and how many older events were lost."""
        with self._bus._lock:
            events = list(self._queue)
            self._queue.clear()
            dropped, self._dropped = self._dropped, 0
        return events, dropped

    def close(self) -> None:
        self._bus._remove(self)


class EventBus:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: list[Subscription] = []

    def subscribe(self, topics: frozenset[str] | None = None) -> Subscription:
        subscription = Subscription(self, topics)
        with self._lock:
            self._subscribers.append(subscription)
        return subscription

    def _remove(self, subscription: Subscription) -> None:
        with self._lock:
            if subscription in self._subscribers:
                self._subscribers.remove(subscription)

    def publish(self, topic: str, data: dict[str, Any]) -> None:
        event = Event(topic, data, datetime.now(UTC).isoformat())
        with self._lock:
            for subscription in self._subscribers:
                subscription._offer(event)
