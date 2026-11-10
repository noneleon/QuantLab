"""Process supervision and auto-restart (OPS-003).

Restarts a long-running command when it exits abnormally, with growing back-off, and gives up loudly when
it keeps
failing. A clean exit (code 0) is not restarted. Restarting is only safe because the watched programs
reconcile
with the broker before doing anything else and never resubmit orders.
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass
class WatchStatus:
    name: str
    state: str  # running | backoff | stopped | gave_up
    restarts: int = 0
    last_exit_code: int | None = None
    updated_at: str = ""


class Watchdog:
    def __init__(
        self,
        name: str,
        argv: Sequence[str],
        status_file: Path,
        *,
        max_restarts_per_hour: int = 6,
        initial_backoff_s: float = 2.0,
        max_backoff_s: float = 300.0,
        stop: threading.Event | None = None,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_restarts_per_hour < 1:
            raise ValueError("max_restarts_per_hour must be positive")
        self._argv = list(argv)
        self._file = status_file
        self._limit = max_restarts_per_hour
        self._initial = initial_backoff_s
        self._maximum = max_backoff_s
        self._stop = stop or threading.Event()
        self._now = now
        self.status = WatchStatus(name, "stopped")

    def _write(self, state: str) -> None:
        self.status.state = state
        self.status.updated_at = datetime.now(UTC).isoformat()
        self._file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._file.with_suffix(".tmp")
        temporary.write_text(json.dumps(asdict(self.status), indent=1), encoding="utf-8")
        temporary.replace(self._file)

    def _run_once(self) -> int:
        process = subprocess.Popen(self._argv)
        try:
            while True:
                try:
                    return process.wait(timeout=0.2)
                except subprocess.TimeoutExpired:
                    if self._stop.is_set():
                        process.terminate()
                        try:
                            return process.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            return process.wait()
        except BaseException:
            process.terminate()
            raise

    def run(self) -> WatchStatus:
        """Until a clean exit, a stop request, or too many restarts in one hour."""
        backoff = self._initial
        recent: list[float] = []
        while not self._stop.is_set():
            self._write("running")
            started = self._now()
            code = self._run_once()
            self.status.last_exit_code = code
            if code == 0 or self._stop.is_set():
                break
            now = self._now()
            if now - started > self._maximum:  # it ran for a while: this is a new failure, not a crash loop
                backoff = self._initial
            recent = [t for t in recent if now - t < 3600]
            if len(recent) >= self._limit:
                self._write("gave_up")
                return self.status
            recent.append(now)
            self.status.restarts += 1
            self._write("backoff")
            if self._stop.wait(backoff):
                break
            backoff = min(backoff * 2, self._maximum)
        self._write("stopped")
        return self.status
