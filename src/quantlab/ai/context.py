"""Project context retrieval (AI-003): read and search docs, code and logs inside allow-listed folders.

Lookups are confined to the given roots, to text file types, and exclude anything named like a secret. Keyword
ranking (BM25) needs no embedding service, so it also works fully offline.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from quantlab.core.logging import redact_text

TEXT_SUFFIXES = frozenset({".md", ".py", ".toml", ".cs", ".ts", ".tsx", ".txt", ".yml", ".yaml"})
SENSITIVE = re.compile(r"(secret|credential|password|\.env|\.key$|\.pem$|token)", re.IGNORECASE)
EXCLUDED_PARTS = frozenset({".git", ".venv", "node_modules", "dist", "bin", "obj", "__pycache__"})
MAX_FILE_BYTES = 400_000
_WORD = re.compile(r"[A-Za-z0-9_]+")
_CHUNK_LINES = 30
_K1, _B = 1.5, 0.75


class ContextError(RuntimeError):
    pass


@dataclass(frozen=True)
class Hit:
    path: str
    line: int
    score: float
    excerpt: str


def _tokens(text: str) -> list[str]:
    return [w.lower() for w in _WORD.findall(text)]


class ProjectContext:
    """``roots``: label -> folder, e.g. {"docs": <repo>/docs, "strategies": <home>/strategies}."""

    def __init__(self, roots: Mapping[str, Path], logs_dir: Path | None = None) -> None:
        self._roots = {label: path.resolve() for label, path in roots.items() if path.is_dir()}
        self._logs = logs_dir

    @staticmethod
    def _allowed(relative: PurePosixPath) -> bool:
        return (
            relative.suffix in TEXT_SUFFIXES
            and not SENSITIVE.search(str(relative))
            and not set(relative.parts) & EXCLUDED_PARTS
        )

    def _files(self) -> list[tuple[str, Path]]:
        found = []
        for label, root in self._roots.items():
            for path in sorted(root.rglob("*")):
                if path.is_symlink() or not path.is_file():
                    continue
                relative = PurePosixPath(path.relative_to(root).as_posix())
                if self._allowed(relative) and path.stat().st_size <= MAX_FILE_BYTES:
                    found.append((f"{label}/{relative}", path))
        return found

    def read(self, reference: str, *, start: int = 1, lines: int = 200) -> str:
        """``reference``: ``<root label>/<relative path>``, as returned by ``search``."""
        label, _, rest = reference.partition("/")
        root = self._roots.get(label)
        relative = PurePosixPath(rest)
        if root is None or not rest or relative.is_absolute() or ".." in relative.parts or "\\" in rest:
            raise ContextError(f"path is outside the readable project folders: {reference!r}")
        if not self._allowed(relative):
            raise ContextError(f"this file type or name is not readable: {reference!r}")
        path = (root / rest).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise ContextError(f"file not found: {reference!r}")
        if path.stat().st_size > MAX_FILE_BYTES:
            raise ContextError(f"file too large: {reference!r}")
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
        first = max(start, 1) - 1
        count = min(max(lines, 1), 500)
        body = "\n".join(f"{i + first + 1}: {t}" for i, t in enumerate(content[first : first + count]))
        return redact_text(body) + f"\n[{len(content)} lines in total]"

    def search(self, query: str, limit: int = 8) -> list[Hit]:
        terms = list(dict.fromkeys(_tokens(query)))
        if not terms:
            raise ContextError("the search query has no words")
        chunks: list[tuple[str, int, list[str], Counter[str]]] = []
        for reference, path in self._files():
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
            for offset in range(0, len(lines), _CHUNK_LINES):
                block = lines[offset : offset + _CHUNK_LINES]
                chunks.append((reference, offset + 1, block, Counter(_tokens("\n".join(block)))))
        if not chunks:
            return []
        average = sum(sum(c[3].values()) for c in chunks) / len(chunks) or 1.0
        frequency = {t: sum(1 for c in chunks if t in c[3]) for t in terms}
        scored = []
        for reference, line, block, counts in chunks:
            length = sum(counts.values())
            score = 0.0
            for term in terms:
                tf = counts.get(term, 0)
                if tf:
                    idf = math.log(1 + (len(chunks) - frequency[term] + 0.5) / (frequency[term] + 0.5))
                    score += idf * tf * (_K1 + 1) / (tf + _K1 * (1 - _B + _B * length / average))
            if score > 0:
                scored.append((score, reference, line, block))
        scored.sort(key=lambda s: -s[0])
        return [
            Hit(reference, line, round(score, 3), redact_text("\n".join(block[:12]))[:700])
            for score, reference, line, block in scored[: max(1, min(limit, 20))]
        ]

    def tail_logs(self, lines: int = 100) -> str:
        path = None if self._logs is None else self._logs / "quantlab.log"
        if path is None or not path.is_file():
            return "no log file"
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return redact_text("\n".join(content[-max(1, min(lines, 500)) :]))
