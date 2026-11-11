"""Extension points (EXT-001): named registries that user code adds to, and plugin loading.

QuantLab's own choices (model kinds, labels, feature sets, data providers) are entries in a ``Registry``.
User code adds entries with a decorator, from one of three places:

* a file in ``QUANTLAB_HOME/plugins/`` (imported as ``quantlab_plugins.<file name>``),
* an installed package that declares the entry point group ``quantlab.plugins``,
* a notebook or script, by calling the decorator directly.

Plugins are ordinary Python and run with the user's rights, like strategies. They are loaded only where
they are used (research, ML, data fetches), never by the trading path. A plugin that fails to import is
reported and skipped: it cannot stop QuantLab from starting.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import inspect
import re
import sys
import traceback
import types
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Generic, TypeVar

T = TypeVar("T")

ENTRY_POINT_GROUP = "quantlab.plugins"
PLUGIN_PACKAGE = "quantlab_plugins"
_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,39}$")
_suspended = 0


class PluginError(RuntimeError):
    pass


@dataclass(frozen=True)
class Extension(Generic[T]):
    kind: str
    name: str
    obj: T
    meta: Mapping[str, Any]
    module: str
    source: Path | None
    builtin: bool

    @property
    def interactive(self) -> bool:
        """Defined in a notebook or a script run directly: there is no module to import it from again."""
        return self.module == "__main__"

    @property
    def from_plugin_file(self) -> bool:
        return self.module.startswith(PLUGIN_PACKAGE + ".")

    def describe(self) -> dict[str, Any]:
        origin = "built-in" if self.builtin else "notebook" if self.interactive else self.module
        return {"kind": self.kind, "name": self.name, "origin": origin, **dict(self.meta)}


def _source_of(obj: Any) -> Path | None:
    try:
        found = inspect.getsourcefile(obj)
    except TypeError:
        return None
    if not found:
        return None
    path = Path(found)
    return path if path.is_file() else None


class Registry(Generic[T]):
    """Named extensions of one kind. Built-in names are fixed; any other name may be registered again
    (the later definition wins, so re-running a notebook cell works)."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self._items: dict[str, Extension[T]] = {}
        REGISTRIES[kind] = self

    def register(self, name: str, obj: T, *, builtin: bool = False, **meta: Any) -> T:
        if _suspended:
            return obj
        if not _NAME.match(name):
            raise PluginError(
                f"invalid {self.kind} name {name!r}: lowercase letters, digits, '.', '_' or '-' (40 at most)"
            )
        existing = self._items.get(name)
        if existing is not None and existing.builtin:
            raise PluginError(f"{self.kind} {name!r} is built in and cannot be replaced; pick another name")
        self._items[name] = Extension(
            self.kind, name, obj, dict(meta), getattr(obj, "__module__", "") or "", _source_of(obj), builtin
        )
        return obj

    def get(self, name: str) -> Extension[T]:
        try:
            return self._items[name]
        except KeyError:
            hint = "".join(f"\n  plugin {r.origin} failed to load: {r.error}" for r in failures())
            raise PluginError(
                f"unknown {self.kind} {name!r} (available: {', '.join(self.names())}){hint}"
            ) from None

    def names(self) -> list[str]:
        return sorted(self._items)

    def all(self) -> list[Extension[T]]:
        return [self._items[n] for n in self.names()]

    def __contains__(self, name: object) -> bool:
        return name in self._items


REGISTRIES: dict[str, Registry[Any]] = {}


@contextmanager
def registration_suspended() -> Iterator[None]:
    """Run code whose decorators must not change the registries (a model's stored copy of its code)."""
    global _suspended
    _suspended += 1
    try:
        yield
    finally:
        _suspended -= 1


@dataclass(frozen=True)
class PluginLoad:
    origin: str  # file path or "entry point <name>"
    module: str
    error: str | None = None


@dataclass
class _State:
    loaded: dict[str, PluginLoad] = field(default_factory=dict)
    entry_points_done: bool = False


_state = _State()


def failures() -> list[PluginLoad]:
    return [r for r in _state.loaded.values() if r.error]


def loaded() -> list[PluginLoad]:
    return list(_state.loaded.values())


def _short_error(exc: BaseException) -> str:
    frames = traceback.extract_tb(exc.__traceback__)
    where = f" ({Path(frames[-1].filename).name}:{frames[-1].lineno})" if frames else ""
    return f"{type(exc).__name__}: {exc}{where}"


def _package(directory: Path) -> None:
    """``quantlab_plugins`` as a package over the plugin folder, so its files import (and unpickle) by
    name."""
    package = sys.modules.get(PLUGIN_PACKAGE)
    if package is None:
        package = types.ModuleType(PLUGIN_PACKAGE)
        package.__path__ = []
        sys.modules[PLUGIN_PACKAGE] = package
    if str(directory) not in package.__path__:
        package.__path__.append(str(directory))


def load_plugins(directory: Path | None = None, *, entry_points: bool = True) -> list[PluginLoad]:
    """Import every plugin once per process; returns what was loaded, with errors instead of raising."""
    if entry_points and not _state.entry_points_done:
        _state.entry_points_done = True
        for ep in importlib.metadata.entry_points(group=ENTRY_POINT_GROUP):
            origin = f"entry point {ep.name}"
            try:
                ep.load()
                _state.loaded[origin] = PluginLoad(origin, ep.value)
            except Exception as exc:  # a broken third-party plugin must not stop QuantLab
                _state.loaded[origin] = PluginLoad(origin, ep.value, _short_error(exc))
    if directory is not None and directory.is_dir():
        _package(directory)
        for path in sorted(directory.glob("*.py")):
            origin = str(path)
            if path.name.startswith("_") or origin in _state.loaded:
                continue
            module = f"{PLUGIN_PACKAGE}.{path.stem}"
            if not path.stem.isidentifier():
                _state.loaded[origin] = PluginLoad(
                    origin, module, "the file name must be a Python identifier (letters, digits, '_')"
                )
                continue
            try:
                importlib.import_module(module)
                _state.loaded[origin] = PluginLoad(origin, module)
            except Exception as exc:  # user code: report it, keep going
                sys.modules.pop(module, None)
                _state.loaded[origin] = PluginLoad(origin, module, _short_error(exc))
    return loaded()


def reset_for_tests() -> None:
    """Forget loaded plugins and every extension that is not built in."""
    for name in [m for m in sys.modules if m == PLUGIN_PACKAGE or m.startswith(PLUGIN_PACKAGE + ".")]:
        del sys.modules[name]
    _state.loaded.clear()
    _state.entry_points_done = False
    for registry in REGISTRIES.values():
        registry._items = {k: v for k, v in registry._items.items() if v.builtin}
