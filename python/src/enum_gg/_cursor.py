import asyncio
import os
from pathlib import Path
from typing import Protocol


class CursorStore(Protocol):
    """Remembers the last event your bot finished, so a restart misses nothing."""

    async def load(self) -> str | None: ...

    async def save(self, cursor: str, /) -> None: ...


class FileCursor:
    """Keeps the cursor in a small file. Put it on a disk that survives a redeploy."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)

    async def load(self) -> str | None:
        return await asyncio.to_thread(self._load)

    async def save(self, cursor: str, /) -> None:
        # In a thread: a slow disk must not hold up your event loop.
        await asyncio.to_thread(self._save, cursor)

    def _load(self) -> str | None:
        try:
            return self._path.read_text("utf-8").strip() or None
        except FileNotFoundError:
            return None

    def _save(self, cursor: str) -> None:
        # Written beside it and moved, so a crash cannot leave half a cursor.
        new = self._path.with_name(self._path.name + ".tmp")
        new.write_text(cursor, "utf-8")
        new.replace(self._path)
