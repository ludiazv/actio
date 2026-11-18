"""D-25's shared attachment rules (spec *Attachments*): the containment rule (C1), the outbound
items (I1-I4), the forum removal (C2, C3), and the copy helper (A8).

Both sides of an exchange use these — the requestor writes and deletes the request items, the
receiver publishes and deletes the response items — so the rule lives here, once, and the lane
modules keep only their call sites. The file I/O goes through the file layer; the one exception is
`os.rmdir`, which C2 and C3 require: it removes only an empty folder, which is exactly what makes a
recursive delete of a foreign tree impossible.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any

from ._files import copy_file, io_hop, list_dir, make_dirs, remove, write_bytes_atomic
from ._sync import _NopProvider
from ._types import SyncProvider


@dataclasses.dataclass(frozen=True, slots=True)
class Attachment:
    """One attachment item (I1): a local file (`path`), data (`name` plus bytes), or generated data
    (`name` plus a callable that returns bytes, an awaitable of bytes, or an async generator of
    bytes chunks). Exactly one of `path` and `data`; a `data` item needs its `name`."""

    name: str | None = None
    path: str | os.PathLike[str] | None = None
    data: bytes | Callable[[], bytes | Awaitable[bytes] | AsyncIterator[bytes]] | None = None

    def __post_init__(self) -> None:
        if (self.path is None) == (self.data is None):
            raise ValueError("an attachment names exactly one of path and data (I1)")
        if self.data is not None and self.name is None:
            raise ValueError("a data attachment needs a name (I1)")


# A bare path is a local file (I1).
AttachmentItem = str | os.PathLike[str] | Attachment


def attachment_name(item: AttachmentItem) -> str:
    """The name an item is written under (I1, I2): a bare path is a local file whose name defaults
    to its basename; an item's own name, when it has one."""
    if isinstance(item, Attachment):
        if item.data is not None:
            if item.name is None:
                raise ValueError("a data attachment needs a name (I1)")
            return item.name
        if item.name is not None:
            return item.name
        assert item.path is not None  # `__post_init__`: exactly one of path and data
        return os.path.basename(os.fspath(item.path))
    return os.path.basename(os.fspath(item))


def contained_name(name: str) -> str | None:
    """C1, the one containment rule (used by I2, H1 and A1): None when the name can leave the
    forum — a NUL, a backslash (a separator on Windows), or a segment that is empty, `.` or `..` —
    the name itself, in the form it is joined, when it is contained. Symlinks are not resolved."""
    if "\\" in name or "\x00" in name:
        return None
    for segment in name.split("/"):
        if segment in ("", ".", ".."):
            return None
    return name


def forum_path(forum: str, name: str) -> str:
    """C1's join: an accepted name with its `/` turned into the OS separator."""
    return os.path.join(forum, *name.split("/"))


async def _is_dir(folder: str) -> bool:
    try:
        await list_dir(folder)
        return True
    except OSError:
        return False  # missing, or a file stands where the folder should be


async def _rmdir_empty(folder: str) -> None:
    try:
        await io_hop(os.rmdir, folder)
    except OSError:
        pass  # gone, or not empty: a folder that holds a file this call did not list survives


async def _generated_data(data: Any, name: str) -> bytes:
    """The bytes of a generated item (I1): the callable is the generator, called exactly once.

    Raises `ValueError` when it raises, rejects, or returns something that is not bytes.
    """
    try:
        result = data()
        if inspect.isasyncgen(result):
            chunks: list[bytes] = []
            async for chunk in result:
                if not isinstance(chunk, bytes):
                    raise ValueError(f"attachment {name!r}: a generator chunk is not bytes (I1)")
                chunks.append(chunk)
            return b"".join(chunks)
        value = await result if inspect.isawaitable(result) else result
    except ValueError:
        raise
    except BaseException as err:
        raise ValueError(f"attachment {name!r}: the generator raised (I1)") from err
    if not isinstance(value, bytes):
        raise ValueError(f"attachment {name!r}: the generator did not return bytes (I1)")
    return value


async def write_items(
    forum: str, rid: str, items: Sequence[AttachmentItem], provider: SyncProvider
) -> list[str]:
    """I4, B1: write one exchange's request items, in list order, to `forum/<rid>.req/` (I3).

    Each generator is called exactly once, every item is written atomically (a temp file in its
    folder, then a rename), and every item is written before the envelope that lists it (spec rule
    3). The call is refused with `ValueError` when a name breaks C1, two items share a name, a path
    names no file or not a regular file, or a generator raises or returns non-bytes; on refusal
    every file this call wrote, and the folders it created, are removed, deepest first, so nothing
    is left behind. Returns the forum-relative names it wrote.
    """
    names = [attachment_name(item) for item in items]
    for name in names:
        if contained_name(name) is None:
            raise ValueError(f"attachment name leaves the forum (C1): {name!r}")
    if len(set(names)) != len(names):
        dup = next(n for n in names if names.count(n) > 1)
        raise ValueError(f"two attachments share a name (I2): {dup!r}")
    written: list[str] = []
    created: set[str] = set()
    try:
        for item, name in zip(items, names, strict=True):
            folder_parts = [f"{rid}.req", *name.split("/")[:-1]]
            for i in range(1, len(folder_parts) + 1):
                anc = os.path.join(forum, *folder_parts[:i])
                if anc not in created and not await _is_dir(anc):
                    created.add(anc)
            target = forum_path(forum, f"{rid}.req/{name}")
            folder = os.path.dirname(target)
            if isinstance(item, Attachment) and item.data is not None:
                data = item.data
                payload = data if isinstance(data, bytes) else await _generated_data(data, name)
                await write_bytes_atomic(target, payload, folder, provider)
            else:
                source = item if not isinstance(item, Attachment) else item.path
                assert source is not None  # a path item names its file (`__post_init__`)
                try:
                    await copy_file(os.fspath(source), target, folder, provider)
                except OSError as err:
                    # names no file (missing), or a file that is not a regular one (a directory)
                    raise ValueError(
                        f"attachment {name!r}: the path names no regular file (I1): {err}"
                    ) from err
            written.append(f"{rid}.req/{name}")
    except BaseException:
        # I4: a refusal leaves nothing behind — the files this call wrote, then the folders it
        # created, deepest first. A cancelled caller takes the same path.
        for rel in written:
            await remove(forum_path(forum, rel))
        for folder in sorted(created, key=len, reverse=True):
            await _rmdir_empty(folder)
        raise
    return written


async def remove_names(forum: str, names: Sequence[str]) -> None:
    """C2, C3: remove the listed files, then the folders that held them, deepest first.

    A missing file or folder is not an error. A folder is removed with `os.rmdir`, which only takes
    an empty folder, so a folder that still holds a file this call did not list — another
    exchange's, a sibling's — survives, and a recursive delete of a foreign tree is impossible here.
    """
    for name in names:
        await remove(forum_path(forum, name))
    folders: set[str] = set()
    for name in names:
        parts = name.split("/")
        for i in range(1, len(parts)):
            folders.add(os.path.join(forum, *parts[:i]))
    for folder in sorted(folders, key=len, reverse=True):
        await _rmdir_empty(folder)


@dataclasses.dataclass(frozen=True, slots=True)
class AttachmentsInfo:
    """What the callback is told about the attachments it is handed (A1)."""

    rid: str
    names: list[str]
    deadline: asyncio.Event  # A3: set at the deadline, or at stop (A6)


type AttachmentsCallback = Callable[[list[str], AttachmentsInfo], Awaitable[None] | None]


def copy_attachments_to(dir: str | os.PathLike[str]) -> AttachmentsCallback:
    """A8: a ready callback that copies each attachment, atomically, to
    `<dir>/<rid>/<forum-relative name>`, creating the folders. It tries every file, then raises one
    error naming the files it could not copy. The library never deletes the copies. The copies go
    to a directory the user owns, so the copy takes no sync provider of the agent's: atomic (temp
    plus rename) is the whole contract.
    """

    async def _copy(paths: list[str], info: AttachmentsInfo) -> None:
        base = os.fspath(dir)
        provider = _NopProvider(False, 0)
        failed: list[str] = []
        for i, path in enumerate(paths):
            name = info.names[i]
            target = os.path.join(base, info.rid, *name.split("/"))
            try:
                await make_dirs(os.path.dirname(target))
                await copy_file(path, target, os.path.dirname(target), provider)
            except OSError:
                failed.append(name)
        if failed:
            raise ValueError(
                f"copy_attachments_to: could not copy {len(failed)} attachment(s): "
                f"{', '.join(failed)}"
            )

    return _copy
