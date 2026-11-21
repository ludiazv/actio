"""`_attachments.py`: D-25's shared rules — the containment rule, the item kinds, the
write and its refusals, the cancellation pass-through, the removal, and the copy
helper.

No agents here: the rows drive the rules directly on a temporary tree, and the public-vocabulary
row builds every item kind through `actio.` names only.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import unittest
from collections.abc import Awaitable, Sequence
from pathlib import Path
from typing import Any, cast, get_args, get_type_hints

import actio
from actio._attachments import (
    attachment_name,
    contained_name,
    copy_attachments_to,
    forum_path,
    remove_names,
    write_items,
)
from actio._files import list_dir
from actio._sync import create_sync_provider
from actio._types import SyncProvider
from helpers import ActioTestCase, actio_tree, bounded, spawn

Rid_ = "01ARZ3NWYYAEV2CJ5X1W0T3KQF"  # a ULID-shaped rid


def provider() -> SyncProvider:
    return create_sync_provider("none", spawn=spawn)


class ContainmentRuleTest(ActioTestCase):
    def test_the_containment_rule_as_one_table(self) -> None:
        # The containment rule, one table: the four escape names, the segment and character refusals, and the
        # accepted names with subfolders.
        refused = [
            "../outside.txt",
            "a/../../x",
            "a//b",
            "a\\b",
            "",
            ".",
            "..",
            "a/./b",
            "a/../b",
            "a/\x00b",
            "/leading",
            "trailing/",
            "//",
        ]
        for name in refused:
            self.assertIsNone(contained_name(name), name)
        accepted = ["out/report.txt", "x.bin", "a/..b", "a/b/c.bin"]  # a "..b" segment is a name
        for name in accepted:
            self.assertEqual(contained_name(name), name, name)

    def test_forum_path_joins_an_accepted_name_with_the_os_separator(self) -> None:
        self.assertEqual(
            forum_path("/forum", "out/report.txt"), os.path.join("/forum", "out", "report.txt")
        )


class ItemKindTest(ActioTestCase):
    def test_each_item_kind_and_the_name_it_is_written_under(self) -> None:
        self.assertEqual(attachment_name("/somewhere/report.pdf"), "report.pdf")  # a bare path
        self.assertEqual(attachment_name(Path("/somewhere/report.pdf")), "report.pdf")  # PathLike
        self.assertEqual(
            attachment_name(actio.Attachment(path="/somewhere/report.pdf")), "report.pdf"
        )  # a path item's name defaults to the basename
        self.assertEqual(
            attachment_name(actio.Attachment(name="other.pdf", path="/somewhere/report.pdf")),
            "other.pdf",
        )  # an explicit name wins
        self.assertEqual(attachment_name(actio.Attachment(name="d.bin", data=b"xy")), "d.bin")
        self.assertEqual(
            attachment_name(actio.Attachment(name="g.bin", data=lambda: b"xy")), "g.bin"
        )

    def test_an_attachment_names_exactly_one_of_path_and_data(self) -> None:
        with self.assertRaises(ValueError):
            actio.Attachment()  # neither
        with self.assertRaises(ValueError):
            actio.Attachment(path="/x", data=b"y")  # both
        with self.assertRaises(ValueError):
            actio.Attachment(data=b"y")  # a data item without a name


class GeneratorTest(ActioTestCase):
    async def test_each_generator_is_called_exactly_once(self) -> None:
        with actio_tree() as root:
            forum = str(root / "forum")
            os.makedirs(forum)
            calls = {"sync": 0, "async": 0}

            def sync() -> bytes:
                calls["sync"] += 1
                return b"sync-bytes"

            async def async_() -> bytes:
                calls["async"] += 1
                return b"async-bytes"

            names = await write_items(
                forum,
                Rid_,
                [
                    actio.Attachment(name="s.bin", data=sync),
                    actio.Attachment(name="a.bin", data=async_),
                ],
                provider(),
            )
            self.assertEqual(names, [f"{Rid_}.req/s.bin", f"{Rid_}.req/a.bin"])
            self.assertEqual(calls, {"sync": 1, "async": 1})


class CancellationTest(ActioTestCase):
    """A cancellation of the caller's task is not a generator error: it reaches the caller as the
    cancellation it is, and the cleanup still empties the forum."""

    bound = 5.0  # the bound on awaiting the cancelled task

    @staticmethod
    def _items(gate: asyncio.Event, entered: asyncio.Event | None = None) -> list[actio.Attachment]:
        async def hang() -> bytes:
            if entered is not None:
                entered.set()  # the write task is inside the generator
            await gate.wait()  # an event nobody sets
            return b"never"

        return [
            actio.Attachment(name="a.bin", data=b"written-first"),
            actio.Attachment(name="g.bin", data=hang),
        ]

    async def test_a_cancelled_task_sees_cancelled_error_and_the_forum_is_empty(self) -> None:
        with actio_tree() as root:
            forum = str(root / "forum")
            os.makedirs(forum)
            entered = asyncio.Event()
            task = asyncio.create_task(
                write_items(forum, Rid_, self._items(asyncio.Event(), entered), provider())
            )
            await bounded(
                entered.wait(), self.bound, "the write task to reach the hanging generator"
            )
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=self.bound)
            self.assertEqual(await list_dir(forum), [])

    async def test_a_timeout_around_the_write_sees_timeout_error_and_the_forum_is_empty(
        self,
    ) -> None:
        bound = 0.3  # the bound: the timeout itself
        with actio_tree() as root:
            forum = str(root / "forum")
            os.makedirs(forum)
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(bound):
                    await write_items(forum, Rid_, self._items(asyncio.Event()), provider())
            self.assertEqual(await list_dir(forum), [])


class RefusalTest(ActioTestCase):
    """The refusals, each leaving no file and no folder behind."""

    async def _refused(self, items: Sequence[actio.AttachmentItem], tree: Path) -> None:
        with self.assertRaises(ValueError):
            await write_items(str(tree / "forum"), Rid_, items, provider())
        self.assertEqual(sorted(os.listdir(tree / "forum")), [])

    async def test_a_name_that_breaks_the_containment_rule_is_refused_and_leaves_nothing(
        self,
    ) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")
            await self._refused([actio.Attachment(name="../outside.txt", data=b"x")], root)

    async def test_duplicate_names_are_refused_and_leave_nothing(self) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")
            await self._refused(
                [
                    actio.Attachment(name="same.bin", data=b"one"),
                    actio.Attachment(name="same.bin", data=b"two"),
                ],
                root,
            )

    async def test_a_path_that_names_no_file_is_refused_and_leaves_nothing(self) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")
            await self._refused([str(root / "missing.bin")], root)

    async def test_a_path_to_a_directory_is_refused_and_leaves_nothing(self) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")
            (root / "a-dir").mkdir()
            await self._refused([str(root / "a-dir")], root)

    async def test_a_generator_that_raises_after_a_valid_item_leaves_nothing(self) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")

            def boom() -> bytes:
                raise RuntimeError("the generator fails")

            await self._refused(
                [
                    actio.Attachment(name="out/good.bin", data=b"kept-then-removed"),
                    actio.Attachment(name="bad.bin", data=boom),
                ],
                root,
            )

    async def test_a_generator_that_returns_non_bytes_is_refused_and_leaves_nothing(self) -> None:
        with actio_tree() as root:
            os.makedirs(root / "forum")
            await self._refused(
                [
                    actio.Attachment(name="out/good.bin", data=b"kept-then-removed"),
                    actio.Attachment(
                        name="text.bin", data=cast(Any, lambda: "not bytes")
                    ),  # a generator that returns non-bytes
                ],
                root,
            )


class RemoveNamesTest(ActioTestCase):
    async def test_files_then_folders_deepest_first(self) -> None:
        with actio_tree() as root:
            forum = root / "forum"
            (forum / f"{Rid_}.req" / "out").mkdir(parents=True)
            (forum / f"{Rid_}.req" / "out" / "report.txt").write_bytes(b"r")
            (forum / f"{Rid_}.req" / "top.bin").write_bytes(b"t")
            await remove_names(str(forum), [f"{Rid_}.req/out/report.txt", f"{Rid_}.req/top.bin"])
            self.assertEqual(os.listdir(str(forum)), [])

    async def test_a_folder_shared_with_another_exchange_survives(self) -> None:
        with actio_tree() as root:
            forum = root / "forum"
            other = "01ARZ3NWYYAEV2CJ5X1W0T3KQ0"
            (forum / f"{other}.req" / "shared").mkdir(parents=True)
            (forum / f"{other}.req" / "shared" / "keep.txt").write_bytes(b"kept")
            (forum / f"{other}.req" / "shared" / "drop.txt").write_bytes(b"dropped")
            await remove_names(str(forum), [f"{other}.req/shared/drop.txt"])
            self.assertFalse((forum / f"{other}.req" / "shared" / "drop.txt").exists())
            # the folder is not empty, so it and its parent survive
            self.assertEqual((forum / f"{other}.req" / "shared" / "keep.txt").read_bytes(), b"kept")

    async def test_missing_files_and_folders_are_not_an_error(self) -> None:
        with actio_tree() as root:
            forum = root / "forum"
            forum.mkdir()
            await remove_names(str(forum), ["gone.bin", "gone/and/deep.txt"])
            self.assertEqual(os.listdir(str(forum)), [])

    async def test_never_a_recursive_delete_of_a_foreign_tree(self) -> None:
        with actio_tree() as root:
            forum = root / "forum"
            (forum / f"{Rid_}.req" / "sibling" / "nested").mkdir(parents=True)
            (forum / f"{Rid_}.req" / "sibling" / "nested" / "foreign.bin").write_bytes(b"f")
            (forum / f"{Rid_}.req" / "drop.bin").write_bytes(b"d")
            await remove_names(str(forum), [f"{Rid_}.req/drop.bin"])
            self.assertFalse((forum / f"{Rid_}.req" / "drop.bin").exists())
            self.assertEqual(
                (forum / f"{Rid_}.req" / "sibling" / "nested" / "foreign.bin").read_bytes(), b"f"
            )


class CopyTest(ActioTestCase):
    async def test_two_files_with_exact_bytes_at_dir_rid_name(self) -> None:
        with actio_tree() as root:
            forum = root / "forum"
            (forum / f"{Rid_}.res" / "out").mkdir(parents=True)
            (forum / f"{Rid_}.res" / "a.bin").write_bytes(b"alpha")
            (forum / f"{Rid_}.res" / "out" / "b.bin").write_bytes(b"beta")
            dest = root / "mine"
            callback = copy_attachments_to(str(dest))
            result = callback(
                [
                    str(forum / f"{Rid_}.res" / "a.bin"),
                    str(forum / f"{Rid_}.res" / "out" / "b.bin"),
                ],
                actio.AttachmentsInfo(
                    rid=Rid_,
                    names=[f"{Rid_}.res/a.bin", f"{Rid_}.res/out/b.bin"],
                    deadline=asyncio.Event(),
                ),
            )
            assert result is not None  # the copy helper's callback is the async form
            await result
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "a.bin").read_bytes(), b"alpha")
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "out" / "b.bin").read_bytes(), b"beta")
            # the library never deletes the copies: they outlive the forum's files
            (forum / f"{Rid_}.res" / "a.bin").unlink()
            (forum / f"{Rid_}.res" / "out" / "b.bin").unlink()
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "a.bin").read_bytes(), b"alpha")

    async def test_one_missing_file_yields_one_error_naming_it_and_the_other_copy_exists(
        self,
    ) -> None:
        # The helper tries every file, then raises one error naming the files it could not
        # copy. The missing file comes first, so a helper that gave up at its first failure
        # would have left the copy behind it undone.
        with actio_tree() as root:
            forum = root / "forum"
            (forum / f"{Rid_}.res").mkdir(parents=True)
            (forum / f"{Rid_}.res" / "a.bin").write_bytes(b"alpha")
            dest = root / "mine"
            callback = copy_attachments_to(str(dest))
            with self.assertRaises(ValueError) as ctx:
                result = callback(
                    [
                        str(forum / f"{Rid_}.res" / "missing.bin"),  # never created: it is missing
                        str(forum / f"{Rid_}.res" / "a.bin"),
                    ],
                    actio.AttachmentsInfo(
                        rid=Rid_,
                        names=[f"{Rid_}.res/missing.bin", f"{Rid_}.res/a.bin"],
                        deadline=asyncio.Event(),
                    ),
                )
                assert result is not None  # the copy helper's callback is the async form
                await result
            # the one error names the missing attachment by its forum-relative name and counts one failure
            self.assertEqual(
                str(ctx.exception),
                f"copy_attachments_to: could not copy 1 attachment(s): {Rid_}.res/missing.bin",
            )
            # the copy of the file that comes after the failure exists, with exact bytes,
            # at <dir>/<rid>/<forum-relative name>
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "a.bin").read_bytes(), b"alpha")

    async def test_two_missing_files_yield_one_error_naming_both_and_counting_two(self) -> None:
        # The copy helper, missing first and missing last with a real file between: the copy between the
        # failures still lands, and the one error names both missing files and counts two.
        with actio_tree() as root:
            forum = root / "forum"
            (forum / f"{Rid_}.res").mkdir(parents=True)
            (forum / f"{Rid_}.res" / "a.bin").write_bytes(b"alpha")
            dest = root / "mine"
            callback = copy_attachments_to(str(dest))
            with self.assertRaises(ValueError) as ctx:
                result = callback(
                    [
                        str(forum / f"{Rid_}.res" / "first-missing.bin"),
                        str(forum / f"{Rid_}.res" / "a.bin"),
                        str(forum / f"{Rid_}.res" / "last-missing.bin"),
                    ],
                    actio.AttachmentsInfo(
                        rid=Rid_,
                        names=[
                            f"{Rid_}.res/first-missing.bin",
                            f"{Rid_}.res/a.bin",
                            f"{Rid_}.res/last-missing.bin",
                        ],
                        deadline=asyncio.Event(),
                    ),
                )
                assert result is not None  # the copy helper's callback is the async form
                await result
            self.assertEqual(
                str(ctx.exception),
                f"copy_attachments_to: could not copy 2 attachment(s): "
                f"{Rid_}.res/first-missing.bin, {Rid_}.res/last-missing.bin",
            )
            # the copy between the two failures exists, with exact bytes
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "a.bin").read_bytes(), b"alpha")

    async def test_the_copy_callback_promises_an_awaitable_so_the_user_can_await_it(self) -> None:
        # The ready callback is an `async def`, so its type promises an awaitable
        # and its call returns one: the user's `await` needs no narrowing.
        hints = get_type_hints(copy_attachments_to)
        args = get_args(hints["return"])
        self.assertEqual(len(args), 2, "the callback type takes the paths and the info")
        self.assertEqual(
            args[-1], Awaitable[None], "the return is an awaitable, not a union with None"
        )
        with actio_tree() as root:
            src = root / "a.bin"
            src.write_bytes(b"alpha")
            dest = root / "mine"
            result = copy_attachments_to(str(dest))(
                [str(src)],
                actio.AttachmentsInfo(
                    rid=Rid_, names=[f"{Rid_}.res/a.bin"], deadline=asyncio.Event()
                ),
            )
            self.assertTrue(inspect.isawaitable(result), "the call returns an awaitable")
            await result
            self.assertEqual((dest / Rid_ / f"{Rid_}.res" / "a.bin").read_bytes(), b"alpha")


class PublicVocabularyTest(ActioTestCase):
    def test_the_public_vocabulary_builds_every_item_kind(self) -> None:
        # Only `actio.` names: this row is also the consumer mypy checks against the frozen block.
        items: list[actio.AttachmentItem] = [
            "a-bare-path.txt",
            actio.Attachment(name="data.bin", data=b"the bytes"),
            actio.Attachment(name="gen.bin", data=lambda: b"generated"),
        ]
        self.assertEqual(len(items), 3)
        info = actio.AttachmentsInfo(
            rid=Rid_, names=["01ARZ3NWYYAEV2CJ5X1W0T3KQF.res/data.bin"], deadline=asyncio.Event()
        )
        callback: actio.AttachmentsCallback = actio.copy_attachments_to("/tmp/nowhere-for-type")
        self.assertTrue(callable(callback))
        self.assertTrue(isinstance(info.deadline, asyncio.Event))


if __name__ == "__main__":
    unittest.main()
