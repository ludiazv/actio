"""`_files.py`: the one JSON writer and reader, the atomic write, the JSONL append, the small helpers.

The tests are rooted in `helpers.actio_tree()`. `NaN`/`Infinity` and a 20 000-deep document are
unparsable, not values; an atomic write leaves no temp behind; the JSONL append is one line each.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from actio._files import (
    append_jsonl,
    copy_file,
    dumps,
    list_dir,
    loads,
    make_dirs,
    mtime_ns,
    read_bytes,
    read_json,
    read_text,
    read_text_with_mtime,
    read_tree,
    regular_file_inside,
    remove,
    remove_empty_dir,
    scan_tree,
    unreadable_reason,
    write_bytes_atomic,
    write_json_atomic,
)
from actio._sync import create_sync_provider
from helpers import actio_tree, spawn


class DumpsTest(unittest.TestCase):
    def test_compact_output_and_non_ascii_kept(self) -> None:
        self.assertEqual(dumps({"a": [1, 2], "b": "é"}), '{"a":[1,2],"b":"é"}')

    def test_nan_and_infinity_refuse_to_be_written(self) -> None:
        with self.assertRaises(ValueError):
            dumps({"v": float("nan")})
        with self.assertRaises(ValueError):
            dumps(float("inf"))

    def test_a_tuple_is_written_as_an_array(self) -> None:
        self.assertEqual(dumps(("a", 1)), '["a",1]')
        self.assertEqual(dumps({"t": ("a", 1)}), '{"t":["a",1]}')

    def test_a_set_a_datetime_and_bytes_refuse_to_be_written(self) -> None:
        # Each raises `TypeError` by itself; the reason text is never used anywhere (it never
        # reaches a peer), so the tests pin the type of the raise, not its wording.
        for bad in ({"s": {1, 2}}, {"d": datetime.datetime(2026, 1, 1)}, {"b": b"x"}):
            with self.assertRaises(TypeError):
                dumps(bad)


class LoadsTest(unittest.TestCase):
    def test_nan_and_infinity_refuse_to_be_read(self) -> None:
        with self.assertRaises(ValueError):
            loads("NaN")
        with self.assertRaises(ValueError):
            loads("-Infinity")
        with self.assertRaises(ValueError):
            loads('{"v": Infinity}')
        self.assertEqual(loads('{"v": 1}'), {"v": 1})

    def test_twenty_thousand_deep_is_unparsable_not_a_recursion_error(self) -> None:
        deep = "[" * 20_000 + "]" * 20_000
        with self.assertRaises(ValueError):
            loads(deep)


class ReadJsonTest(unittest.IsolatedAsyncioTestCase):
    async def test_missing_and_unparsable_are_none(self) -> None:
        with actio_tree() as root:
            self.assertIsNone(await read_json(str(root / "nope.json")))
            (root / "broken.json").write_text("{", encoding="utf-8")
            self.assertIsNone(await read_json(str(root / "broken.json")))
            (root / "nan.json").write_text("NaN", encoding="utf-8")
            self.assertIsNone(await read_json(str(root / "nan.json")))
            (root / "deep.json").write_text("[" * 20_000 + "]" * 20_000, encoding="utf-8")
            self.assertIsNone(await read_json(str(root / "deep.json")))

    async def test_a_parsable_file_is_its_value(self) -> None:
        with actio_tree() as root:
            (root / "ok.json").write_text('{"v": 1}', encoding="utf-8")
            self.assertEqual(await read_json(str(root / "ok.json")), {"v": 1})


class AtomicWriteTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_successful_write_leaves_no_temp_in_tmp_dir(self) -> None:
        with actio_tree() as root:
            tmp = root / "tmp"
            target = root / "agents" / "a" / "status.json"
            target.parent.mkdir(parents=True)  # the folder layout is not the file layer's job
            await write_json_atomic(
                str(target), {"s": 1}, str(tmp), create_sync_provider("none", spawn=spawn)
            )
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"s": 1})
            self.assertEqual([p.name for p in tmp.iterdir() if p.name.endswith(".tmp")], [])

    async def test_the_temp_name_has_the_documented_shape(self) -> None:
        with actio_tree() as root:
            tmp = root / "tmp"
            target = root / "x.json"
            seen: list[str] = []
            real_replace = os.replace

            def spy(src: object, dst: object) -> None:
                seen.append(str(src))
                real_replace(src, dst)  # type: ignore[arg-type]

            with (
                mock.patch("actio._files.nonce", return_value="f" * 32),
                mock.patch("actio._files.os.replace", side_effect=spy),
            ):
                await write_json_atomic(
                    str(target), {}, str(tmp), create_sync_provider("none", spawn=spawn)
                )
            self.assertEqual(seen, [str(tmp / f".x.json.{'f' * 32}.tmp")])


class AppendJsonlTest(unittest.IsolatedAsyncioTestCase):
    async def test_two_appends_are_two_lines_with_a_trailing_newline(self) -> None:
        with actio_tree() as root:
            path = root / "nuntium.jsonl"
            provider = create_sync_provider("none", spawn=spawn)
            await append_jsonl(str(path), {"n": 1}, provider)
            await append_jsonl(str(path), {"n": 2}, provider)
            self.assertEqual(path.read_text(encoding="utf-8"), '{"n":1}\n{"n":2}\n')


class SmallHelpersTest(unittest.IsolatedAsyncioTestCase):
    async def test_copy_file_leaves_no_temp(self) -> None:
        with actio_tree() as root:
            src = root / "src.bin"
            src.write_bytes(b"the bytes")
            tmp = root / "tmp"
            dst = root / "dst.bin"
            await copy_file(str(src), str(dst), str(tmp), create_sync_provider("none", spawn=spawn))
            self.assertEqual(dst.read_bytes(), b"the bytes")
            self.assertEqual([p.name for p in tmp.iterdir() if p.name.endswith(".tmp")], [])

    async def test_read_bytes_reads_them(self) -> None:
        with actio_tree() as root:
            (root / "f.bin").write_bytes(b"\x00\x01")
            self.assertEqual(await read_bytes(str(root / "f.bin")), b"\x00\x01")

    async def test_list_dir_raises_when_the_folder_is_gone(self) -> None:
        with actio_tree() as root:
            with self.assertRaises(OSError):
                await list_dir(str(root / "nope"))

    async def test_make_dirs_is_idempotent(self) -> None:
        with actio_tree() as root:
            target = root / "a" / "b"
            await make_dirs(str(target))
            await make_dirs(str(target))
            self.assertTrue(target.is_dir())

    async def test_remove_on_a_missing_path_is_silent(self) -> None:
        with actio_tree() as root:
            await remove(str(root / "ghost"))
            gone = root / "f.json"
            gone.write_text("{}", encoding="utf-8")
            await remove(str(gone))
            self.assertFalse(gone.exists())


if __name__ == "__main__":
    unittest.main()


class SyncHooksTest(unittest.IsolatedAsyncioTestCase):
    """The provider's hooks: `fsync` in the thread, the `delay` pause on the loop after it."""

    async def test_the_delay_pause_does_not_hold_the_executor_thread(self) -> None:
        # One worker thread, and two writes with a 1.5 s pause each. A pause slept inside the thread
        # would serialise them: 3.0 s. A pause awaited on the loop: 1.5 s, and the thread is free.
        with actio_tree() as root:
            here = str(root)
            loop = asyncio.get_running_loop()
            provider = create_sync_provider("delay:1500", spawn=spawn)
            pool = ThreadPoolExecutor(max_workers=1)
            loop.set_default_executor(pool)
            try:
                start = time.monotonic()
                await asyncio.gather(
                    write_json_atomic(os.path.join(here, "a.json"), {"n": 1}, here, provider),
                    write_json_atomic(os.path.join(here, "b.json"), {"n": 2}, here, provider),
                )
                elapsed = time.monotonic() - start
            finally:
                pool.shutdown()  # its one worker is joined here, before any leftover check
                fresh = ThreadPoolExecutor()
                loop.set_default_executor(fresh)
                fresh.shutdown()  # nothing was submitted, so it created no thread
            self.assertLess(elapsed, 2.5, f"the pause held the thread: {elapsed:.2f}s")
            self.assertGreaterEqual(elapsed, 1.4, "the pause must still slow the write down")

    async def test_write_bytes_atomic_replaces_once_and_leaves_no_temp(self) -> None:
        with actio_tree() as root:
            here = str(root)
            target = os.path.join(here, "inbox", "part.dat")
            await make_dirs(os.path.dirname(target))
            await write_bytes_atomic(
                target, b"\x00\xff bytes", here, create_sync_provider("none", spawn=spawn)
            )
            with open(target, "rb") as fh:
                self.assertEqual(fh.read(), b"\x00\xff bytes")
            self.assertEqual([n for n in os.listdir(root) if n.endswith(".tmp")], [])

    async def test_read_text_with_mtime_tells_missing_from_unreadable(self) -> None:
        with actio_tree() as root:
            path = os.path.join(root, "inbox", "x.json")
            self.assertIsNone(await read_text_with_mtime(path))  # missing is not an error
            os.makedirs(os.path.dirname(path))
            with open(path, "w", encoding="utf-8") as fh:
                fh.write('{"a": 1}')
            got = await read_text_with_mtime(path)
            self.assertIsNotNone(got)
            mtime_ns, text = got or (0, "")
            self.assertEqual(text, '{"a": 1}')
            self.assertGreater(mtime_ns, 0)
            os.chmod(path, 0o000)
            try:
                await read_text_with_mtime(path)
            except OSError as err:
                reason = unreadable_reason(err)
                self.assertLessEqual(len(reason), 200)
                self.assertNotIn("\n", reason)
            else:
                self.fail("an unreadable file must raise, not read as missing")
            finally:
                os.chmod(path, 0o600)

    def test_the_unreadable_reason_is_one_line_and_bounded(self) -> None:
        reason = unreadable_reason(OSError("boom\nwith a newline and " + "x" * 400))
        self.assertLessEqual(len(reason), 200)
        self.assertNotIn("\n", reason)
        self.assertTrue(reason.startswith("unreadable: "))


class TextAndStatTest(unittest.IsolatedAsyncioTestCase):
    """The helpers a reader outside `_files.py` is allowed to call: text, and a file's mtime."""

    async def test_read_text_raises_for_missing_and_unreadable(self) -> None:
        with actio_tree() as root:
            here = str(root)
            path = os.path.join(here, "x.json")
            with self.assertRaises(OSError):
                await read_text(path)
            (root / "dir.json").mkdir()
            with self.assertRaises(OSError):
                await read_text(os.path.join(here, "dir.json"))
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("hello")
            self.assertEqual(await read_text(path), "hello")

    async def test_mtime_ns_keys_a_file_and_raises_when_it_is_gone(self) -> None:
        with actio_tree() as root:
            here = str(root)
            path = os.path.join(here, "x.json")
            with self.assertRaises(OSError):
                await mtime_ns(path)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("a")
            first = await mtime_ns(path)
            self.assertGreaterEqual(first, 0)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("bb")
            self.assertGreaterEqual(await mtime_ns(path), first)

    async def test_regular_file_inside_tells_the_cases_apart(self) -> None:
        # A regular file inside `root` is True; a missing file, a directory and a dangling link are
        # False. The containment is on the resolved path: a link inside `root` to a file inside it is
        # True, but a link that leads outside `root` is False — that is the case a plain stat misses.
        with actio_tree() as root:
            here = str(root)
            regular = os.path.join(here, "file.txt")
            with open(regular, "w", encoding="utf-8") as fh:
                fh.write("a")
            self.assertTrue(await regular_file_inside(here, regular))
            self.assertFalse(await regular_file_inside(here, os.path.join(here, "missing.txt")))
            folder = os.path.join(here, "adir")
            os.mkdir(folder)
            self.assertFalse(await regular_file_inside(here, folder))
            dangling = os.path.join(here, "dangling")
            os.symlink(os.path.join(here, "gone.txt"), dangling)
            self.assertFalse(await regular_file_inside(here, dangling))
            # a link inside `root` to a file inside `root` stays in: True
            inside_link = os.path.join(here, "inside-link.txt")
            os.symlink(regular, inside_link)
            self.assertTrue(await regular_file_inside(here, inside_link))
            # a link inside `root` to a file outside `root` leads out: False
            with tempfile.TemporaryDirectory(prefix="actio-outside-") as out:
                outside_file = os.path.join(out, "secret.txt")
                with open(outside_file, "w", encoding="utf-8") as fh:
                    fh.write("top secret")
                outside_link = os.path.join(here, "outside-link.txt")
                os.symlink(outside_file, outside_link)
                self.assertFalse(await regular_file_inside(here, outside_link))


class ReadTreeTest(unittest.IsolatedAsyncioTestCase):
    async def test_read_tree_reads_a_whole_scan_in_one_call(self) -> None:
        """One call holds a whole scan of the tree, so the file layer is entered once. One entry for the
        root (`""`), one per real folder
        that is neither hidden nor reserved, and every file of it reported as it came back: `text`,
        `missing`, `unreadable` or `unparsable` (D-15: a scan says what it skipped)."""
        with actio_tree() as tree:
            (tree / "actio.json").write_text('{"description": "the team"}', encoding="utf-8")
            (tree / "alpha").mkdir()
            (tree / "alpha/spec.json").write_text("{}", encoding="utf-8")
            (tree / "alpha/status.json").write_text('{"id": "alpha"}', encoding="utf-8")
            (tree / "broken").mkdir()
            (tree / "broken/spec.json").mkdir()  # a directory where a file should be
            (tree / "broken/status.json").write_bytes(b'{"id": "caf\xe9"}')  # not UTF-8: unparsable
            (tree / "nuntium").mkdir()  # reserved: never read
            (tree / ".hidden").mkdir()
            (tree / "stray.txt").write_text("not a folder", encoding="utf-8")
            files = ("actio.json", "spec.json", "status.json")
            reserved = ("tools", "forum", "nuntium")
            rows = await scan_tree(str(tree), files, reserved)
            # the async call is only the hop: `read_tree` is the whole thing, run here on this thread
            self.assertEqual(read_tree(str(tree), files, reserved), rows)

        self.assertEqual(sorted(rows), ["", "alpha", "broken"])
        self.assertEqual(rows[""]["actio.json"], ("text", '{"description": "the team"}'))
        self.assertEqual(rows[""]["spec.json"], ("missing", ""))  # the root is a row like any other
        self.assertEqual(rows["alpha"]["spec.json"][0], "text")
        self.assertEqual(rows["alpha"]["status.json"][0], "text")
        self.assertEqual(rows["broken"]["spec.json"][0], "unreadable")
        self.assertTrue(rows["broken"]["spec.json"][1].startswith("unreadable: "))
        self.assertEqual(rows["broken"]["status.json"][0], "unparsable")
        self.assertEqual(rows["broken"]["status.json"][1], "not valid JSON")  # the flat reason: a
        # peer's publication is named, not quoted (the parser's detail belongs to the inbox)


class RemoveEmptyDirTest(unittest.IsolatedAsyncioTestCase):
    """`remove_empty_dir`: the empty-only removal D-25's cleanup takes — never a descent."""

    async def test_an_empty_folder_is_removed_and_true(self) -> None:
        with actio_tree() as root:
            folder = root / "empty"
            folder.mkdir()
            self.assertTrue(await remove_empty_dir(str(folder)))
            self.assertFalse(folder.exists())

    async def test_a_folder_holding_a_file_is_kept_and_false(self) -> None:
        with actio_tree() as root:
            folder = root / "full"
            folder.mkdir()
            file = folder / "kept.txt"
            file.write_text("kept", encoding="utf-8")
            self.assertFalse(await remove_empty_dir(str(folder)))
            self.assertEqual(file.read_text(encoding="utf-8"), "kept")

    async def test_a_missing_path_is_false(self) -> None:
        with actio_tree() as root:
            self.assertFalse(await remove_empty_dir(str(root / "ghost")))

    async def test_a_symlink_to_a_folder_is_not_followed(self) -> None:
        # Observed on this system: `os.rmdir` on the link raises `NotADirectoryError` — the link is
        # left standing and the target untouched, so the answer is `False` and nothing moves.
        with actio_tree() as root:
            target = root / "real"
            target.mkdir()
            (target / "f.txt").write_text("f", encoding="utf-8")
            link = root / "link"
            link.symlink_to(target)
            self.assertFalse(await remove_empty_dir(str(link)))
            self.assertTrue(link.exists())  # the link itself survives
            self.assertEqual(
                (target / "f.txt").read_text(encoding="utf-8"), "f"
            )  # and so does the target
