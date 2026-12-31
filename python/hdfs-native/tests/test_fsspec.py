import array
import ctypes
import os
import urllib.parse
from abc import ABC, abstractmethod
from datetime import datetime
from typing import cast
from unittest.mock import call, patch

import fsspec
import pytest

from hdfs_native.error import RPCError
from hdfs_native.fsspec import BaseFileSystem, HdfsFileSystem, ViewfsFileSystem


@pytest.fixture(params=[HdfsFileSystem, ViewfsFileSystem])
def mock_fs(request):
    with patch("hdfs_native.fsspec.Client"):
        yield request.param(host="ns", skip_instance_cache=True)


@pytest.mark.parametrize("keys", [["a"], ["b", "a"]])
def test_mapper_delitems(mock_fs, keys):
    mock_fs.get_mapper("/store").delitems(keys)
    assert mock_fs.client.delete.call_args_list == [
        call(f"/store/{key}", False) for key in keys
    ]


def test_rm_paths(mock_fs):
    mock_fs.rm([f"{mock_fs.protocol}://ns/b;v?#", "/a"], recursive=True)
    assert mock_fs.client.delete.call_args_list == [
        call("/b;v?#", True),
        call("/a", True),
    ]


def test_rm_paths_stops_on_error(mock_fs):
    mock_fs.client.delete.side_effect = [True, PermissionError("/b")]
    with pytest.raises(PermissionError, match="/b"):
        mock_fs.rm(["/a", "/b", "/c"])
    assert mock_fs.client.delete.call_args_list == [
        call("/a", False),
        call("/b", False),
    ]


def test_rm_paths_rejects_maxdepth_before_deleting(mock_fs):
    with pytest.raises(NotImplementedError, match="maxdepth"):
        mock_fs.rm(["/a", "/b"], recursive=True, maxdepth=0)
    mock_fs.client.delete.assert_not_called()


@pytest.mark.parametrize("as_list", [False, True], ids=["single", "list"])
@pytest.mark.parametrize("qualified", [False, True], ids=["bare", "uri"])
def test_rm_paths_rejects_implicit_root_before_deleting(mock_fs, as_list, qualified):
    path = f"{mock_fs.protocol}://ns" if qualified else ""
    with pytest.raises(ValueError):
        mock_fs.rm(["/a", path] if as_list else path, recursive=True)
    mock_fs.client.delete.assert_not_called()


@pytest.mark.parametrize("as_list", [False, True], ids=["single", "list"])
@pytest.mark.parametrize("name", ["/", "/dir/file"])
@pytest.mark.parametrize("qualified", [False, True], ids=["bare", "uri"])
def test_rm_paths_with_explicit_path(mock_fs, as_list, name, qualified):
    path = f"{mock_fs.protocol}://ns{name}" if qualified else name
    mock_fs.rm([path] if as_list else path, recursive=True)
    mock_fs.client.delete.assert_called_once_with(name, True)


def test_config(minidfs: str):
    url = urllib.parse.urlparse(minidfs)
    fs: BaseFileSystem = fsspec.filesystem(url.scheme, **{"fs.defaultFS": minidfs})
    assert len(fs.ls("/")) == 0


class TestFsspecBase(ABC):
    @classmethod
    @abstractmethod
    def file_system(cls, minidfs: str) -> BaseFileSystem:
        pass

    @pytest.fixture(scope="class")
    @classmethod
    def fs(cls, minidfs: str) -> BaseFileSystem:
        return cls.file_system(minidfs)

    def test_dirs(self, fs: BaseFileSystem):
        fs.mkdir("/testdir")
        assert fs.info("/testdir")["type"] == "directory"

        with pytest.raises(FileExistsError):
            fs.makedirs("/testdir", exist_ok=False)

        fs.makedirs("/testdir", exist_ok=True)

        fs.mkdir("/testdir/nested/dir")
        assert fs.info("/testdir/nested/dir")["type"] == "directory"

        with pytest.raises(FileNotFoundError):
            fs.mkdir("/testdir/nested2/dir", create_parents=False)

        with pytest.raises(RPCError):
            fs.rm("/testdir", recursive=False)

        fs.rm("/testdir", recursive=True)

        assert not fs.exists("/testdir")

    def test_io(self, fs: BaseFileSystem):
        with fs.open("/test", mode="wb") as file:
            file.write(b"hello there")

        with fs.open("/test", mode="rb") as file:
            data = file.read()
            assert data == b"hello there"

        with fs.open("/test", mode="rb", block_size=1024) as file:
            data = file.read()
            assert data == b"hello there"

        fs.write_bytes("/test2", b"hello again")
        assert fs.read_bytes("/test2") == b"hello again"
        assert fs.read_bytes("/test2", start=1) == b"ello again"
        assert fs.read_bytes("/test2", end=-1) == b"hello agai"

        fs.mv("/test2", "/test3")
        assert fs.read_text("/test3") == "hello again"
        assert not fs.exists("/test2")

        millis = fs.info("/test3")["modification_time"]
        expected_dt = datetime.fromtimestamp(millis / 1000)
        modified_dt = fs.modified("/test3")
        assert isinstance(modified_dt, datetime)
        assert modified_dt == expected_dt

        fs.rm("/test")
        fs.rm("/test3")

    @pytest.mark.parametrize("short", [b"x", b""])
    def test_cat_ranges_past_eof(self, fs: BaseFileSystem, short: bytes):
        paths = ["/long", "/short", "/last"]
        try:
            for path, data in zip(paths, [b"abcdef", short, b"uvwxyz"]):
                fs.write_bytes(path, data)

            assert fs.cat_ranges(paths, 2, 4) == [b"cd", b"", b"wx"]
            assert fs.cat_ranges(paths, [4, 2, 1], [10, 4, 3]) == [b"ef", b"", b"vw"]
            assert fs.cat_file("/short", start=len(short)) == b""
            assert fs.cat_file("/short", start=2) == b""
            assert fs.cat_file("/short", start=2, block_size=16) == b""
            assert fs.cat_file("/short", start=2, compression="infer") == b""
            assert fs.cat_file("/long", start=2, end=-1) == b"cde"
            assert fs.cat_file("/long", start=2, end=-1, block_size=16) == b"cde"

            mixed = ["/long", "/short", "/missing", "/last"]
            results = fs.cat_ranges(mixed, 2, 4, on_error="return")
            assert results[:2] == [b"cd", b""]
            assert isinstance(results[2], FileNotFoundError)
            assert results[3] == b"wx"
            with pytest.raises(FileNotFoundError):
                fs.cat_ranges(mixed, 2, 4, on_error="raise")
        finally:
            for path in paths:
                if fs.exists(path):
                    fs.rm(path)

    @pytest.mark.parametrize("block_size", [None, 4])
    def test_read_and_seek(self, fs: BaseFileSystem, block_size: int | None):
        fs.write_bytes("/buffered", b"abcdef")
        try:
            with fs.open("/buffered", "rb", block_size=block_size) as file:
                assert file.read(2) == b"ab"
                assert file.tell() == 2
                # Seek relative to the caller's position, even after read-ahead.
                assert file.seek(-1, os.SEEK_CUR) == 1
                assert file.read(2) == b"bc"
                assert file.seek(-2, os.SEEK_END) == 4
                assert file.tell() == 4

                buf = bytearray(b"-----")
                assert file.readinto(bytearray()) == 0
                assert file.readinto(memoryview(buf)[1:4]) == 2
                assert buf == b"-ef--"
                assert file.readinto(buf) == 0
                assert file.read(1) == b""
                assert file.seek(1) == 1
                with pytest.raises(TypeError):
                    file.readinto(memoryview(b"x"))
                assert file.readinto(buf) == 5
                assert buf == b"bcdef"
        finally:
            fs.rm("/buffered")

    @pytest.mark.parametrize("block_size", [None, 4])
    def test_readinto_buffers(self, fs: BaseFileSystem, block_size: int | None):
        buf = array.array("I", [0, 0])
        data = bytes(range(len(buf) * buf.itemsize))
        fs.write_bytes("/readinto", data)
        try:
            with fs.open("/readinto", "rb", block_size=block_size) as file:
                empty = ((ctypes.c_ubyte * 5) * 0)()
                assert file.readinto(empty) == 0
                with pytest.raises(TypeError):
                    file.readinto(memoryview(b""))
                with pytest.raises(TypeError):
                    file.readinto(memoryview(bytearray(4))[::2])
                assert file.tell() == 0
                assert file.readinto(buf) == len(data)
                assert buf.tobytes() == data
        finally:
            fs.rm("/readinto")

    def test_mv_replaces_destination(self, fs: BaseFileSystem):
        try:
            fs.write_bytes("/mv_src", b"new")
            fs.write_bytes("/mv_dst", b"old")

            # Like shutil.move and the other fsspec filesystems, mv replaces the
            # destination; this is what DuckDB relies on for COPY over a file.
            fs.mv("/mv_src", "/mv_dst")
            assert fs.read_bytes("/mv_dst") == b"new"
            assert not fs.exists("/mv_src")

            # The behavior of ``hdfs dfs -mv`` is still available.
            fs.write_bytes("/mv_src", b"newer")
            with pytest.raises(FileExistsError):
                fs.mv("/mv_src", "/mv_dst", overwrite=False)
            assert fs.read_bytes("/mv_dst") == b"new"
            assert fs.read_bytes("/mv_src") == b"newer"
        finally:
            for path in ("/mv_src", "/mv_dst"):
                if fs.exists(path):
                    fs.rm(path)

    def test_cp(self, fs: BaseFileSystem):
        try:
            fs.write_bytes("/cp_src", b"data")
            fs.mkdir("/cp_dir")

            # Missing destination, in the root and in a subdirectory.
            fs.cp("/cp_src", "/cp_dst")
            fs.cp("/cp_src", "/cp_dir/cp_dst")
            assert fs.read_bytes("/cp_dst") == b"data"
            assert fs.read_bytes("/cp_dir/cp_dst") == b"data"

            # An existing destination is replaced.
            fs.write_bytes("/cp_src", b"other")
            fs.cp("/cp_src", "/cp_dst")
            assert fs.read_bytes("/cp_dst") == b"other"
            assert fs.read_bytes("/cp_src") == b"other"

            # No temporary file is left behind.
            assert sorted(cast(list[str], fs.ls("/", detail=False))) == [
                "/cp_dir",
                "/cp_dst",
                "/cp_src",
            ]
            assert fs.ls("/cp_dir", detail=False) == ["/cp_dir/cp_dst"]
        finally:
            for path in ("/cp_src", "/cp_dst", "/cp_dir"):
                if fs.exists(path):
                    fs.rm(path, recursive=True)

    @pytest.mark.parametrize("on_error", [None, "raise"])
    def test_cp_recursive(self, fs: BaseFileSystem, on_error):
        try:
            fs.mkdir("/tree/src/empty")
            fs.write_bytes("/tree/src/nested/part", b"data")

            fs.copy("/tree/src", "/tree/dst", recursive=True, on_error=on_error)
            assert fs.isdir("/tree/dst/empty")
            assert fs.read_bytes("/tree/dst/nested/part") == b"data"

            fs.copy("/tree/src/empty", "/tree/out", recursive=True, on_error=on_error)
            assert fs.isdir("/tree/out")
        finally:
            fs.rm("/tree", recursive=True)

    def test_cp_missing(self, fs: BaseFileSystem):
        with pytest.raises(FileNotFoundError):
            fs.cp_file("/missing", "/cp_dst")
        assert not fs.exists("/cp_dst")

    def test_listing(self, fs: BaseFileSystem):
        fs.mkdir("/testdir")

        fs.touch("/testdir/test1")
        fs.touch("/testdir/test2")

        assert fs.ls("/", detail=False) == ["/testdir"]
        assert fs.ls("/testdir", detail=False) == ["/testdir/test1", "/testdir/test2"]

        listing = fs.ls("/", detail=True)
        assert len(listing) == 1
        assert isinstance(listing[0], dict)
        assert listing[0]["size"] == 0
        assert listing[0]["name"] == "/testdir"
        assert listing[0]["type"] == "directory"

        fs.rm("/testdir", True)

    def test_du(self, fs: BaseFileSystem):
        with fs.open("/test", mode="wb") as file:
            file.write(b"hello there")

        with fs.open("/test2", mode="wb") as file:
            file.write(b"hello again")

        assert fs.du("/test") == 11
        assert fs.du("/test2") == 11
        assert fs.du("/") == 22

        assert fs.du("/", total=False) == {"/test": 11, "/test2": 11}


class TestBaseFileSystem(TestFsspecBase):
    @classmethod
    def file_system(cls, minidfs: str):
        url = urllib.parse.urlparse(minidfs)

        return fsspec.filesystem("hdfs", host=url.hostname, port=url.port)


class TestViewfsFileSystem(TestFsspecBase):
    @classmethod
    def file_system(cls, minidfs: str):
        return fsspec.filesystem(
            "viewfs",
            host="test",
            **{"fs.viewfs.mounttable.test.linkFallback": minidfs},
        )


def test_parsing(minidfs: str):
    with fsspec.open(f"{minidfs}/test", "wb") as f:
        f.write(b"hey there")

    url = urllib.parse.urlparse(minidfs)
    fs: BaseFileSystem
    urlpath: str
    fs, urlpath = fsspec.url_to_fs(f"{minidfs}/path")
    assert fs.host == url.hostname
    assert fs.port == url.port
    assert urlpath == "/path"

    assert fs.unstrip_protocol("/path") == f"{minidfs}/path"
