import urllib.parse
from abc import ABC, abstractmethod
from datetime import datetime
from typing import cast

import fsspec
import pytest

from hdfs_native.error import RPCError
from hdfs_native.fsspec import BaseFileSystem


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
