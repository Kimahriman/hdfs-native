import os
from types import SimpleNamespace
from typing import Self

import pytest

from hdfs_native._paths import strip_url_prefix
from hdfs_native.cli import _client_completer, _path_for_url
from hdfs_native.cli import main as cli_main
from hdfs_native.fsspec import HdfsFileSystem, ViewfsFileSystem

# url, path preserved after the prefix, fsspec root fallback only when empty
PREFIX_CASES = [
    ("/data/part-?.csv", "/data/part-?.csv"),
    ("/data/part-??.csv", "/data/part-??.csv"),
    ("/data/part-?", "/data/part-?"),
    ("/data/part?", "/data/part?"),
    ("/data/part;v=2", "/data/part;v=2"),
    ("/data/part;", "/data/part;"),
    ("/data/part;;", "/data/part;;"),
    ("/data/a;b?c#d", "/data/a;b?c#d"),
    ("/data/part/", "/data/part/"),
    ("relative/a;b?c#d", "relative/a;b?c#d"),
    ("file?.txt", "file?.txt"),
    (" file?.txt", " file?.txt"),
    (" /data/a;b", " /data/a;b"),
    ("", ""),
    ("?", "?"),
    ("#frag", "#frag"),
    (";", ";"),
    (";;", ";;"),
    (
        "hdfs://127.0.0.1:9000/data/part-??.csv#ignored",
        "/data/part-??.csv#ignored",
    ),
    (
        "hdfs://127.0.0.1:9000/data/part;v=2?x=1#frag",
        "/data/part;v=2?x=1#frag",
    ),
    ("https://ns/part;v=2?x=1#frag", "/part;v=2?x=1#frag"),
    ("HDFS://Host:8020/a?b;c#d", "/a?b;c#d"),
    ("hdfs://user:pass@Host:8020/a?b;c#d", "/a?b;c#d"),
    ("hdfs://[::1]:8020/a?b;c#d", "/a?b;c#d"),
    ("hdfs://[2001:db8::1]/a;b?c#d", "/a;b?c#d"),
    ("hdfs:/single;still?x#y", "/single;still?x#y"),
    ("hdfs:relative;still?x#y", "relative;still?x#y"),
    ("//host:9/a?b;c#d", "/a?b;c#d"),
    ("hdfs://host", ""),
    ("hdfs://", ""),
    ("hdfs:///", "/"),
    ("hdfs:///a;b?c#d", "/a;b?c#d"),
    ("hdfs://host?query", "?query"),
    ("hdfs://host#frag", "#frag"),
    ("hdfs://?question", "?question"),
    ("hdfs://host:8020?", "?"),
    ("hdfs://host:8020/", "/"),
    ("viewfs://ns/data/part;v=2?x#y", "/data/part;v=2?x#y"),
    ("viewfs://cluster/data/file?.txt", "/data/file?.txt"),
    ("hdfs://ns:8020/data/part;v=2", "/data/part;v=2"),
    ("not hdfs://host/a", "not hdfs://host/a"),
    ("hdfs://host/a/hdfs://other", "/a/hdfs://other"),
    ("file:///tmp/a;b?c#d", "/tmp/a;b?c#d"),
    ("HTTP://Example.COM:80/a;b?c#d", "/a;b?c#d"),
    ("hdfs://host/path with space?;#", "/path with space?;#"),
    ("hdfs://host/path%3Fencoded", "/path%3Fencoded"),
    ("hdfs://host/path%3Bencoded?x", "/path%3Bencoded?x"),
    ("hdfs:////path;x", "//path;x"),
]

# url, preserved path, client connection, destination sharing that authority
COMMAND_CASES = [
    ("/data/part-?.csv", "/data/part-?.csv", None, "/dest;dir"),
    ("/data/part-?", "/data/part-?", None, "/dest;dir"),
    ("/data/part;;", "/data/part;;", None, "/dest;dir"),
    ("/data/a;b?c#d", "/data/a;b?c#d", None, "/dest;dir"),
    (
        "hdfs://127.0.0.1:9000/data/part-??.csv#ignored",
        "/data/part-??.csv#ignored",
        "hdfs://127.0.0.1:9000",
        "hdfs://127.0.0.1:9000/dest;dir",
    ),
    (
        "hdfs://ns:8020/data/part;v=2",
        "/data/part;v=2",
        "hdfs://ns:8020",
        "hdfs://ns:8020/dest;dir",
    ),
    (
        "viewfs://ns/data/file?.txt",
        "/data/file?.txt",
        "viewfs://ns",
        "viewfs://ns/dest;dir",
    ),
    ("relative/a;b?c#d", "relative/a;b?c#d", None, "/dest;dir"),
    (
        "HDFS://Host:8020/a?b;c#d",
        "/a?b;c#d",
        "hdfs://host:8020",
        "HDFS://Host:8020/dest;dir",
    ),
]

GLOB_COMMANDS = [
    "cat",
    "chmod",
    "chown",
    "du",
    "get",
    "getfacl",
    "ls",
    "rm",
    "rmdir",
    "setfacl",
    "touch",
]


class _Writable:
    def write(self, data: bytes) -> int:
        return len(data)

    def close(self) -> None:
        return None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc, traceback) -> bool:
        return False


class _RecordingClient:
    def __init__(self) -> None:
        self.globs: list[str] = []
        self.glob_results: list[object] = []
        self.infos: list[str] = []
        self.directories: list[tuple[str, bool]] = []
        self.created: list[str] = []

    def glob_status(self, pattern: str) -> list[object]:
        self.globs.append(pattern)
        return self.glob_results

    def get_file_info(self, path: str):
        self.infos.append(path)
        raise FileNotFoundError(path)

    def mkdirs(self, path: str, create_parent: bool = False) -> None:
        self.directories.append((path, create_parent))

    def create(self, path: str, *args, **kwargs) -> _Writable:
        self.created.append(path)
        return _Writable()


def _command_argv(command: str, path: str) -> list[str]:
    if command == "chmod":
        return ["chmod", "644", path]
    if command == "chown":
        return ["chown", "owner", path]
    if command == "setfacl":
        return ["setfacl", "-b", path]
    if command == "touch":
        return ["touch", "-c", path]
    return [command, path]


def _patch_client(monkeypatch: pytest.MonkeyPatch) -> tuple[_RecordingClient, list]:
    client = _RecordingClient()
    calls: list[str | None] = []

    def get_client(connection_url: str | None = None) -> _RecordingClient:
        calls.append(connection_url)
        return client

    monkeypatch.setattr("hdfs_native.cli._get_client", get_client)
    return client, calls


@pytest.mark.parametrize(("url", "expected"), PREFIX_CASES)
def test_prefix_is_stripped_without_parsing_the_remainder(url: str, expected: str):
    assert strip_url_prefix(url) == expected
    assert _path_for_url(url) == expected
    for filesystem in (HdfsFileSystem, ViewfsFileSystem):
        assert filesystem._strip_protocol(url) == (expected or "/")


def test_client_url_parsing_still_uses_only_the_authority():
    kwargs = HdfsFileSystem._get_kwargs_from_urls(
        "HDFS://User:secret@Host:8020/data/part;v=2?x=1#frag"
    )
    assert kwargs == {"host": "host", "port": 8020}
    assert ViewfsFileSystem._get_kwargs_from_urls(
        "viewfs://[::1]:9000/data/part-?.csv#frag"
    ) == {"host": "::1", "port": 9000}


@pytest.mark.parametrize("command", GLOB_COMMANDS)
@pytest.mark.parametrize(
    ("url", "expected_path", "expected_connection", "destination"),
    COMMAND_CASES,
)
def test_glob_commands_pass_the_original_path(
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    url: str,
    expected_path: str,
    expected_connection: str | None,
    destination: str,
):
    del destination
    client, calls = _patch_client(monkeypatch)

    if command == "touch":
        cli_main(_command_argv(command, url))
    else:
        with pytest.raises(FileNotFoundError) as exc:
            cli_main(_command_argv(command, url))
        assert exc.value.args == (expected_path,)

    assert client.globs == [expected_path]
    assert calls == [expected_connection]


@pytest.mark.parametrize(
    ("url", "expected_path", "expected_connection", "destination"),
    COMMAND_CASES,
)
def test_mkdir_preserves_the_destination_path(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
    expected_path: str,
    expected_connection: str | None,
    destination: str,
):
    del destination
    client, calls = _patch_client(monkeypatch)

    cli_main(["mkdir", "-p", url])

    assert client.directories == [(expected_path, True)]
    assert calls == [expected_connection]


@pytest.mark.parametrize(
    ("url", "expected_path", "expected_connection", "destination"),
    COMMAND_CASES,
)
def test_put_preserves_the_destination_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
    url: str,
    expected_path: str,
    expected_connection: str | None,
    destination: str,
):
    del destination
    local_file = tmp_path / "payload.txt"
    local_file.write_text("data", encoding="utf-8")
    client, calls = _patch_client(monkeypatch)

    cli_main(["put", "--direct", os.fspath(local_file), url])

    assert client.infos == [expected_path]
    assert client.created == [expected_path]
    assert calls == [expected_connection]


@pytest.mark.parametrize(
    ("url", "expected_path", "expected_connection", "destination"),
    COMMAND_CASES,
)
def test_mv_preserves_source_glob_and_destination(
    monkeypatch: pytest.MonkeyPatch,
    url: str,
    expected_path: str,
    expected_connection: str | None,
    destination: str,
):
    client, calls = _patch_client(monkeypatch)

    with pytest.raises(FileNotFoundError) as exc:
        cli_main(["mv", url, destination])

    assert exc.value.args == (expected_path,)
    assert client.infos == ["/dest;dir"]
    assert client.globs == [expected_path]
    assert calls == [expected_connection]


def test_touch_creates_a_missing_special_path(monkeypatch: pytest.MonkeyPatch):
    client, calls = _patch_client(monkeypatch)
    url = "hdfs://ns:8020/data/part;v=2?#frag"

    cli_main(["touch", url])

    assert client.globs == ["/data/part;v=2?#frag"]
    assert client.created == ["/data/part;v=2?#frag"]
    assert calls == ["hdfs://ns:8020"]


def test_completer_preserves_semicolon_and_question_mark(
    monkeypatch: pytest.MonkeyPatch,
):
    client, calls = _patch_client(monkeypatch)
    client.glob_results = [
        SimpleNamespace(path="/data/part;v=2?x", isdir=False),
        SimpleNamespace(path="/data/part;v=2?dir", isdir=True),
    ]

    completions = list(_client_completer("HDFS://Host:8020/data/part;v=2?"))

    assert client.globs == ["/data/part;v=2?*"]
    assert calls == ["hdfs://host:8020"]
    assert completions == [
        "hdfs://host:8020/data/part;v=2?x",
        "hdfs://host:8020/data/part;v=2?dir/",
    ]
