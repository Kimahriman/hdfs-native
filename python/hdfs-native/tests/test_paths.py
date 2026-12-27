from types import SimpleNamespace
from unittest.mock import patch

import fsspec
import pytest

from hdfs_native import cli
from hdfs_native._paths import Endpoint, split_path
from hdfs_native.fsspec import HdfsFileSystem, ViewfsFileSystem


@pytest.mark.parametrize(
    ("value", "endpoint", "path"),
    [
        ("/data/part-?.csv", None, "/data/part-?.csv"),
        ("relative/a;b?c#d", None, "relative/a;b?c#d"),
        (" /data/file?", None, " /data/file?"),
        ("/data/hdfs://nn/a", None, "/data/hdfs://nn/a"),
        ("HDFS://NN:08020/a?b;c#d", Endpoint("hdfs", "nn", 8020), "/a?b;c#d"),
        ("hdfs://user:pass@NN/a;b", Endpoint("hdfs", "nn", None), "/a;b"),
        ("hdfs://[::1]:8020/a%3F", Endpoint("hdfs", "::1", 8020), "/a%3F"),
        ("viewfs://ns", Endpoint("viewfs", "ns", None), ""),
        ("hdfs:///data/file;", Endpoint("hdfs", None, None), "/data/file;"),
        ("hdfs:/data/file;;", Endpoint("hdfs", None, None), "/data/file;;"),
    ],
)
def test_split_path(value, endpoint, path):
    assert split_path(value) == (endpoint, path)
    if endpoint is not None:
        assert split_path(endpoint.prefix + path) == (endpoint, path)


@pytest.mark.parametrize(
    "authority", ["nn?", "nn:8020?", "nn#tag", "nn:65536", "nn:abc", "[::1", "::1"]
)
def test_invalid_authority_fails_before_cli_connects(authority):
    with patch.object(cli, "_get_client") as connect, pytest.raises(ValueError):
        cli.main(["rm", "--skip-trash", f"hdfs://{authority}"])
    connect.assert_not_called()


def test_cli_authority_requires_a_scheme():
    with (
        patch.object(cli, "_get_client") as connect,
        pytest.raises(ValueError, match="scheme"),
    ):
        cli.main(["rm", "--skip-trash", "//nn/data/file"])
    connect.assert_not_called()


def test_qualified_cli_glob_preserves_path_and_endpoint(capsys):
    with patch.object(cli, "_get_client") as connect:
        client = connect.return_value
        client.glob_status.return_value = [SimpleNamespace(path="/data/part-a.csv#tag")]
        client.get_file_info.return_value = SimpleNamespace(
            path="/data/part-a.csv#tag",
            isdir=False,
            permission=0o644,
            length=4,
            modification_time=0,
            replication=1,
            owner="owner",
            group="group",
        )
        cli.main(["ls", "-C", "hdfs://[::1]:8020/data/part-?.csv#tag"])
    connect.assert_called_once_with("hdfs://[::1]:8020")
    client.glob_status.assert_called_once_with("/data/part-?.csv#tag")
    assert capsys.readouterr().out == "hdfs://[::1]:8020/data/part-a.csv#tag\n"


def test_move_checks_every_port_before_connecting():
    with (
        patch.object(cli, "_get_client") as connect,
        pytest.raises(ValueError, match="ports"),
    ):
        cli.main(["mv", "hdfs://nn:8020/a", "hdfs://nn:9000/b", "hdfs://nn:8020/c"])
    connect.assert_not_called()


def test_move_preserves_expanded_source_and_literal_destination():
    with patch.object(cli, "_get_client") as connect:
        client = connect.return_value
        client.get_file_info.side_effect = FileNotFoundError
        client.glob_status.return_value = [SimpleNamespace(path="/data/a;#")]
        cli.main(["mv", "hdfs://NN:8020/data/?;#", "hdfs://nn:8020/out;b?#"])
    connect.assert_called_once_with("hdfs://nn:8020")
    client.glob_status.assert_called_once_with("/data/?;#")
    client.rename.assert_called_once_with("/data/a;#", "/out;b?#")


def test_touch_does_not_create_a_literal_pattern_if_a_match_disappears():
    with patch.object(cli, "_get_client") as connect:
        client = connect.return_value
        client.glob_status.return_value = [SimpleNamespace(path="/data/a")]
        client.set_times.side_effect = FileNotFoundError("/data/a")
        with pytest.raises(FileNotFoundError, match="/data/a"):
            cli.main(["touch", "/data/?"])
    assert client.set_times.call_args.args[0] == "/data/a"
    client.create.assert_not_called()


def test_touch_changes_each_match_after_a_missing_path():
    with patch.object(cli, "_get_client") as connect:
        client = connect.return_value
        client.glob_status.side_effect = [
            [],
            [SimpleNamespace(path="/data/a"), SimpleNamespace(path="/data/b")],
        ]
        cli.main(["touch", "-c", "/data/missing", "/data/?"])
    assert [call.args[0] for call in client.set_times.call_args_list] == [
        "/data/a",
        "/data/b",
    ]
    client.create.assert_not_called()


@pytest.mark.parametrize("adapter", [HdfsFileSystem, ViewfsFileSystem])
@pytest.mark.parametrize("suffix", [";v=2", ";", ";;", ";b?#"])
def test_fsspec_returned_paths_round_trip(adapter, suffix):
    name = f"/data/file{suffix}"
    status = SimpleNamespace(
        path=name,
        length=17,
        isdir=False,
        permission=0o644,
        owner="owner",
        group="group",
        modification_time=0,
        access_time=0,
    )
    with patch("hdfs_native.fsspec.Client") as connect:
        client = connect.return_value
        client.list_status.return_value = [status]
        client.get_file_info.side_effect = {name: status}.__getitem__
        client.get_content_summary.side_effect = {name: status, "/": status}.__getitem__

        prefix = f"{adapter.protocol}://nn:8020"
        fs, path = fsspec.core.url_to_fs(prefix + name, skip_instance_cache=True)
        assert isinstance(fs, adapter)
        connect.assert_called_once_with(prefix, {})
        assert path == name
        listed = fs.ls(prefix + "/data", detail=False)[0]
        assert listed == name
        assert fs.unstrip_protocol(listed) == prefix + name
        assert fs.info(listed) == fs.info(prefix + name)
        assert fs.du(prefix + name) == fs.du(name) == 17
        assert fs.du(prefix) == 17
        client.get_content_summary.assert_called_with("/")


def test_fsspec_glob_preserves_question_mark():
    with patch("hdfs_native.fsspec.Client"):
        fs = HdfsFileSystem(host="nn", skip_instance_cache=True)
        with patch.object(
            fs, "find", return_value={"/data/part-a.csv": {}, "/data/part-ab.csv": {}}
        ) as find:
            assert fs.glob("hdfs://nn/data/part-?.csv") == ["/data/part-a.csv"]
    assert find.call_args.args[0] == "/data/"


def test_fsspec_ipv6_authority():
    uri = "hdfs://[::1]:8020/data/file;"
    with patch("hdfs_native.fsspec.Client") as connect:
        fs = HdfsFileSystem(
            **HdfsFileSystem._get_kwargs_from_urls(uri), skip_instance_cache=True
        )
    connect.assert_called_once_with("hdfs://[::1]:8020", {})
    assert fs.unstrip_protocol("/data/file;") == uri
