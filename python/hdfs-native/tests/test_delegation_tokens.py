from pathlib import Path
from typing import Literal

import pytest

from hdfs_native import AsyncClient, Client, Token
from hdfs_native.error import InvalidArgument


@pytest.mark.parametrize(
    ("format", "tag"), [("writable", b"\x00"), ("protobuf", b"\x01")]
)
def test_token_file_round_trip(
    tmp_path: Path, format: Literal["writable", "protobuf"], tag: bytes
):
    path = tmp_path / "tokens"
    tokens = [
        Token(b"\x00\xff", b"\xff\x00", "HDFS_DELEGATION_TOKEN", service)
        for service in ("namenode:8020", "ha-hdfs:cluster")
    ]

    Token.write_token_file(path, tuple(tokens), format=format)
    assert path.read_bytes().startswith(b"HDTS" + tag)

    loaded = Token.read_token_file(str(path))
    assert len(loaded) == len(tokens)
    for actual, expected in zip(loaded, tokens):
        assert actual.identifier == expected.identifier
        assert actual.password == expected.password
        assert actual.kind == expected.kind
        assert actual.service == actual.alias == expected.service


def test_rewrite_token_file_preserves_alias(tmp_path: Path):
    path = tmp_path / "tokens"
    # Writable credentials with one token under an alias different from its service.
    original = b"HDTS\x00\x01\x05alias\x02id\x02pw\x04KIND\x07nn:8020\x00"
    path.write_bytes(original)

    Token.write_token_file(path, Token.read_token_file(path))

    assert path.read_bytes() == original


def test_read_invalid_token_file(tmp_path: Path):
    path = tmp_path / "tokens"
    with pytest.raises(FileNotFoundError):
        Token.read_token_file(path)

    path.write_bytes(b"HDTS\x00\x01")
    with pytest.raises(OSError):
        Token.read_token_file(path)


def test_sync_rejects_non_hdfs_token(tmp_path: Path):
    client = Client("hdfs://localhost:8020", config_dir=str(tmp_path))
    token = Token(b"id", b"pw", "OTHER_TOKEN", "localhost:8020")
    with pytest.raises(InvalidArgument):
        client.renew_delegation_token(token)
    with pytest.raises(InvalidArgument):
        client.cancel_delegation_token(token)


@pytest.mark.asyncio
async def test_async_rejects_non_hdfs_token(tmp_path: Path):
    client = AsyncClient("hdfs://localhost:8020", config_dir=str(tmp_path))
    token = Token(b"id", b"pw", "OTHER_TOKEN", "localhost:8020")
    with pytest.raises(InvalidArgument):
        await client.renew_delegation_token(token)
    with pytest.raises(InvalidArgument):
        await client.cancel_delegation_token(token)
