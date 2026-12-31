import io

import pytest

from hdfs_native import AclEntry, AsyncClient, Client, WriteOptions


@pytest.mark.asyncio
async def test_get_delegation_tokens_with_simple_auth(
    client: Client, async_client: AsyncClient
):
    (sync_token,) = client.get_delegation_tokens("")
    (async_token,) = await async_client.get_delegation_tokens("")
    assert sync_token.kind == async_token.kind == "HDFS_DELEGATION_TOKEN"
    assert sync_token.service == async_token.service == "127.0.0.1:9000"
    client.cancel_delegation_token(sync_token)
    await async_client.cancel_delegation_token(async_token)


@pytest.mark.asyncio
async def test_unset_content_summary_quotas(client: Client, async_client: AsyncClient):
    client.mkdirs("/no-quota")
    for summary in (
        client.get_content_summary("/no-quota"),
        await async_client.get_content_summary("/no-quota"),
    ):
        assert summary.quota is None
        assert summary.space_quota is None


def test_sync(client: Client):
    client.create("/testfile").close()
    file_info = client.get_file_info("/testfile")

    assert file_info.path == "/testfile"

    file_list = list(client.list_status("/", False))
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile"

    client.rename("/testfile", "/testfile2", False)

    file_list = list(client.list_status("/", False))
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile2"

    file_list = client.glob_status("/*")
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile2"

    file_list = client.glob_status("/notexist*")
    assert len(file_list) == 0

    client.delete("/testfile2", False)

    file_list = list(client.list_status("/", False))
    assert len(file_list) == 0

    with client.create("/testfile") as file:
        data = io.BytesIO()

        for i in range(32 * 1024 * 1024):
            data.write(i.to_bytes(4, "big"))

        file.write(data.getbuffer())

    with client.read("/testfile") as file:
        data = io.BytesIO(file.read())

    for i in range(32 * 1024 * 1024):
        assert data.read(4) == i.to_bytes(4, "big")

    with client.append("/testfile") as file:
        data = io.BytesIO()

        for i in range(32 * 1024 * 1024, 33 * 1024 * 1024):
            data.write(i.to_bytes(4, "big"))

        file.write(data.getbuffer())

    with client.read("/testfile") as file:
        data = io.BytesIO(file.read())

        for i in range(33 * 1024 * 1024):
            assert data.read(4) == i.to_bytes(4, "big")

        data = io.BytesIO()
        for chunk in file:
            data.write(chunk)

        data.seek(0)

        for i in range(33 * 1024 * 1024):
            assert data.read(4) == i.to_bytes(4, "big")

    with client.read("/testfile") as file:
        # Skip first two ints
        file.seek(8)
        expected = 2
        assert file.read(4) == expected.to_bytes(4, "big")
        assert file.tell() == 12

    mtime = 1717641455
    atime = 1717641456
    client.set_times("/testfile", mtime, atime)
    file_info = client.get_file_info("/testfile")
    assert file_info.modification_time == mtime
    assert file_info.access_time == atime

    client.set_owner("/testfile", "testuser", "testgroup")
    file_info = client.get_file_info("/testfile")
    assert file_info.owner == "testuser"
    assert file_info.group == "testgroup"

    client.set_owner("/testfile", owner="testuser2")
    file_info = client.get_file_info("/testfile")
    assert file_info.owner == "testuser2"
    assert file_info.group == "testgroup"

    client.set_owner("/testfile", group="testgroup2")
    file_info = client.get_file_info("/testfile")
    assert file_info.owner == "testuser2"
    assert file_info.group == "testgroup2"

    assert file_info.permission == 0o644
    client.set_permission("/testfile", 0o600)
    file_info = client.get_file_info("/testfile")
    assert file_info.permission == 0o600

    client.set_replication("/testfile", 1)
    file_info = client.get_file_info("/testfile")
    assert file_info.replication == 1

    client.set_replication("/testfile", 2)
    file_info = client.get_file_info("/testfile")
    assert file_info.replication == 2

    content_summary = client.get_content_summary("/")
    assert content_summary.file_count == 1
    assert content_summary.directory_count == 1
    assert content_summary.length == 33 * 1024 * 1024 * 4

    client.delete("/testfile", False)


def test_write_options(client: Client):
    with client.create("/testfile") as file:
        file.write(b"abcd")

    client.create(
        "/testfile",
        WriteOptions(overwrite=True, permission=0o700, block_size=1024 * 1024),
    ).close()

    file_info = client.get_file_info("/testfile")
    assert file_info.length == 0
    assert file_info.permission == 0o700
    assert file_info.blocksize == 1024 * 1024


def test_acls(client: Client):
    client.create("/test").close()

    acl_status = client.get_acl_status("/test")
    assert len(acl_status.entries) == 0

    client.modify_acl_entries("/test", [AclEntry("user", "access", "r-x", "testuser")])
    # Should be 2 entries now, a default group entry gets added as well
    acl_status = client.get_acl_status("/test")
    assert len(acl_status.entries) == 2

    client.remove_acl("/test")
    acl_status = client.get_acl_status("/test")
    assert len(acl_status.entries) == 0

    client.delete("/test")

    client.mkdirs("/testdir")

    client.modify_acl_entries(
        "/testdir", [AclEntry("user", "default", "rwx", "testuser")]
    )
    # 4 other defaults get added automatically
    acl_status = client.get_acl_status("/testdir")
    assert len(acl_status.entries) == 5

    client.remove_default_acl("/testdir")
    acl_status = client.get_acl_status("/testdir")
    assert len(acl_status.entries) == 0


def test_check_access(client: Client, minidfs: str):
    client.create("/test", WriteOptions(permission=0o644)).close()

    client.check_access("/test", "rw-")
    with pytest.raises(FileNotFoundError):
        client.check_access("/missing", "r--")

    other = Client(minidfs, user="check-access-user")

    other.check_access("/test", "r--")
    with pytest.raises(PermissionError):
        other.check_access("/test", "rw-")
    with pytest.raises(PermissionError):
        other.mkdirs("/check-access-denied")


@pytest.mark.asyncio
async def test_async_check_access(
    client: Client,
    async_client: AsyncClient,
    minidfs: str,
):
    client.create("/test", WriteOptions(permission=0o644)).close()

    await async_client.check_access("/test", "rw-")
    with pytest.raises(FileNotFoundError):
        await async_client.check_access("/missing", "r--")

    other = AsyncClient(minidfs, user="check-access-user")

    await other.check_access("/test", "r--")
    with pytest.raises(PermissionError):
        await other.check_access("/test", "rw-")


@pytest.mark.asyncio
async def test_async(async_client: AsyncClient):
    await (await async_client.create("/testfile")).close()
    file_info = await async_client.get_file_info("/testfile")

    assert file_info.path == "/testfile"

    file_list = [status async for status in async_client.list_status("/", False)]
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile"

    await async_client.rename("/testfile", "/testfile2", False)

    file_list = [status async for status in async_client.list_status("/", False)]
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile2"

    file_list = await async_client.glob_status("/*")
    assert len(file_list) == 1
    assert file_list[0].path == "/testfile2"

    file_list = await async_client.glob_status("/notexist*")
    assert len(file_list) == 0

    await async_client.delete("/testfile2", False)

    file_list = [status async for status in async_client.list_status("/", False)]
    assert len(file_list) == 0

    async with await async_client.create("/testfile") as file:
        data = io.BytesIO()

        for i in range(32 * 1024 * 1024):
            data.write(i.to_bytes(4, "big"))

        await file.write(data.getbuffer())

    async with await async_client.read("/testfile") as file:
        data = io.BytesIO(await file.read())

    for i in range(32 * 1024 * 1024):
        assert data.read(4) == i.to_bytes(4, "big")

    async with await async_client.append("/testfile") as file:
        data = io.BytesIO()

        for i in range(32 * 1024 * 1024, 33 * 1024 * 1024):
            data.write(i.to_bytes(4, "big"))

        await file.write(data.getbuffer())

    async with await async_client.read("/testfile") as file:
        data = io.BytesIO(await file.read())

        for i in range(33 * 1024 * 1024):
            assert data.read(4) == i.to_bytes(4, "big")

        data = io.BytesIO()
        async for chunk in file:
            data.write(chunk)

        data.seek(0)

        for i in range(33 * 1024 * 1024):
            assert data.read(4) == i.to_bytes(4, "big")

    async with await async_client.read("/testfile") as file:
        # Skip first two ints
        file.seek(8)
        expected = 2
        assert await file.read(4) == expected.to_bytes(4, "big")
        assert file.tell() == 12

    mtime = 1717641455
    atime = 1717641456
    await async_client.set_times("/testfile", mtime, atime)
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.modification_time == mtime
    assert file_info.access_time == atime

    await async_client.set_owner("/testfile", "testuser", "testgroup")
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.owner == "testuser"
    assert file_info.group == "testgroup"

    await async_client.set_owner("/testfile", owner="testuser2")
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.owner == "testuser2"
    assert file_info.group == "testgroup"

    await async_client.set_owner("/testfile", group="testgroup2")
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.owner == "testuser2"
    assert file_info.group == "testgroup2"

    assert file_info.permission == 0o644
    await async_client.set_permission("/testfile", 0o600)
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.permission == 0o600

    await async_client.set_replication("/testfile", 1)
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.replication == 1

    await async_client.set_replication("/testfile", 2)
    file_info = await async_client.get_file_info("/testfile")
    assert file_info.replication == 2

    content_summary = await async_client.get_content_summary("/")
    assert content_summary.file_count == 1
    assert content_summary.directory_count == 1
    assert content_summary.length == 33 * 1024 * 1024 * 4

    await async_client.delete("/testfile", False)


def test_hsync_and_recover_lease(client: Client):
    path = "/sync-checkpoint"
    first = b"partial checksum chunk"
    second = b" and more data"
    with client.create(path) as writer:
        writer.write(first)
        writer.hsync()
        assert client.get_file_info(path).length == len(first)
        writer.write(second)
        writer.hsync()
        assert client.get_file_info(path).length == len(first + second)
    assert client.recover_lease(path) is True
    with client.append(path) as empty_append:
        empty_append.hsync()
    with client.read(path) as reader:
        assert reader.read() == first + second
    with pytest.raises(FileNotFoundError):
        client.recover_lease("/missing-lease-target")


@pytest.mark.asyncio
async def test_async_hsync_and_recover_lease(async_client: AsyncClient):
    path = "/async-checkpoint"
    first = b"partial checksum chunk"
    second = b" and more data"
    async with await async_client.create(path) as writer:
        await writer.write(first)
        await writer.hsync()
        assert (await async_client.get_file_info(path)).length == len(first)
        await writer.write(second)
        await writer.hsync()
        assert (await async_client.get_file_info(path)).length == len(first + second)
    assert await async_client.recover_lease(path) is True
    async with await async_client.append(path) as empty_append:
        await empty_append.hsync()
    async with await async_client.read(path) as reader:
        assert await reader.read() == first + second
    with pytest.raises(FileNotFoundError):
        await async_client.recover_lease("/missing-async-lease-target")
    await async_client.delete(path, False)
