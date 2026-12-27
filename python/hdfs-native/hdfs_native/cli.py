# PYTHON_ARGCOMPLETE_OK
import functools
import glob
import os
import re
import shutil
import stat
import sys
from argparse import ArgumentParser, Namespace
from collections import defaultdict
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from urllib.parse import urlparse

from argcomplete import autocomplete

from hdfs_native import AclEntry, AclStatus, Client, Token
from hdfs_native._internal import FileStatus, WriteOptions
from hdfs_native.error import TrashNotEnabled

__all__ = ["main"]


@functools.cache
def _get_client(connection_url: str | None = None) -> Client:
    return Client(connection_url)


def _prefix_for_url(url: str) -> str:
    parsed = urlparse(url)

    if parsed.scheme:
        prefix = f"{parsed.scheme}://{parsed.hostname}"
        if parsed.port:
            prefix += f":{parsed.port}"
        return prefix

    return ""


def _client_for_url(url: str) -> Client:
    parsed = urlparse(url)

    if parsed.scheme:
        connection_url = f"{parsed.scheme}://{parsed.hostname}"
        if parsed.port:
            connection_url += f":{parsed.port}"
        return _get_client(connection_url)
    elif parsed.hostname or parsed.port:
        raise ValueError(
            f"Cannot provide host or port without scheme: {parsed.hostname}"
        )
    else:
        return _get_client()


def _verify_nameservices_match(*urls: str) -> None:
    first = urlparse(urls[0])

    for url in urls[1:]:
        parsed = urlparse(url)
        if first.scheme != parsed.scheme or first.hostname != parsed.hostname:
            raise ValueError(
                f"Protocol and host must match: {first.scheme}://{first.hostname} != {parsed.scheme}://{parsed.hostname}"
            )


def _path_for_url(url: str) -> str:
    return urlparse(url).path


def _glob_for_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.netloc and not parsed.path:
        return parsed.path
    # A trailing '?' is a wildcard even when urlparse returns an empty query.
    if "?" in url.partition("#")[0]:
        return f"{parsed.path}?{parsed.query}"
    return parsed.path


def _glob_path(client: Client, glob: str) -> list[str]:
    statuses = client.glob_status(glob)
    if len(statuses) == 0:
        raise FileNotFoundError(glob)

    return [status.path for status in statuses]


def _glob_status(client: Client, glob: str) -> list[FileStatus]:
    statuses = client.glob_status(glob)
    if len(statuses) == 0:
        raise FileNotFoundError(glob)

    return statuses


def _glob_local_path(glob_pattern: str) -> list[str]:
    return glob.glob(glob_pattern)


def _download_file(
    client: Client,
    remote_src: str,
    local_dst: str,
    force: bool = False,
    preserve: bool = False,
) -> None:
    if not force and os.path.exists(local_dst):
        raise FileExistsError(f"{local_dst} already exists, use --force to overwrite")

    with client.read(remote_src) as remote_file, open(local_dst, "wb") as local_file:
        local_file.writelines(remote_file.read_range_stream(0, len(remote_file)))

    if preserve:
        status = client.get_file_info(remote_src)
        os.utime(
            local_dst,
            (status.access_time / 1000, status.modification_time / 1000),
        )
        os.chmod(local_dst, status.permission)


def _upload_file(
    client: Client,
    local_src: str,
    remote_dst: str,
    direct: bool = False,
    force: bool = False,
    preserve: bool = False,
) -> None:
    if not direct and not force:
        # Check if file already exists before we write it to a temporary file
        try:
            client.get_file_info(remote_dst)
            raise FileExistsError(
                f"{remote_dst} already exists, use --force to overwrite"
            )
        except FileNotFoundError:
            pass

    if direct:
        write_destination = remote_dst
    else:
        write_destination = f"{remote_dst}.__COPYING__"

    with (
        open(local_src, "rb") as local_file,
        client.create(
            write_destination,
            WriteOptions(overwrite=force),
        ) as remote_file,
    ):
        shutil.copyfileobj(local_file, remote_file)

    if preserve:
        st = os.stat(local_src)
        client.set_times(
            write_destination,
            int(st.st_mtime * 1000),
            int(st.st_atime * 1000),
        )
        client.set_permission(write_destination, stat.S_IMODE(st.st_mode))

    if not direct:
        client.rename(write_destination, remote_dst, overwrite=force)


def _get_widths(parsed: list[dict]) -> dict[str, int]:
    widths: dict[str, int] = defaultdict(lambda: 0)

    for file in parsed:
        for key, value in file.items():
            if isinstance(value, str):
                widths[key] = max(widths[key], len(value))

    return widths


def _human_size(num: int):
    if num < 1024:
        return str(num)

    adjusted = num / 1024.0
    for unit in ("K", "M", "G", "T", "P", "E", "Z"):
        if abs(adjusted) < 1024.0:
            return f"{adjusted:.1f}{unit}"
        adjusted /= 1024.0
    return f"{adjusted:.1f}Y"


def _client_completer(prefix: str, **kwargs) -> Iterator[str]:
    client = _client_for_url(prefix)
    path_prefix = _prefix_for_url(prefix)

    glob_results = client.glob_status(f"{_path_for_url(prefix)}*")
    for status in glob_results:
        if status.isdir:
            yield f"{path_prefix}{status.path}/"
        else:
            yield f"{path_prefix}{status.path}"


def cat(args: Namespace):
    for src in args.src:
        client = _client_for_url(src)
        for path in _glob_path(client, _path_for_url(src)):
            with client.read(path) as file:
                for chunk in file.read_range_stream(0, len(file)):
                    sys.stdout.buffer.write(chunk)

    sys.stdout.buffer.flush()


def chmod(args: Namespace):
    if not re.fullmatch(r"1?[0-7]{3}", args.octalmode):
        raise ValueError(f"Invalid mode supplied: {args.octalmode}")

    permission = int(args.octalmode, base=8)

    for url in args.path:
        client = _client_for_url(url)
        for path in _glob_path(client, _path_for_url(url)):
            if args.recursive:
                for status in client.list_status(path, True):
                    client.set_permission(status.path, permission)
            else:
                client.set_permission(path, permission)


def chown(args: Namespace):
    split = args.owner.split(":")
    if len(split) > 2:
        raise ValueError(f"Invalid owner and group pattern: {args.owner}")

    if len(split) == 1:
        owner = split[0]
        group = None
    else:
        owner = split[0] if split[0] else None
        group = split[1]

    for url in args.path:
        client = _client_for_url(url)
        for path in _glob_path(client, _path_for_url(url)):
            if args.recursive:
                for status in client.list_status(path, True):
                    client.set_owner(status.path, owner, group)
            else:
                client.set_owner(path, owner, group)


def du(args: Namespace):
    parsed: list[dict[str, str]] = []

    if args.verbose:
        header = {
            "file_size": "File Size",
            "disk_size": "Disk Size",
            "path": "Path",
        }
        if args.file_count:
            header["file_count"] = "File Count"
            header["directory_count"] = "Directory Count"

        parsed.append(header)

    for url in args.path:
        client = _client_for_url(url)
        for path in _glob_path(client, _path_for_url(url)):
            prefix = _prefix_for_url(url)

            if args.summary:
                summaries = [(prefix + path, client.get_content_summary(path))]
            else:
                summaries = []
                for status in client.list_status(path):
                    summaries.append(
                        (prefix + status.path, client.get_content_summary(status.path))
                    )

            for path, summary in summaries:
                if args.human_readable:
                    file_size = _human_size(summary.length)
                    disk_size = _human_size(summary.space_consumed)
                else:
                    file_size = str(summary.length)
                    disk_size = str(summary.space_consumed)

                parsed_file = {
                    "file_size": file_size,
                    "disk_size": disk_size,
                    "path": path,
                }

                if args.file_count:
                    parsed_file["file_count"] = str(summary.file_count)
                    parsed_file["directory_count"] = str(summary.directory_count)

                parsed.append(parsed_file)

    widths = _get_widths(parsed)

    def format(
        file: dict[str, str],
        field: str,
        right_align: bool = False,
    ):
        value = str(file[field])

        width = len(value)
        if widths and field in widths:
            width = widths[field]

        if right_align:
            return f"{value:>{width}}"
        return f"{value:{width}}"

    for file in parsed:
        formatted_fields = [
            format(file, "file_size", True),
            format(file, "disk_size", True),
            format(file, "path"),
        ]
        if args.file_count:
            formatted_fields.append(format(file, "file_count", True))
            formatted_fields.append(format(file, "directory_count", True))

        print("  ".join(formatted_fields))


def get(args: Namespace):
    paths: list[tuple[Client, str]] = []

    if len(args.src) > 1:
        srcs = args.src[:-1]
        dst = args.src[-1]
    else:
        srcs = args.src
        dst = os.getcwd()

    for url in srcs:
        client = _client_for_url(url)
        for path in _glob_path(client, _path_for_url(url)):
            paths.append((client, path))

    dst_is_dir = os.path.isdir(dst)

    if len(paths) > 1 and not dst_is_dir:
        raise ValueError("Destination must be directory when copying multiple files")
    elif not dst_is_dir:
        _download_file(
            paths[0][0],
            paths[0][1],
            dst,
            force=args.force,
            preserve=args.preserve,
        )
    else:
        with ThreadPoolExecutor(args.threads) as executor:
            futures = []
            for client, path in paths:
                filename = os.path.basename(path)

                futures.append(
                    executor.submit(
                        _download_file,
                        client,
                        path,
                        os.path.join(dst, filename),
                        force=args.force,
                        preserve=args.preserve,
                    )
                )

            # Iterate to raise any exceptions thrown
            for f in as_completed(futures):
                f.result()


def _permission_to_string(permission: str) -> str:
    """Convert permission string to rwx format"""
    return permission


def _format_acl_entry(entry) -> str:
    """Format an ACL entry for display"""
    type_name = entry.type
    permissions = _permission_to_string(entry.permissions)

    if entry.name:
        return f"{type_name}:{entry.name}:{permissions}"
    else:
        return f"{type_name}::{permissions}"


def _print_acl_status(acl_status: AclStatus, full_path: str) -> None:
    """Print ACL status for a single file"""
    print(f"# file: {full_path}")
    print(f"# owner: {acl_status.owner}")
    print(f"# group: {acl_status.group}")

    permission_string = stat.filemode(acl_status.permission)
    user_acl_entries = sorted(
        [
            entry
            for entry in acl_status.entries
            if entry.type == "user"
            and entry.name is not None
            and entry.scope == "access"
        ],
        key=lambda e: e.name or "",
    )
    group_acl_entries = sorted(
        [
            entry
            for entry in acl_status.entries
            if entry.type == "group"
            and entry.name is not None
            and entry.scope == "access"
        ],
        key=lambda e: e.name or "",
    )

    user_default_acl_entries = sorted(
        [
            entry
            for entry in acl_status.entries
            if entry.type == "user" and entry.scope == "default"
        ],
        key=lambda e: e.name or "",
    )
    group_default_acl_entries = sorted(
        [
            entry
            for entry in acl_status.entries
            if entry.type == "group" and entry.scope == "default"
        ],
        key=lambda e: e.name or "",
    )
    mask_default_acl_entries = [
        entry
        for entry in acl_status.entries
        if entry.type == "mask" and entry.scope == "default"
    ]

    other_default_acl_entries = [
        entry
        for entry in acl_status.entries
        if entry.type == "other" and entry.scope == "default"
    ]

    # Print base user permission
    print(f"user::{permission_string[1:4]}")
    for entry in user_acl_entries:
        print(_format_acl_entry(entry))

    # Print base group permission
    print(f"group::{permission_string[4:7]}")
    for entry in group_acl_entries:
        print(_format_acl_entry(entry))

    print(f"other::{permission_string[7:10]}")

    # Print default ACL entries if any exist
    for user_default in user_default_acl_entries:
        entry_str = _format_acl_entry(user_default)
        print(f"default:{entry_str}")

    for group_default in group_default_acl_entries:
        entry_str = _format_acl_entry(group_default)
        print(f"default:{entry_str}")

    for mask_default in mask_default_acl_entries:
        entry_str = _format_acl_entry(mask_default)
        print(f"default:{entry_str}")

    for other_default in other_default_acl_entries:
        entry_str = _format_acl_entry(other_default)
        print(f"default:{entry_str}")


def getfacl(args: Namespace):
    for url in args.path:
        client = _client_for_url(url)

        # Glob expand the path
        for path in _glob_path(client, _path_for_url(url)):
            prefix = _prefix_for_url(url)

            if args.recursive:
                # For recursive, list all files under this path and get their ACLs
                for status in client.list_status(path, recursive=True):
                    file_full_path = prefix + status.path
                    acl_status = client.get_acl_status(status.path)
                    _print_acl_status(acl_status, file_full_path)
                    print()
            else:
                # For non-recursive, just get the path and its ACL
                full_path = prefix + path
                acl_status = client.get_acl_status(path)
                _print_acl_status(acl_status, full_path)


def _apply_setfacl_operation(
    client: Client,
    path: str,
    operation: str,
    entries: list[AclEntry] | None,
) -> None:
    """Apply the specified setfacl operation to a path"""
    if operation == "remove_all":
        # Remove all but base ACL entries
        client.remove_acl(path)
    elif operation == "remove_default":
        # Remove default ACL
        client.remove_default_acl(path)
    elif operation == "modify":
        # Modify ACL (add new entries, keep existing)
        assert entries is not None
        client.modify_acl_entries(path, entries)
    elif operation == "remove":
        # Remove specified ACL entries
        assert entries is not None
        client.remove_acl_entries(path, entries)
    elif operation == "set":
        # Set ACL (replace all entries)
        assert entries is not None
        client.set_acl(path, entries)


def ls(args: Namespace):
    def parse_status(status: FileStatus, prefix: str) -> dict[str, int | str]:
        file_time = status.modification_time
        if args.access_time:
            file_time = status.access_time

        file_time_string = datetime.fromtimestamp(file_time / 1000).strftime(
            r"%Y-%m-%d %H:%M"
        )

        permission = status.permission
        if status.isdir:
            permission |= stat.S_IFDIR
        else:
            permission |= stat.S_IFREG

        mode = stat.filemode(permission)

        if args.human_readable:
            length_string = _human_size(status.length)
        else:
            length_string = str(status.length)

        path = prefix + status.path

        return {
            "mode": mode,
            "replication": str(status.replication) if status.replication else "-",
            "owner": status.owner,
            "group": status.group,
            "length": status.length,
            "length_formatted": length_string,
            "time": file_time,
            "time_formatted": file_time_string,
            "path": path,
        }

    def print_files(
        parsed: list[dict[str, int | str]],
        widths: dict[str, int] | None = None,
    ):
        if args.sort_time:
            parsed = sorted(parsed, key=lambda x: x["time"], reverse=not args.reverse)
        elif args.sort_size:
            parsed = sorted(parsed, key=lambda x: x["length"], reverse=not args.reverse)

        def format(
            file: dict[str, int | str],
            field: str,
            right_align: bool = False,
        ):
            value = str(file[field])

            width = len(value)
            if widths and field in widths:
                width = widths[field]

            if right_align:
                return f"{value:>{width}}"
            return f"{value:{width}}"

        for file in parsed:
            if args.path_only:
                print(file["path"])
            else:
                formatted_fields = [
                    format(file, "mode"),
                    format(file, "replication"),
                    format(file, "owner"),
                    format(file, "group"),
                    format(file, "length_formatted", True),
                    format(file, "time_formatted"),
                    format(file, "path"),
                ]
                print(" ".join(formatted_fields))

    for url in args.path:
        client = _client_for_url(url)
        for path in _glob_path(client, _glob_for_url(url)):
            status = client.get_file_info(path)

            prefix = _prefix_for_url(url)

            if status.isdir:
                parsed = [
                    parse_status(status, prefix)
                    for status in client.list_status(path, args.recursive)
                ]

                if not args.path_only:
                    print(f"Found {len(parsed)} items")

                widths = _get_widths(parsed)
                print_files(parsed, widths)
            else:
                print_files([parse_status(status, prefix)])


def mkdir(args: Namespace):
    create_parent = args.parent

    for url in args.path:
        client = _client_for_url(url)
        client.mkdirs(_path_for_url(url), create_parent=create_parent)


def mv(args: Namespace):
    _verify_nameservices_match(args.dst, *args.src)

    client = _client_for_url(args.dst)
    dst_path = _path_for_url(args.dst)

    dst_isdir = False
    try:
        dst_isdir = client.get_file_info(dst_path).isdir
    except FileNotFoundError:
        pass

    resolved_src = [
        path
        for pattern in args.src
        for path in _glob_path(client, _path_for_url(pattern))
    ]

    if len(resolved_src) > 1 and not dst_isdir:
        raise ValueError(
            "destination must be a directory if multiple sources are provided"
        )

    for src in resolved_src:
        src_path = _path_for_url(src)
        if dst_isdir:
            target_path = os.path.join(dst_path, os.path.basename(src_path))
        else:
            target_path = dst_path

        client.rename(src_path, target_path)


def put(args: Namespace):
    paths: list[str] = []

    for pattern in args.localsrc:
        paths.extend(_glob_local_path(pattern))

    if len(paths) == 0:
        raise FileNotFoundError("No files matched patterns")

    client = _client_for_url(args.dst)
    dst_path = _path_for_url(args.dst)

    dst_is_dir = False
    try:
        dst_is_dir = client.get_file_info(dst_path).isdir
    except FileNotFoundError:
        pass

    if len(paths) > 1 and not dst_is_dir:
        raise ValueError("Destination must be directory when copying multiple files")
    elif not dst_is_dir:
        _upload_file(
            client,
            paths[0],
            dst_path,
            direct=args.direct,
            force=args.force,
            preserve=args.preserve,
        )
    else:
        with ThreadPoolExecutor(args.threads) as executor:
            futures = []
            for path in paths:
                filename = os.path.basename(path)

                futures.append(
                    executor.submit(
                        _upload_file,
                        client,
                        path,
                        os.path.join(dst_path, filename),
                        direct=args.direct,
                        force=args.force,
                        preserve=args.preserve,
                    )
                )

            # Iterate to raise any exceptions thrown
            for f in as_completed(futures):
                f.result()


def rm(args: Namespace):
    for url in args.src:
        client = _client_for_url(url)
        try:
            for path in _glob_path(client, _path_for_url(url)):
                if args.skip_trash:
                    if not client.delete(path, args.recursive) and not args.force:
                        raise FileNotFoundError(f"Failed to delete {path}")
                else:
                    if not args.recursive and client.get_file_info(path).isdir:
                        raise IsADirectoryError(path)
                    try:
                        trash_path = client.trash(path)
                        if trash_path is not None:
                            print(f"Moved: {path} to trash at: {trash_path}")
                        else:
                            # File is already in the trash, so we can delete it permanently
                            if (
                                not client.delete(path, args.recursive)
                                and not args.force
                            ):
                                raise FileNotFoundError(f"Failed to delete {path}")
                    except TrashNotEnabled as err:
                        raise ValueError(
                            "Trash is not enabled. Pass --skip-trash to permanently delete the files."
                        ) from err
        except FileNotFoundError:
            if not args.force:
                raise


def rmdir(args: Namespace):
    for url in args.dir:
        client = _client_for_url(url)
        for path in _glob_path(client, _path_for_url(url)):
            status = client.get_file_info(path)
            if not status.isdir:
                raise ValueError(f"{path} is not a directory")

            client.delete(path)


def _parse_acl_spec(acl_spec: str) -> list[AclEntry]:
    """
    Parse an ACL specification string into a list of AclEntry objects.

    Supported formats:
    - user:testuser:rwx
    - group:testgroup:r-x
    - default:user:testuser:r-x
    - default:group:testgroup:rwx
    - default:other::r-x
    - user::rwx (for unnamed entries)
    - group::rwx
    - other::rwx
    """
    entries = []

    for entry_spec in acl_spec.split(","):
        entry_spec = entry_spec.strip()
        if not entry_spec:
            continue

        parts = entry_spec.split(":")

        # Check if this is a default entry
        scope = "access"
        if len(parts) > 0 and parts[0] == "default":
            scope = "default"
            parts = parts[1:]

        if len(parts) < 2:
            raise ValueError(f"Invalid ACL entry format: {entry_spec}")

        entry_type = parts[0]

        # Validate entry type
        valid_types = ("user", "group", "mask", "other")
        if entry_type not in valid_types:
            raise ValueError(
                f"Invalid ACL entry type: {entry_type}. Must be one of {valid_types}"
            )

        # Parse name and permissions
        if len(parts) == 2:
            # Format: type:permissions (e.g., "user:rwx" or "other::rwx")
            name = None
            permissions = parts[1]
        elif len(parts) == 3:
            # Format: type:name:permissions (e.g., "user:testuser:rwx")
            name = parts[1] if parts[1] else None
            permissions = parts[2]
        else:
            raise ValueError(f"Invalid ACL entry format: {entry_spec}")

        # Validate permissions format
        valid_perms = ("---", "--x", "-w-", "-wx", "r--", "r-x", "rw-", "rwx")
        if permissions not in valid_perms:
            raise ValueError(
                f"Invalid permissions: {permissions}. Must be in format like 'rwx', 'r-x', etc."
            )

        entries.append(
            AclEntry(
                type=entry_type,
                scope=scope,
                permissions=permissions,
                name=name,
            )
        )

    return entries


def setfacl(args: Namespace):
    """Set ACLs on files or directories"""

    # Determine which operation is being performed
    if args.remove_all:
        op = "remove_all"
    elif args.remove_default:
        op = "remove_default"
    elif args.modify:
        op = "modify"
    elif args.remove:
        op = "remove"
    elif args.set:
        op = "set"
    else:
        raise ValueError("Must specify one of: -b, -k, -m, -x, or --set")

    # Parse the positional arguments
    # For -m, -x, --set: first arg is acl_spec, rest are paths
    # For -b, -k: all args are paths
    entries = None
    if op in ("modify", "remove", "set"):
        if len(args.args) < 2:
            raise ValueError(
                "ACL specification and at least one path are required for this operation"
            )
        acl_spec = args.args[0]
        entries = _parse_acl_spec(acl_spec)
        paths = args.args[1:]
    else:
        if len(args.args) < 1:
            raise ValueError("At least one path is required")
        paths = args.args

    # Process each path
    for path_spec in paths:
        # Parse URL
        client = _client_for_url(path_spec)

        # Glob expand the path
        for path in _glob_path(client, _path_for_url(path_spec)):
            if args.recursive:
                # For recursive, apply to all files under this path
                for status in client.list_status(path, recursive=True):
                    _apply_setfacl_operation(
                        client,
                        status.path,
                        op,
                        entries,
                    )
            else:
                # For non-recursive, just apply to the path
                _apply_setfacl_operation(
                    client,
                    path,
                    op,
                    entries,
                )


def touch(args: Namespace):
    timestamp = None
    if args.timestamp:
        timestamp = datetime.strptime(args.timestamp, r"%Y%m%d:%H%M%S")

    for url in args.path:
        client = _client_for_url(url)
        path = _path_for_url(url)
        now = datetime.now(UTC)

        try:
            for status in _glob_status(client, _path_for_url(url)):
                new_timestamp = now if timestamp is None else timestamp
                access_time = int(new_timestamp.timestamp() * 1000)
                modification_time = int(new_timestamp.timestamp() * 1000)
                if args.access_time:
                    modification_time = status.modification_time
                if args.modification_time:
                    access_time = status.access_time

                client.set_times(path, modification_time, access_time)
        except FileNotFoundError:
            if args.only_change:
                return

            client.create(path).close()

            if timestamp:
                status = client.get_file_info(path)
                access_time = int(timestamp.timestamp() * 1000)
                modification_time = int(timestamp.timestamp() * 1000)
                if args.access_time:
                    modification_time = status.modification_time
                if args.modification_time:
                    access_time = status.access_time

                client.set_times(path, modification_time, access_time)


def fetchdt(args: Namespace):
    if args.print_tokens or args.renew or args.cancel:
        for token in Token.read_token_file(args.token_file):
            if args.print_tokens:
                print(
                    f"Token ({token.kind!r}) for {token.service!r} (alias {token.alias!r})"
                )
            elif token.kind == "HDFS_DELEGATION_TOKEN":
                # HA tokens use a logical nameservice instead of a host and port.
                service = token.service.removeprefix("ha-hdfs:")
                client = _get_client(args.fs or f"hdfs://{service}")
                if args.renew:
                    client.renew_delegation_token(token)
                else:
                    client.cancel_delegation_token(token)
        return

    client = _get_client(args.fs)
    tokens = client.get_delegation_tokens(args.renewer or "")
    if not tokens:
        raise SystemExit("fetchdt: the filesystem did not issue any delegation tokens")
    Token.write_token_file(args.token_file, tokens)


def main(in_args: Sequence[str] | None = None):
    """Run the HDFS command-line interface.

    Args:
        in_args: Command-line arguments to parse. If omitted, parse the process arguments.

    Raises:
        SystemExit: If argument parsing exits, such as after displaying help or an error.
    """
    parser = ArgumentParser(
        description="""Command line utility for interacting with HDFS using hdfs-native."""
    )

    subparsers = parser.add_subparsers(title="Subcommands", required=True)

    cat_parser = subparsers.add_parser(
        "cat",
        help="Print the contents of a file",
        description="Print the contents of a file to stdout",
        add_help=False,
    )
    cat_parser.add_argument(
        "src",
        nargs="+",
        help="File pattern to print",
    ).completer = _client_completer  # type: ignore
    cat_parser.set_defaults(func=cat)

    chmod_parser = subparsers.add_parser(
        "chmod",
        help="Changes permissions of a file",
        description="Changes permissions of a file. Only octal permissions are supported.",
        add_help=False,
    )
    chmod_parser.add_argument(
        "-R",
        "--recursive",
        action="store_true",
        help="Modify files recursively",
    )
    chmod_parser.add_argument(
        "octalmode",
        help="The mode to set the permission to in octal format",
    )
    chmod_parser.add_argument(
        "path",
        nargs="+",
        help="File pattern to update",
    ).completer = _client_completer  # type: ignore
    chmod_parser.set_defaults(func=chmod)

    chown_parser = subparsers.add_parser(
        "chown",
        help="Changes owner and group of a file",
        description="Changes owner and group of a file",
        add_help=False,
    )
    chown_parser.add_argument(
        "-R",
        "--recursive",
        action="store_true",
        help="Modify files recursively",
    )
    chown_parser.add_argument(
        "owner",
        metavar="[owner[:group] | :group]",
        help="Owner and group to set for the file",
    )
    chown_parser.add_argument(
        "path",
        nargs="+",
        help="File pattern to modify",
    ).completer = _client_completer  # type: ignore
    chown_parser.set_defaults(func=chown)

    du_parser = subparsers.add_parser(
        "du",
        help="Show the amount of space used by the files that match the specified file pattern",
        description="Show the amount of space used by the files that match the specified file pattern",
        add_help=False,
    )
    du_parser.add_argument(
        "-s",
        "--summary",
        action="store_true",
        default=False,
        help="Show the total size of matching directories instead of traversing their children",
    )
    du_parser.add_argument(
        "-h",
        "--human-readable",
        action="store_true",
        default=False,
        help="Format the size in a human-readable fashion",
    )
    du_parser.add_argument(
        "-f",
        "--file-count",
        action="store_true",
        default=False,
        help="Include the file count",
    )
    du_parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        default=False,
        help="Include a header line",
    )
    du_parser.add_argument(
        "path",
        nargs="+",
    ).completer = _client_completer  # type: ignore
    du_parser.set_defaults(func=du)

    fetchdt_parser = subparsers.add_parser(
        "fetchdt",
        help="Fetch or manage HDFS delegation tokens",
        description="Fetch HDFS delegation tokens into a local Hadoop credentials file",
    )
    fetchdt_parser.add_argument(
        "--fs",
        metavar="URL",
        help="HDFS or ViewFS URL (fetch defaults to fs.defaultFS, renew and cancel use token services)",
    )
    fetchdt_mode = fetchdt_parser.add_mutually_exclusive_group()
    fetchdt_mode.add_argument("--renewer", help="User allowed to renew fetched tokens")
    fetchdt_mode.add_argument(
        "--print",
        dest="print_tokens",
        action="store_true",
        help="Display token metadata from the file",
    )
    fetchdt_mode.add_argument(
        "--renew", action="store_true", help="Renew HDFS tokens in the file"
    )
    fetchdt_mode.add_argument(
        "--cancel", action="store_true", help="Cancel HDFS tokens in the file"
    )
    fetchdt_parser.add_argument("token_file", help="Local Hadoop credentials file")
    fetchdt_parser.set_defaults(func=fetchdt)

    get_parser = subparsers.add_parser(
        "get",
        aliases=["copyToLocal"],
        help="Copy files to a local destination",
        description="""Copy files matching a pattern to a local destination.
            When copying multiple files, the destination must be a directory""",
        add_help=False,
    )
    get_parser.add_argument(
        "-p",
        "--preserve",
        action="store_true",
        default=False,
        help="Preserve timestamps and the mode",
    )
    get_parser.add_argument(
        "-f",
        "--force",
        action="store_true",
        default=False,
        help="Overwrite the destination if it already exists",
    )
    get_parser.add_argument(
        "-t",
        "--threads",
        type=int,
        help="Number of threads to use",
        default=1,
    )
    get_parser.add_argument(
        "src",
        nargs="+",
        help="Source patterns to copy",
    ).completer = _client_completer  # type: ignore
    get_parser.add_argument(
        "localdst",
        nargs="?",
        help="Local destination to write to. Defaults to current directory.",
    )
    get_parser.set_defaults(func=get)

    getfacl_parser = subparsers.add_parser(
        "getfacl",
        help="Displays the Access Control Lists (ACLs) of files and directories",
        description="""Displays the Access Control Lists (ACLs) of files and directories.
        If a directory has a default ACL, then getfacl also displays the default ACL.""",
        add_help=False,
    )
    getfacl_parser.add_argument(
        "-R",
        "--recursive",
        action="store_true",
        help="List the ACLs of all files and directories recursively",
    )
    getfacl_parser.add_argument(
        "path",
        nargs="+",
        help="File or directory to list",
    ).completer = _client_completer  # type: ignore
    getfacl_parser.set_defaults(func=getfacl)

    setfacl_parser = subparsers.add_parser(
        "setfacl",
        help="Sets Access Control Lists (ACLs) of files and directories",
        description="""Sets Access Control Lists (ACLs) of files and directories.
        Options:
        -b: Remove all but the base ACL entries
        -k: Remove the default ACL
        -m: Modify ACL (add new entries, keep existing)
        -x: Remove specified ACL entries
        --set: Replace all ACL entries""",
        add_help=False,
    )
    setfacl_parser.add_argument(
        "-R",
        "--recursive",
        action="store_true",
        help="Apply operations to all files and directories recursively",
    )

    # Create a mutually exclusive group for the operations
    setfacl_ops = setfacl_parser.add_mutually_exclusive_group(required=True)
    setfacl_ops.add_argument(
        "-b",
        "--remove-all",
        action="store_true",
        help="Remove all but the base ACL entries",
    )
    setfacl_ops.add_argument(
        "-k",
        "--remove-default",
        action="store_true",
        help="Remove the default ACL",
    )
    setfacl_ops.add_argument(
        "-m",
        "--modify",
        action="store_true",
        help="Modify ACL. New entries are added to the ACL, and existing entries are retained.",
    )
    setfacl_ops.add_argument(
        "-x",
        "--remove",
        action="store_true",
        help="Remove specified ACL entries. Other ACL entries are retained.",
    )
    setfacl_ops.add_argument(
        "--set",
        dest="set",
        action="store_true",
        help="Fully replace the ACL, discarding all existing entries.",
    )

    # We use a custom nargs pattern to handle both cases where acl_spec is present and absent
    setfacl_parser.add_argument(
        "args",
        nargs="+",
        help="For -m/-x/--set: <acl_spec> <path> [path ...]. For -b/-k: <path> [path ...]",
    ).completer = _client_completer  # type: ignore
    setfacl_parser.set_defaults(func=setfacl)

    ls_parser = subparsers.add_parser(
        "ls",
        help="List contents that match the specified patterns",
        description="""List contents that match the specified patterns. For a directory, list its
        direct children.""",
        add_help=False,
    )
    ls_parser.add_argument(
        "-C",
        "--path-only",
        action="store_true",
        default=False,
        help="Display the path of files and directories only.",
    )
    ls_parser.add_argument(
        "-h",
        "--human-readable",
        action="store_true",
        default=False,
        help="Formats the sizes of files in a human-readable fashion rather than a number of bytes",
    )
    ls_parser.add_argument(
        "-R",
        "--recursive",
        action="store_true",
        default=False,
        help="Recursively list the contents of directories",
    )
    ls_parser.add_argument(
        "-t",
        "--sort-time",
        action="store_true",
        default=False,
        help="Sort files by modification time (most recent first)",
    )
    ls_parser.add_argument(
        "-S",
        "--sort-size",
        action="store_true",
        default=False,
        help="Sort files by size (largest first)",
    )
    ls_parser.add_argument(
        "-r",
        "--reverse",
        action="store_true",
        default=False,
        help="Reverse the order of the sort",
    )
    ls_parser.add_argument(
        "-u",
        "--access-time",
        action="store_true",
        default=False,
        help="Use the last access time instead of modification time for display and sorting",
    )
    ls_parser.add_argument(
        "path",
        nargs="+",
        help="Path to display contents of",
    ).completer = _client_completer  # type: ignore
    ls_parser.set_defaults(func=ls)

    mkdir_parser = subparsers.add_parser(
        "mkdir",
        help="Create a directory",
        description="Create a directory in a specified path",
        add_help=False,
    )
    mkdir_parser.add_argument(
        "path",
        nargs="+",
        help="Path for the directory to create",
    ).completer = _client_completer  # type: ignore
    mkdir_parser.add_argument(
        "-p",
        "--parent",
        action="store_true",
        help="Create any missing parent directories",
    )
    mkdir_parser.set_defaults(func=mkdir)

    mv_parser = subparsers.add_parser(
        "mv",
        help="Move files or directories",
        description="""Move a file or directory from <src> to <dst>. Must be part of the same name service.
        If multiple src are provided, dst must be a directory""",
        add_help=False,
    )
    mv_parser.add_argument(
        "src",
        nargs="+",
        help="Files or directories to move",
    ).completer = _client_completer  # type: ignore
    mv_parser.add_argument(
        "dst",
        help="Target destination of file or directory",
    ).completer = _client_completer  # type: ignore
    mv_parser.set_defaults(func=mv)

    put_parser = subparsers.add_parser(
        "put",
        aliases=["copyFromLocal"],
        help="Copy local files to a remote destination",
        description="""Copy files matching a pattern to a remote destination.
            When copying multiple files, the destination must be a directory""",
        add_help=False,
    )
    put_parser.add_argument(
        "-p",
        "--preserve",
        action="store_true",
        default=False,
        help="Preserve timestamps, ownership, and the mode",
    )
    put_parser.add_argument(
        "-f",
        "--force",
        action="store_true",
        default=False,
        help="Overwrite the destination if it already exists",
    )
    put_parser.add_argument(
        "-d",
        "--direct",
        action="store_true",
        default=False,
        help="Skip creation of temporary file (<dst>._COPYING_) and write directly to file",
    )
    put_parser.add_argument(
        "-t",
        "--threads",
        type=int,
        help="Number of threads to use",
        default=1,
    )
    put_parser.add_argument(
        "localsrc",
        nargs="+",
        help="Source patterns to copy",
    )
    put_parser.add_argument(
        "dst",
        help="Local destination to write to",
    ).completer = _client_completer  # type: ignore
    put_parser.set_defaults(func=put)

    rm_parser = subparsers.add_parser(
        "rm",
        help="Delete files",
        description="Delete all files matching the specified file patterns",
        add_help=False,
    )
    rm_parser.add_argument(
        "-f",
        "--force",
        action="store_true",
        default=False,
        help="Ignore if the file does not exist",
    )
    rm_parser.add_argument(
        "-r",
        "-R",
        "--recursive",
        action="store_true",
        default=False,
        help="Recursively delete directories",
    )
    rm_parser.add_argument(
        "-s",
        "--skip-trash",
        action="store_true",
        default=False,
        help="Permanently delete files instead of moving them to the trash",
    )
    rm_parser.add_argument(
        "src",
        nargs="+",
        help="File patterns to delete",
    ).completer = _client_completer  # type: ignore
    rm_parser.set_defaults(func=rm)

    rmdir_parser = subparsers.add_parser(
        "rmdir",
        help="Delete an empty directory",
        description="Delete an empty directory",
        add_help=False,
    )
    rmdir_parser.add_argument(
        "dir",
        nargs="+",
        help="Source patterns to copy",
    ).completer = _client_completer  # type: ignore
    rmdir_parser.set_defaults(func=rmdir)

    touch_parser = subparsers.add_parser(
        "touch",
        help="Updates the access and modification times of a file or creates it if it doesn't exist",
        description="""Updates the access and modification times of the file specified by the <path> to
                    the current time. If the file does not exist, then a zero length file is created
                    at <path> with current time as the timestamp of that <path>.""",
        add_help=False,
    )
    touch_parser_time_group = touch_parser.add_mutually_exclusive_group()
    touch_parser_time_group.add_argument(
        "-a",
        "--access-time",
        action="store_true",
        default=False,
        help="Only change the access time",
    )
    touch_parser_time_group.add_argument(
        "-m",
        "--modification-time",
        action="store_true",
        default=False,
        help="Only change the modification time",
    )
    touch_parser.add_argument(
        "-t",
        "--timestamp",
        help="Use specified timestamp instead of current time in the format yyyyMMdd:HHmmss",
    )
    touch_parser.add_argument(
        "-c",
        "--only-change",
        action="store_true",
        default=False,
        help="Don't create the file if it doesn't exist",
    )
    touch_parser.add_argument(
        "path",
        nargs="+",
    ).completer = _client_completer  # type: ignore
    touch_parser.set_defaults(func=touch)

    def show_help(args: Namespace):
        subparsers.choices[args.cmd].print_help()

    subparser_keys = list(subparsers.choices.keys())

    help_parser = subparsers.add_parser(
        "help",
        help="Display usage of a subcommand",
        description="Display usage of a subcommand",
    )
    help_parser.add_argument(
        "cmd",
        choices=subparser_keys,
        help="Command to show usage for",
    )
    help_parser.set_defaults(func=show_help)

    autocomplete(parser)
    args = parser.parse_args(in_args)

    # Catch broken pipes in case the output is being piped to a command that exits early
    try:
        args.func(args)
    except BrokenPipeError:
        # Python flushes standard streams on exit; redirect remaining output
        # to devnull to avoid another BrokenPipeError at shutdown
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())


if __name__ == "__main__":
    main()
