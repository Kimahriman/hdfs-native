import re
from ipaddress import IPv6Address
from typing import NamedTuple

_SCHEME = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*):(?=/)")
_AUTHORITY = re.compile(r"(\[[^\[\]]+\]|[^:\[\]]+)(?::([0-9]+))?")


class Endpoint(NamedTuple):
    scheme: str
    host: str | None
    port: int | None

    @property
    def prefix(self) -> str:
        host = self.host or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{self.port}" if self.port is not None else ""
        return f"{self.scheme}://{host}{port}"


def split_path(value: str) -> tuple[Endpoint | None, str]:
    """Split an optional filesystem endpoint from an HDFS path or glob.

    Args:
        value: A bare path or a path qualified with a scheme and optional authority.

    Returns:
        The endpoint and the untouched path. Without a scheme, the whole input
        is a path. An endpoint with no path has an empty path.

    Raises:
        ValueError: If the authority is malformed.
    """
    scheme_match = _SCHEME.match(value)
    if scheme_match is None:
        return None, value

    scheme = scheme_match[1].lower()
    remainder = value[scheme_match.end() :]
    if not remainder.startswith("//"):
        return Endpoint(scheme, None, None), remainder

    authority, slash, path = remainder[2:].partition("/")
    if not authority:
        return Endpoint(scheme, None, None), slash + path

    if any(c in "?#\\" or c.isspace() or ord(c) < 32 for c in authority):
        raise ValueError("Invalid filesystem authority")

    # Userinfo does not select the HDFS client identity.
    address = authority.rpartition("@")[2]
    match = _AUTHORITY.fullmatch(address)
    if match is None or "%" in address:
        raise ValueError("Invalid filesystem authority")

    host, port_text = match.groups()
    if host.startswith("["):
        host = str(IPv6Address(host[1:-1]))
    port = int(port_text) if port_text is not None else None
    if port is not None and port > 65535:
        raise ValueError("Filesystem port must be between 0 and 65535")

    return Endpoint(scheme, host.lower(), port), slash + path
