Native HDFS Python bindings based on hdfs-native Rust package.

## Installation

```bash
pip install hdfs-native
```

## Example

```python
from hdfs_native import Client

client = Client("hdfs://localhost:9000")

status = client.get_file_info("/file.txt")
```

To use explicit Kerberos credentials, pass the principal and optionally a
keytab and/or credential cache to either `Client` or `AsyncClient`:

```python
from hdfs_native import Client

client = Client(
    "hdfs://namenode.example.com:9000",
    kerberos_principal="client@EXAMPLE.COM",
    kerberos_keytab="/run/secrets/client.keytab",
)
```

`kerberos_principal` is required when `kerberos_keytab` or `kerberos_cache` is
provided. A keytab without an explicit cache uses a native in-memory cache.
The same arguments are available on `AsyncClient`.

## Delegation tokens

Use a Kerberos-authenticated client to request delegation tokens on a secure
cluster. HDFS can issue one token per NameNode service the client uses.

```python
from hdfs_native import Token

tokens = client.get_delegation_tokens("renewer")
Token.write_token_file("hdfs.tokens", tokens)
loaded_tokens = Token.read_token_file("hdfs.tokens")
```

The file uses Hadoop's Writable credentials format by default. Pass
`format="protobuf"` to write Protobuf. Set `HADOOP_TOKEN_FILE_LOCATION` to the
file's path before creating a client that should authenticate with those tokens.

The designated renewer can call `client.renew_delegation_token(token)` to get the
new expiry time in milliseconds since the Unix epoch. An authorized user can
revoke a token with `client.cancel_delegation_token(token)`. `AsyncClient`
provides the same three client methods as coroutines.

## CLI
There is a built-in CLI `hdfsn` that implements most of the behavior of `hdfs dfs` but with a more bash-like syntax. The easiest way to use the CLI is with UV.

### Install CLI with UV
```bash
uv tool install hdfs-native
```

### Auto-complete support
The CLI supports auto-complete for HDFS paths using `argcomplete`. There are two ways to enable this support

To permanently enable support for all Python modules using `argcomplete`:
```bash
uv tool install argcomplete
activate-global-python-argcomplete
```

To enable support just for `hdfsn` in your active shell:
```bash
uv tool install argcomplete
eval "$(register-python-argcomplete hdfsn)"
```

## Kerberos support
Kerberos (SASL GSSAPI) is supported through a runtime dynamic link to `libgssapi_krb5`. This must be installed separately, but is likely already installed on your system. If not you can install it by:

#### Debian-based systems
```bash
apt-get install libgssapi-krb5-2
```

#### RHEL-based systems
```bash
yum install krb5-libs
```

#### MacOS
```bash
brew install krb5
```

## Running tests
The same requirements apply as the Rust tests, requiring Java, Maven, Hadoop, and Kerberos tools to be on your path. From the repository root, install the package and its test dependencies into the shared uv environment.

```bash
uv sync --locked --package hdfs-native
cd python/hdfs-native
uv run --no-sync pytest
```
