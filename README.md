[![Hadoop Rust tests](https://img.shields.io/github/actions/workflow/status/Kimahriman/hdfs-native/rust-hadoop-test.yml?branch=master&label=Hadoop%20Rust)](https://github.com/Kimahriman/hdfs-native/actions/workflows/rust-hadoop-test.yml?query=branch%3Amaster)
[![HDFS Rust tests](https://img.shields.io/github/actions/workflow/status/Kimahriman/hdfs-native/rust-hdfs-test.yml?branch=master&label=HDFS%20Rust)](https://github.com/Kimahriman/hdfs-native/actions/workflows/rust-hdfs-test.yml?query=branch%3Amaster)
[![YARN Rust tests](https://img.shields.io/github/actions/workflow/status/Kimahriman/hdfs-native/rust-yarn-test.yml?branch=master&label=YARN%20Rust)](https://github.com/Kimahriman/hdfs-native/actions/workflows/rust-yarn-test.yml?query=branch%3Amaster)
[![HDFS Python tests](https://img.shields.io/github/actions/workflow/status/Kimahriman/hdfs-native/python-hdfs-test.yml?branch=master&label=HDFS%20Python)](https://github.com/Kimahriman/hdfs-native/actions/workflows/python-hdfs-test.yml?query=branch%3Amaster)
[![YARN Python tests](https://img.shields.io/github/actions/workflow/status/Kimahriman/hdfs-native/python-yarn-test.yml?branch=master&label=YARN%20Python)](https://github.com/Kimahriman/hdfs-native/actions/workflows/python-yarn-test.yml?query=branch%3Amaster)
[![Crates.io](https://img.shields.io/crates/v/hdfs-native.svg)](https://crates.io/crates/hdfs-native)
[![PyPI](https://img.shields.io/pypi/v/hdfs-native.svg)](https://pypi.org/project/hdfs-native)
[![Rust Docs](https://img.shields.io/docsrs/hdfs-native?label=rust%20docs)](https://docs.rs/hdfs-native/latest/hdfs_native)
[![Python Docs](https://img.shields.io/readthedocs/hdfs-native?label=python%20docs)](https://hdfs-native.readthedocs.io)

# Native Rust HDFS client

`hdfs-native` is an HDFS client written natively in Rust. It supports nearly all major features of an HDFS client, and several key client configuration options listed below.

## Supported HDFS features

Here is a list of currently supported and unsupported but possible future features.

### HDFS Operations

- [x] Listing
- [x] Reading
- [x] Writing
- [x] Rename
- [x] Delete
- [x] Basic Permissions and ownership
- [x] ACLs
- [x] Access checks
- [x] Content summary
- [x] Set replication
- [x] Set timestamps

### HDFS Features

- [x] Name Services
- [x] Observer reads
- [x] ViewFS
- [x] Router based federation
- [x] Erasure coded reads and writes
  - RS schema only, no support for RS-Legacy or XOR

### Security Features

- [x] Kerberos authentication (GSSAPI SASL support) (requires libgssapi_krb5, see below)
- [x] Token authentication (DIGEST-MD5 SASL support)
- [x] HDFS delegation token issuance, renewal and cancellation, and Hadoop credentials files (Rust)
- [x] NameNode SASL connection
- [x] DataNode SASL connection
- [x] DataNode data transfer encryption
- [x] Encryption at rest (KMS support) (requires the `kms` feature, off by default — see below)

### Kerberos Support

Kerberos (SASL GSSAPI) mechanism is supported through a runtime dynamic link to `libgssapi_krb5`. This must be installed separately, but is likely already installed on your system. If not you can install it by:

Clients can supply explicit Kerberos settings with the following builder
methods:

- `with_kerberos_principal(principal)` — set the Kerberos principal (required
  when a keytab or cache is supplied).
- `with_kerberos_keytab(keytab)` — use a keytab for credential acquisition.
- `with_kerberos_cache(cache)` — use a credential cache such as
  `FILE:/run/krb5/client.ccache`.

Kerberos RPCs authenticate to the NameNode or ResourceManager without forwarding
the client's GSSAPI credentials.

For example:

```rust,no_run
use hdfs_native::ClientBuilder;

let client = ClientBuilder::new()
    .with_url("hdfs://namenode.example.com:9000")
    .with_kerberos_principal("client@EXAMPLE.COM")
    .with_kerberos_keytab("/run/secrets/client.keytab")
    .build()
    .unwrap();
```

These methods are available on both the asynchronous and synchronous
builders. This is native credential-store behavior rather than Hadoop Java's
Subject-based credential storage. Explicit stores require a GSSAPI
implementation exporting `gss_acquire_cred_from`.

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

#### Windows

Download and install the Microsoft Kerberos package from https://web.mit.edu/kerberos/dist/

Make sure `<INSTALL FOLDER>\MIT\Kerberos\bin` is in `%PATH%` so `gssapi64.dll` can be loaded.

### Encryption at rest (KMS)

Reading and writing files in an HDFS encryption zone requires the `kms` Cargo feature, which is off by default. Enable it by picking a TLS backend:

```toml
# Pure-Rust TLS (rustls)
hdfs-native = { version = "...", features = ["kms-rustls-tls"] }

# rustls with the crypto provider selected by the final binary
hdfs-native = { version = "...", features = ["kms-rustls-no-provider"] }

# System TLS (OpenSSL / Secure Transport / SChannel)
hdfs-native = { version = "...", features = ["kms-native-tls"] }
```

The bare `kms` feature supports plaintext `http://` KMS endpoints only; use a TLS variant for `https://`. `kms-rustls-tls` enables reqwest's default rustls crypto provider. With `kms-rustls-no-provider`, the final binary must enable a rustls provider (such as `ring`) and install it as the default provider. The KMS endpoint comes from `hadoop.security.key.provider.path`. The Python package enables `kms-rustls-tls` by default.

## Supported HDFS Settings

The client will attempt to read Hadoop configs `core-site.xml` and `hdfs-site.xml` in the directories `$HADOOP_CONF_DIR` or if that doesn't exist, `$HADOOP_HOME/etc/hadoop`. Passing configs in run time is supported as well via `client::ClientBuilder`. Currently the supported configs that are used are:

- `fs.defaultFS` - Client::default() support
- `fs.permissions.umask-mode` - Umask that `mkdirs` and `create` apply to new directories and files, in octal or symbolic form. Defaults to `022`. The deprecated `dfs.umaskmode` is used when it is not set
- `dfs.blocksize` - Block size of new files that `WriteOptions` leaves unset, in bytes or with a size suffix such as `128m`. The deprecated `dfs.block.size` is used when it is not set. Without either, the NameNode's default is used
- `dfs.replication` - Replication of new files that `WriteOptions` leaves unset. Without it, the NameNode's default is used
- `hadoop.security.authentication` - Enables Kerberos
- `hdfs-native.namespace.anchor` and `hdfs-native.namespace.block-pool-id` - Optional HDFS namespace verification. Set both to an administrator-controlled, readable, finalized nonempty file and its independently verified block pool ID. Requires direct HDFS with Kerberos authentication. Each new NameNode connection must verify the anchor before serving application calls. Unsupported proxy providers and ViewFS are rejected when enabled. This verifies the expected namespace, but cannot distinguish a cloned namespace that preserves the same block pool ID.
- `dfs.namenode.kerberos.principal` - Expected NameNode principal. For `_HOST`, the client prefers the connected endpoint’s canonical hostname when reverse and forward DNS agree, then tries the configured DNS name.
- `dfs.namenode.kerberos.principal.pattern` - Hadoop glob applied to the advertised Kerberos principal when the expected NameNode principal is omitted. Realm resolution honors Kerberos hostname mappings. Defaults to `*`, as in Hadoop. An empty value disables the pattern fallback.
- `hadoop.rpc.protection` - Comma-separated RPC protection levels in preference order. The client uses the first configured level supported by the server. The default order is `privacy,integrity,authentication`. An explicit integrity or privacy requirement takes precedence over SIMPLE fallback.
- `dfs.ha.namenodes` - name service support
- `dfs.namenode.rpc-address.*` - name service support
- `dfs.user.home.dir.prefix` - Home directory prefix for HDFS paths
- `dfs.client.failover.resolve-needed.*` - DNS based NameNode discovery
- `dfs.client.failover.resolver.useFQDN.*` - DNS based NameNode discovery
- `dfs.client.failover.random.order.*` - Randomize order of NameNodes to try
- `dfs.client.failover.proxy.provider.*` - Supports the behavior of the following proxy providers. Any other values will default back to the `ConfiguredFailoverProxyProvider` behavior:
  - `org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider`
  - `org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider`
  - `org.apache.hadoop.hdfs.server.namenode.ha.RouterObserverReadConfiguredFailoverProxyProvider`
- `dfs.client.use.datanode.hostname` - Use DataNode hostnames instead of IP addresses for DataNode connections
- `dfs.client.socket-timeout` - Milliseconds a DataNode connection can go without receiving data before a read fails over to the next replica. Defaults to 60000; 0 disables it
- `ipc.client.connect.timeout` - Milliseconds to wait for a NameNode RPC connection before failing over. Defaults to 20000; 0 disables it
- `ipc.client.rpc-timeout.ms` - Milliseconds to wait for a NameNode RPC response. Also limits how long authenticating a new NameNode connection can take. Defaults to 120000; 0 disables the timeout
- `ipc.client.fallback-to-simple-auth-allowed` - Lets a client with security enabled connect to a NameNode that only uses SIMPLE authentication. Defaults to false
- `dfs.client.block.write.replace-datanode-on-failure.enable`
- `dfs.client.block.write.replace-datanode-on-failure.policy`
- `dfs.client.block.write.replace-datanode-on-failure.best-effort`
- `dfs.data.transfer.protection` - Enables DataNode data transfer protection negotiation when set
- `hadoop.security.key.provider.path` - KMS endpoint for reading/writing files in encryption zones (requires the `kms` feature)
- `fs.viewfs.mounttable.*.homedir` - ViewFS home directory prefix
- `fs.viewfs.mounttable.*.link.*` - ViewFS links
- `fs.viewfs.mounttable.*.linkFallback` - ViewFS link fallback

All other settings are generally assumed to be the defaults currently. Any setups that require other customized Hadoop client configs may not work correctly.

## Building

```
cargo build
```

The Rust implementation is split into three crates:

- [`rust/hadoop-native`](rust/hadoop-native/README.md) contains reusable Hadoop configuration, common protobuf,
  authentication, and IPC/RPC functionality.
- `rust/hdfs-native` contains the HDFS client, NameNode/DataNode protocols,
  glob handling, erasure coding, and filesystem APIs.
- [`rust/yarn-native`](rust/yarn-native/README.md) contains YARN configuration, ResourceManager RPC proxying,
  and YARN protocol definitions.

For Kerberos authentication to a YARN ResourceManager, configure `yarn.resourcemanager.principal`. This accepts a full principal or a principal with `_HOST` in its hostname component.

## Object store implementation

An object_store implementation for HDFS is provided in the [hdfs-native-object-store](https://github.com/datafusion-contrib/hdfs-native-object-store) crate.

## Running tests

The tests are mostly integration tests that utilize a small Java application in `rust/hdfs-native/minidfs/` that runs a custom `MiniDFSCluster`. To run the tests, you need to have Java, Maven, Hadoop binaries, and Kerberos tools available and on your path. Any Java version between 8 and 17 should work.

```bash
cargo test -p hdfs-native --features integration-test
```

YARN integration tests use a separate Java `MiniYARNCluster` harness under
`rust/yarn-native/miniyarn/`. They require Java and Maven. The Kerberos case
starts a local KDC and uses the native GSSAPI library.

```bash
cargo test -p yarn-native --features integration-test --test miniyarn
```

Add `kms-rustls-tls` to the feature list to also run the encryption-zone (KMS) tests: `--features integration-test,kms-rustls-tls`.

On macOS with Homebrew Kerberos, make sure the test binaries load Homebrew's
GSSAPI library. This version supports credential stores used by the explicit
keytab/cache integration tests:

```bash
export DYLD_LIBRARY_PATH="$(brew --prefix krb5)/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
```

### Python tests

See the [HDFS Python README](./python/hdfs-native/README.md) and the
[YARN Python README](./python/yarn-native/README.md).

## Running benchmarks

Some of the benchmarks compare performance to the JVM based client through libhdfs via the fs-hdfs3 crate. Because of that, some extra setup is required to run the benchmarks:

```bash
export HADOOP_CONF_DIR=$(pwd)/target/test
export CLASSPATH=$(hadoop classpath)
```

then you can run the benchmarks with

```bash
cargo bench -p hdfs-native --features benchmark
```

The `benchmark` feature is required to expose `minidfs` and the internal erasure coding functions to benchmark.

## Running examples

The examples make use of the `minidfs` module to create a simple HDFS cluster to run the example. This requires including the `integration-test` feature to enable the `minidfs` module. Alternatively, if you want to run the example against an existing HDFS cluster you can exclude the `integration-test` feature and make sure your `HADOOP_CONF_DIR` points to a directory with HDFS configs for talking to your cluster.

```bash
cargo run --example simple --features integration-test
```
