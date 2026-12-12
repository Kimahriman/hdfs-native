# hadoop-native

Shared Rust foundations for native Apache Hadoop clients. The HDFS and YARN
clients use this crate for configuration, Hadoop IPC, and authentication.

- `config` loads Hadoop XML configuration and applies application overrides.
- `rpc` implements Hadoop IPC connections and calls on Tokio.
- `security` provides SASL authentication, Kerberos integration, and Hadoop
  credential files. `Credentials` reads and writes tokens and secret keys in
  both Hadoop's Writable and protobuf formats.
- `glob` provides Hadoop-style glob pattern matching.

## Load Hadoop configuration

```sh
cargo add hadoop-native
```

```rust,no_run
use std::collections::HashMap;

use hadoop_native::config::Configuration;

fn main() -> hadoop_native::Result<()> {
    let overrides = HashMap::from([(
        "ipc.client.connect.timeout".to_owned(),
        "5000".to_owned(),
    )]);
    let config = Configuration::new(None, Some(overrides))?;
    println!("Connect timeout in ms: {:?}", config.get("ipc.client.connect.timeout"));
    Ok(())
}
```

With no explicit configuration directory, the loader checks `HADOOP_CONF_DIR`
and then `$HADOOP_HOME/etc/hadoop`. It reads `core-site.xml`, `hdfs-site.xml`,
`yarn-site.xml`, and `mapred-site.xml` when present. Async callers can use
`Configuration::new_async` to load configuration on Tokio's blocking pool.

Kerberos authentication uses a native GSSAPI library loaded at runtime.

## Run tests

From the repository root, run `cargo test -p hadoop-native`.
