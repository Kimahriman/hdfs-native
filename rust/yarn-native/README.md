# yarn-native

Native Apache Hadoop YARN client for Rust. Use it to submit and monitor
applications, inspect attempts and containers, and query nodes, queues, and
cluster metrics. The client supports ResourceManager HA failover, Kerberos,
and ResourceManager delegation tokens.

## Get started

```sh
cargo add yarn-native
```

From a Tokio runtime, use the async client to list running applications.

```rust,no_run
use yarn_native::records::ApplicationState;
use yarn_native::{ApplicationFilter, YarnClientBuilder};

async fn list_running() -> yarn_native::Result<()> {
    let client = YarnClientBuilder::new().build().await?;
    let mut filter = ApplicationFilter::default();
    filter.states.push(ApplicationState::Running);

    for report in client.get_applications(&filter).await? {
        println!("{} {}", report.application_id, report.name);
    }
    Ok(())
}
```

For a blocking application, use the client in `yarn_native::sync`.

```rust,no_run
use yarn_native::sync::YarnClientBuilder;

fn main() -> yarn_native::Result<()> {
    let client = YarnClientBuilder::new().build()?;
    println!("NodeManagers: {}", client.get_cluster_metrics()?.num_node_managers);
    Ok(())
}
```

## Configure the ResourceManager

Both builders load Hadoop configuration from `HADOOP_CONF_DIR` or
`$HADOOP_HOME/etc/hadoop`. Use `with_config_dir` to choose a directory and
`with_config` to override settings from XML.

- For a single ResourceManager, set `yarn.resourcemanager.address` to its RPC
  address, such as `rm.example.com:8032`.
- For HA, set `yarn.resourcemanager.ha.enabled` to `true`, specify the
  ResourceManager IDs in `yarn.resourcemanager.ha.rm-ids`, and configure
  `yarn.resourcemanager.address.<id>` or `yarn.resourcemanager.hostname.<id>`
  for each ID.
- For Kerberos, set `hadoop.security.authentication` to `kerberos` and configure
  `yarn.resourcemanager.principal`. Both builders accept an explicit client
  principal, keytab, and credential cache through their Kerberos options.

## Run tests

Run these commands from the repository root. The MiniYARN integration suite
requires Java and Maven. Its Kerberos test also uses a native GSSAPI library.

```sh
cargo test -p yarn-native
cargo test -p yarn-native --features integration-test --test miniyarn
```
