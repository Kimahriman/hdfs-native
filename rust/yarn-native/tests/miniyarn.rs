#![cfg(feature = "integration-test")]

use std::collections::HashMap;

use yarn_native::{
    YarnClient, YarnClientBuilder, YarnError,
    client::ApplicationFilter,
    ids::ApplicationId,
    miniyarn::{MiniYarn, YarnFeatures},
    records::{ApplicationState, ApplicationSubmissionContext},
    sync,
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to create Tokio runtime")
}

/// A client with `config`, isolated from the machine's Hadoop configuration files.
async fn client(config: HashMap<String, String>, conf_dir: &tempfile::TempDir) -> YarnClient {
    YarnClientBuilder::new()
        .with_config_dir(conf_dir.path().to_string_lossy())
        .with_config(config)
        .build()
        .await
        .expect("failed to build YarnClient")
}

async fn submit_unmanaged(client: &YarnClient, name: &str) -> ApplicationId {
    let new_application = client
        .create_application()
        .await
        .expect("failed to create an application");
    let mut context = ApplicationSubmissionContext::new(new_application.application_id, name);
    context.unmanaged_am = true;
    client
        .submit_application(context)
        .await
        .expect("failed to submit the application")
}

#[test]
fn cluster_information() {
    runtime().block_on(async {
        let cluster = MiniYarn::new().expect("failed to start MiniYARNCluster");
        let conf_dir = tempfile::tempdir().unwrap();
        let client = client(cluster.client_config(), &conf_dir).await;

        let metrics = client.get_cluster_metrics().await.unwrap();
        assert_eq!(metrics.num_node_managers, 1);
        assert_eq!(client.get_nodes(&[]).await.unwrap().len(), 1);
        assert_eq!(
            client.get_queue_info("default").await.unwrap().queue_name,
            "default"
        );
    });
}

#[test]
fn sync_application_lifecycle() {
    let cluster = MiniYarn::new().expect("failed to start MiniYARNCluster");
    let conf_dir = tempfile::tempdir().unwrap();
    let client = sync::YarnClientBuilder::new()
        .with_config_dir(conf_dir.path().to_string_lossy())
        .with_config(cluster.client_config())
        .build()
        .unwrap();

    let application_id = client.create_application().unwrap().application_id;
    let mut context = ApplicationSubmissionContext::new(application_id, "sync-lifecycle");
    context.unmanaged_am = true;
    assert_eq!(client.submit_application(context).unwrap(), application_id);

    let cloned = client.clone();
    drop(client);
    let report = cloned.get_application_report(application_id).unwrap();
    assert_eq!(report.application_id, application_id);
    assert_eq!(report.name, "sync-lifecycle");
    cloned.kill_application(application_id, None).unwrap();
}

#[test]
fn kerberos_resource_manager() {
    const ADDRESS: &str = "YARN_NATIVE_KERBEROS_TEST_ADDRESS";

    if let Ok(address) = std::env::var(ADDRESS) {
        let directory =
            std::path::PathBuf::from(std::env::var_os("YARN_NATIVE_KERBEROS_TEST_DIR").unwrap());
        let principal = std::fs::read_to_string(directory.join("principal")).unwrap();
        let realm = principal.split_once('@').unwrap().1;
        let keytab = directory.join("yarn.keytab");
        let conf_dir = tempfile::tempdir().unwrap();
        runtime().block_on(async {
            let client = YarnClientBuilder::new()
                .with_config_dir(conf_dir.path().to_string_lossy())
                .with_config([
                    ("yarn.resourcemanager.address", address),
                    (
                        "yarn.resourcemanager.principal",
                        format!("yarn/_HOST@{realm}"),
                    ),
                    ("hadoop.security.authentication", "kerberos".into()),
                ])
                .with_kerberos_principal(&principal)
                .with_kerberos_keytab(keytab.to_string_lossy())
                .build()
                .await
                .unwrap();
            assert_eq!(
                client
                    .get_cluster_metrics()
                    .await
                    .unwrap()
                    .num_node_managers,
                1
            );
        });
        return;
    }

    let cluster = MiniYarn::with_features(&[YarnFeatures::Kerberos]).unwrap();
    let directory = cluster.kerberos_test_directory().unwrap();
    // Isolate the Kerberos environment from the other Rust tests.
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "kerberos_resource_manager", "--nocapture"])
        .env(ADDRESS, cluster.resource_manager_address())
        .env("KRB5_CONFIG", directory.join("krb5.conf"))
        .env("YARN_NATIVE_KERBEROS_TEST_DIR", directory)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
}

#[test]
fn application_lifecycle() {
    runtime().block_on(async {
        let cluster = MiniYarn::new().expect("failed to start MiniYARNCluster");
        let conf_dir = tempfile::tempdir().unwrap();
        let client = client(cluster.client_config(), &conf_dir).await;

        let application_id = submit_unmanaged(&client, "lifecycle").await;
        let report = client.get_application_report(application_id).await.unwrap();
        assert_eq!(report.application_id, application_id);
        assert_eq!(report.name, "lifecycle");

        let listed = client
            .get_applications(&ApplicationFilter::default())
            .await
            .unwrap();
        assert!(
            listed
                .iter()
                .any(|report| report.application_id == application_id)
        );

        client
            .kill_application(application_id, Some("test"))
            .await
            .unwrap();
        // The ResourceManager reports an unmanaged application's kill complete right away, so
        // its clients don't retry, and finishes the kill asynchronously
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let report = client.get_application_report(application_id).await.unwrap();
            if report.state == ApplicationState::Killed {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "application still {:?}",
                report.state
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    });
}

#[test]
fn unknown_application_is_a_typed_error() {
    runtime().block_on(async {
        let cluster = MiniYarn::new().expect("failed to start MiniYARNCluster");
        let conf_dir = tempfile::tempdir().unwrap();
        let client = client(cluster.client_config(), &conf_dir).await;

        let error = client
            .get_application_report(ApplicationId::new(1, 999_999))
            .await
            .expect_err("an unknown application must fail");
        assert!(
            matches!(error, YarnError::ApplicationNotFound(_)),
            "{error:?}"
        );
    });
}

#[test]
fn client_fails_over_past_an_unreachable_resource_manager() {
    runtime().block_on(async {
        let cluster = MiniYarn::new().expect("failed to start MiniYARNCluster");
        let conf_dir = tempfile::tempdir().unwrap();
        let config = HashMap::from([
            (
                "yarn.resourcemanager.ha.enabled".to_owned(),
                "true".to_owned(),
            ),
            (
                "yarn.resourcemanager.ha.rm-ids".to_owned(),
                "rm0,rm1".to_owned(),
            ),
            (
                "yarn.resourcemanager.address.rm0".to_owned(),
                "127.0.0.1:0".to_owned(),
            ),
            (
                "yarn.resourcemanager.address.rm1".to_owned(),
                cluster.resource_manager_address().to_owned(),
            ),
        ]);
        let client = client(config, &conf_dir).await;

        let metrics = client.get_cluster_metrics().await.unwrap();
        assert_eq!(metrics.num_node_managers, 1);
    });
}

#[test]
fn applications_survive_a_resource_manager_restart() {
    runtime().block_on(async {
        let mut cluster = MiniYarn::with_features(&[YarnFeatures::Recovery])
            .expect("failed to start MiniYARNCluster");
        let conf_dir = tempfile::tempdir().unwrap();
        let client = client(cluster.client_config(), &conf_dir).await;

        let application_id = submit_unmanaged(&client, "restart").await;

        cluster
            .restart_resource_manager()
            .await
            .expect("failed to restart the ResourceManager");

        // The client reconnects, and the recovered ResourceManager still knows the application
        let report = client.get_application_report(application_id).await.unwrap();
        assert_eq!(report.application_id, application_id);
    });
}

#[test]
fn applications_survive_a_resource_manager_failover() {
    runtime().block_on(async {
        let mut cluster =
            MiniYarn::with_features(&[YarnFeatures::HA]).expect("failed to start MiniYARNCluster");
        assert_eq!(cluster.resource_manager_addresses().len(), 2);
        let conf_dir = tempfile::tempdir().unwrap();
        let client = client(cluster.client_config(), &conf_dir).await;

        let application_id = submit_unmanaged(&client, "failover").await;

        cluster
            .fail_over_resource_manager()
            .await
            .expect("failed to fail over the ResourceManager");

        // rm0 is now standby, so the client has to move on to rm1
        let report = client.get_application_report(application_id).await.unwrap();
        assert_eq!(report.application_id, application_id);
    });
}
