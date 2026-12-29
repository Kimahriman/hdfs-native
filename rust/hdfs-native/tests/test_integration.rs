#[cfg(feature = "integration-test")]
mod common;

#[cfg(feature = "integration-test")]
mod test {
    use crate::common::{EnvVarGuard, TEST_FILE_INTS, assert_bufs_equal};
    use bytes::{BufMut, Bytes, BytesMut};
    use hdfs_native::{
        Client, Credentials, HdfsError, Result, SerializedFormat, Token, WriteOptions,
        acl::{AclEntry, FsAction},
        client::{ClientBuilder, FileStatus},
        minidfs::{DfsFeatures, MiniDfs},
        sync::ClientBuilder as SyncClientBuilder,
        test::PROXY_CALLS,
    };
    use serial_test::serial;
    use std::collections::HashSet;
    use std::io::{Read, Seek, SeekFrom, Write};
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    use whoami::username;

    #[tokio::test]
    #[serial]
    async fn test_basic_hdfs_operations() {
        let _ = env_logger::builder().is_test(true).try_init();
        let dfs = MiniDfs::default();
        let client = ClientBuilder::new().build().unwrap();

        let tokens = client.get_delegation_tokens("").await.unwrap();
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].kind(), "HDFS_DELEGATION_TOKEN");
        assert_eq!(tokens[0].service(), "127.0.0.1:9000");
        client.cancel_delegation_token(&tokens[0]).await.unwrap();
        test_basic_hdfs_suite(&client).await.unwrap();
        assert_security_enabled_client_fallback().await;
        test_umask().await.unwrap();
        test_block_size_and_replication(&dfs.url).await.unwrap();
    }

    async fn test_umask() -> Result<()> {
        let client = ClientBuilder::new()
            .with_config([("fs.permissions.umask-mode", "007")])
            .build()?;
        let permission =
            async |path: &str| Ok::<_, HdfsError>(client.get_file_info(path).await?.permission);

        client.mkdirs("/umask/dir", 0o777, true).await?;
        client
            .create("/umask/file", WriteOptions::default())
            .await?
            .close()
            .await?;
        assert_eq!(permission("/umask").await?, 0o770);
        assert_eq!(permission("/umask/dir").await?, 0o770);
        assert_eq!(permission("/umask/file").await?, 0o660);

        // With a default ACL on the parent, the NameNode uses the unmasked permission.
        client.mkdirs("/umask/acl", 0o755, false).await?;
        client.set_permission("/umask/acl", 0o755).await?;
        client
            .modify_acl_entries(
                "/umask/acl",
                vec![AclEntry::new(
                    "user",
                    "default",
                    "r--",
                    Some("testuser".to_string()),
                )],
            )
            .await?;
        client.mkdirs("/umask/acl/dir", 0o777, false).await?;
        assert_eq!(permission("/umask/acl/dir").await?, 0o755);

        client.delete("/umask", true).await?;
        Ok(())
    }

    async fn test_block_size_and_replication(url: &str) -> Result<()> {
        let empty_conf_dir = tempfile::tempdir()?;
        let no_config_client = ClientBuilder::new()
            .with_url(url)
            .with_config_dir(empty_conf_dir.path().to_str().unwrap())
            .build()?;
        let config_client = ClientBuilder::new()
            .with_config([("dfs.blocksize", "32m"), ("dfs.replication", "1")])
            .build()?;
        let created = async |client: &Client, path: &str, options: WriteOptions| {
            client.create(path, options).await?.close().await?;
            let status = client.get_file_info(path).await?;
            Ok::<_, HdfsError>((status.blocksize, status.replication))
        };

        // MiniDFS sets the NameNode's block size to 16 MiB. Java's default is 128 MiB.
        assert_eq!(
            created(&no_config_client, "/create/server", WriteOptions::default()).await?,
            (Some(16 << 20), Some(3))
        );
        assert_eq!(
            created(&config_client, "/create/config", WriteOptions::default()).await?,
            (Some(32 << 20), Some(1))
        );
        let options = WriteOptions::default().block_size(8 << 20).replication(2);
        assert_eq!(
            created(&config_client, "/create/options", options).await?,
            (Some(8 << 20), Some(2))
        );

        config_client.delete("/create", true).await?;
        Ok(())
    }

    async fn assert_security_enabled_client_fallback() {
        let secure_client = |fallback_allowed: bool| {
            ClientBuilder::new()
                .with_config([
                    ("hadoop.security.authentication", "kerberos".to_string()),
                    (
                        "ipc.client.fallback-to-simple-auth-allowed",
                        fallback_allowed.to_string(),
                    ),
                ])
                .build()
                .unwrap()
        };

        let result = secure_client(false).get_file_info("/").await;
        assert!(matches!(result, Err(HdfsError::SASLError(_))), "{result:?}");

        secure_client(true).get_file_info("/").await.unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn test_security_kerberos() {
        let _ = env_logger::builder().is_test(true).try_init();
        let dfs = MiniDfs::with_features(&HashSet::from([DfsFeatures::Security]));
        let client = ClientBuilder::new().build().unwrap();

        let conf_dir = tempfile::tempdir().unwrap();
        let client_with_pattern = |pattern: Option<&str>| {
            let config = [("hadoop.security.authentication", "kerberos")]
                .into_iter()
                .chain(pattern.map(|value| ("dfs.namenode.kerberos.principal.pattern", value)));
            ClientBuilder::new()
                .with_url(&dfs.url)
                .with_config_dir(conf_dir.path().to_str().unwrap())
                .with_config(config)
                .build()
                .unwrap()
        };
        for pattern in [None, Some("hdfs/*@*")] {
            client_with_pattern(pattern)
                .get_file_info("/")
                .await
                .unwrap();
        }
        for pattern in ["other/*@*", ""] {
            let result = client_with_pattern(Some(pattern)).get_file_info("/").await;
            assert!(matches!(result, Err(HdfsError::SASLError(_))), "{result:?}");
        }

        test_feature_round_trip(&client).await.unwrap();
        test_relative_paths(&client, true).await.unwrap();
        test_permission_checks(&client, false).await.unwrap();
        test_explicit_keytab_without_default_cache(&dfs).await;
        test_explicit_cache_without_default_cache(&dfs).await;
        test_delegation_tokens(&client, &dfs.url, "127.0.0.1:9000").await;
    }

    /// The URL with `localhost` in place of `127.0.0.1`, for a single NameNode.
    fn hostname_url(url: &str) -> Option<String> {
        url.contains("127.0.0.1")
            .then(|| url.replace("127.0.0.1", "localhost"))
    }

    /// Gets, renews, uses and cancels a delegation token. `client` must use Kerberos.
    async fn test_delegation_tokens(client: &Client, url: &str, expected_service: &str) {
        let tokens = client.get_delegation_tokens("hdfs").await.unwrap();
        assert_eq!(tokens.len(), 1);
        let token = &tokens[0];
        assert_eq!(token.kind(), "HDFS_DELEGATION_TOKEN");
        assert_eq!(token.service(), expected_service);
        if let Some(by_hostname) = hostname_url(url) {
            let hostname_client = ClientBuilder::new().with_url(&by_hostname).build().unwrap();
            let mut hostname_tokens = hostname_client.get_delegation_tokens("hdfs").await.unwrap();
            let mut named_by_host = hostname_tokens.pop().unwrap();
            assert_eq!(named_by_host.service(), expected_service);
            named_by_host.set_service(by_hostname.trim_start_matches("hdfs://"));
            assert!(
                hostname_client
                    .renew_delegation_token(&named_by_host)
                    .await
                    .unwrap()
                    > 0
            );
            hostname_client
                .cancel_delegation_token(&named_by_host)
                .await
                .unwrap();
        }

        let now_millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert!(client.renew_delegation_token(token).await.unwrap() > now_millis);

        let token_dir = tempfile::tempdir().unwrap();
        let token_file = token_dir.path().join("tokens");
        Credentials::from(tokens.clone())
            .write_token_file(&token_file, SerializedFormat::Writable)
            .unwrap();
        {
            // Without a Kerberos ticket, the client can only authenticate with the token
            let _cache_guard = EnvVarGuard::set("KRB5CCNAME", "FILE:target/test/nonexistent-cache");
            let _token_guard =
                EnvVarGuard::set("HADOOP_TOKEN_FILE_LOCATION", token_file.to_str().unwrap());
            let token_client = ClientBuilder::new().with_url(url).build().unwrap();
            test_feature_round_trip(&token_client).await.unwrap();
            ClientBuilder::new()
                .with_url(url)
                .with_config([("hadoop.security.authentication", "simple")])
                .build()
                .unwrap()
                .get_file_info("/")
                .await
                .unwrap();

            // Token services are IP addresses, like Java's, so a client that connects by
            // hostname finds the token too
            if let Some(by_hostname) = hostname_url(url) {
                let hostname_client = ClientBuilder::new().with_url(&by_hostname).build().unwrap();
                test_feature_round_trip(&hostname_client).await.unwrap();

                // Tokens named by the hostname, as hdfs-native named them before, still work
                let mut named_by_host = token.clone();
                named_by_host.set_service(by_hostname.trim_start_matches("hdfs://"));
                let host_token_file = token_dir.path().join("tokens-by-host");
                Credentials::from(vec![named_by_host])
                    .write_token_file(&host_token_file, SerializedFormat::Protobuf)
                    .unwrap();
                let _host_token_guard = EnvVarGuard::set(
                    "HADOOP_TOKEN_FILE_LOCATION",
                    host_token_file.to_str().unwrap(),
                );
                let hostname_client = ClientBuilder::new().with_url(&by_hostname).build().unwrap();
                test_feature_round_trip(&hostname_client).await.unwrap();
            }

            client.cancel_delegation_token(token).await.unwrap();
            let cancelled_client = ClientBuilder::new().with_url(url).build().unwrap();
            let result = cancelled_client.get_file_info("/").await;
            assert!(result.is_err(), "{result:?}");
        }
        assert!(client.renew_delegation_token(token).await.is_err());

        let other_service = Token::new(
            token.identifier().to_vec(),
            token.password().to_vec(),
            token.kind(),
            "other:8020",
        );
        assert!(matches!(
            client.renew_delegation_token(&other_service).await,
            Err(HdfsError::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    #[serial]
    async fn test_security_kerberos_keytab_populates_explicit_cache() {
        let _ = env_logger::builder().is_test(true).try_init();
        let dfs = MiniDfs::with_features(&HashSet::from([DfsFeatures::Security]));
        test_keytab_populates_explicit_cache(&dfs).await;
    }

    async fn test_explicit_keytab_without_default_cache(dfs: &MiniDfs) {
        let _cache_guard = EnvVarGuard::set("KRB5CCNAME", "FILE:target/test/nonexistent-cache");

        let client = ClientBuilder::new()
            .with_url(&dfs.url)
            .with_kerberos_principal("hdfs/localhost")
            .with_kerberos_keytab("target/test/hdfs.keytab")
            .build()
            .unwrap();
        assert_explicit_kerberos_io(&client, "/explicit-keytab").await;
    }

    async fn test_explicit_cache_without_default_cache(dfs: &MiniDfs) {
        let _cache_guard = EnvVarGuard::set("KRB5CCNAME", "FILE:target/test/nonexistent-cache");

        let client = ClientBuilder::new()
            .with_url(&dfs.url)
            .with_kerberos_principal("hdfs/localhost")
            .with_kerberos_cache("FILE:target/test/krbcache")
            .build()
            .unwrap();
        assert_explicit_kerberos_io(&client, "/explicit-cache").await;
    }

    async fn test_keytab_populates_explicit_cache(dfs: &MiniDfs) {
        match std::fs::remove_file("target/test/explicit-keytab-cache") {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove the previous explicit Kerberos cache: {error}"),
        }
        let _cache_guard = EnvVarGuard::set("KRB5CCNAME", "FILE:target/test/nonexistent-cache");

        let client = ClientBuilder::new()
            .with_url(&dfs.url)
            .with_kerberos_principal("hdfs/localhost")
            .with_kerberos_keytab("target/test/hdfs.keytab")
            .with_kerberos_cache("FILE:target/test/explicit-keytab-cache")
            .build()
            .unwrap();
        assert_explicit_kerberos_io(&client, "/explicit-keytab-cache").await;
    }

    async fn assert_explicit_kerberos_io(client: &Client, path: &str) {
        let payload = b"credentials are scoped to this client";
        let mut writer = client
            .create(path, WriteOptions::default().overwrite(true))
            .await
            .unwrap();
        writer
            .write_bytes(Bytes::from_static(payload))
            .await
            .unwrap();
        writer.close().await.unwrap();
        let mut reader = client.read(path).await.unwrap();
        let actual = reader.read_bytes(payload.len()).await.unwrap();
        assert_eq!(actual.as_ref(), payload);
        assert!(client.delete(path, false).await.unwrap());
    }

    #[tokio::test]
    #[serial]
    async fn test_security_token() {
        let _ = env_logger::builder().is_test(true).try_init();
        let _dfs =
            MiniDfs::with_features(&HashSet::from([DfsFeatures::Security, DfsFeatures::Token]));
        let client = ClientBuilder::new().build().unwrap();

        test_feature_round_trip(&client).await.unwrap();
        test_permission_checks(&client, true).await.unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn test_integrity_kerberos() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Integrity,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_integrity_token() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Token,
            DfsFeatures::Integrity,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_privacy_kerberos() {
        test_feature_configuration(HashSet::from([DfsFeatures::Security, DfsFeatures::Privacy]))
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_privacy_token() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Token,
            DfsFeatures::Privacy,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_aes() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Privacy,
            DfsFeatures::AES,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_forced_data_transfer_encryption() {
        // DataTransferEncryption enabled but privacy isn't, still force encryption
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::DataTransferEncryption,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_data_transfer_encryption() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Privacy,
            DfsFeatures::DataTransferEncryption,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_data_transfer_encryption_aes() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Privacy,
            DfsFeatures::DataTransferEncryption,
            DfsFeatures::AES,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_basic_ha() {
        test_feature_configuration(HashSet::from([DfsFeatures::HA])).await;
    }

    #[tokio::test]
    #[serial]
    async fn test_security_privacy_ha() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Privacy,
            DfsFeatures::HA,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_security_token_ha() {
        test_feature_configuration(HashSet::from([
            DfsFeatures::Security,
            DfsFeatures::Token,
            DfsFeatures::HA,
        ]))
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn test_rbf() {
        test_feature_configuration(HashSet::from([DfsFeatures::RBF])).await;
    }

    #[test]
    #[serial]
    fn test_no_tokio() {
        let _ = env_logger::builder().is_test(true).try_init();
        let _dfs = MiniDfs::default();
        let client = ClientBuilder::new().build().unwrap();

        futures::executor::block_on(client.get_file_info("/")).unwrap();
    }

    #[test]
    #[serial]
    fn test_basic_sync_client() -> Result<()> {
        let _ = env_logger::builder().is_test(true).try_init();

        let _dfs = MiniDfs::with_features(&HashSet::new());
        let client = SyncClientBuilder::new().build()?;

        let write_options = WriteOptions::default().overwrite(true);
        let mut writer = client.create("/syncfile", &write_options)?;
        writer.write_all(b"hello ").unwrap();
        writer.close()?;

        assert_eq!(client.get_file_info("/syncfile")?.length, 6);

        let statuses: Vec<FileStatus> = client
            .list_status_iter("/", false)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter(|status| !status.isdir)
            .collect();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].path, "/syncfile");

        let mut writer = client.append("/syncfile")?;
        writer.write_all(b"sync").unwrap();
        writer.close()?;

        let mut reader = client.read("/syncfile")?;
        assert_eq!(reader.file_length(), 10);
        let mut prefix = [0; 6];
        reader.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"hello ");
        assert_eq!(reader.tell(), 6);
        assert_eq!(Seek::seek(&mut reader, SeekFrom::Start(0)).unwrap(), 0);

        let data = reader.read_range(0, reader.file_length())?;
        assert_eq!(data.as_ref(), b"hello sync");

        let streamed = reader
            .read_range_stream(6, 4)
            .collect::<Result<Vec<_>>>()?
            .concat();
        assert_eq!(streamed, b"sync");

        assert!(client.delete("/syncfile", false)?);
        assert!(client.get_file_info("/syncfile").is_err());

        Ok(())
    }

    async fn test_basic_hdfs_suite(client: &Client) -> Result<()> {
        let mut file = client.create("/testfile", WriteOptions::default()).await?;
        let mut test_file = BytesMut::with_capacity(TEST_FILE_INTS * std::mem::size_of::<i32>());
        for i in 0..TEST_FILE_INTS as i32 {
            test_file.put_i32(i);
        }
        file.write_bytes(test_file.freeze()).await?;
        file.close().await?;

        test_file_info(client).await?;
        test_listing(client).await?;
        test_rename(client).await?;
        test_dirs(client).await?;
        test_read_write(client).await?;
        test_relative_paths(client, false).await?;
        // We use writing to create files, so do this after
        test_recursive_listing(client).await?;
        test_glob(client).await?;
        test_set_times(client).await?;
        test_set_owner(client).await?;
        test_set_permission(client).await?;
        test_set_replication(client).await?;
        test_get_content_summary(client).await?;
        test_acls(client).await?;
        test_permission_checks(client, false).await?;

        Ok(())
    }

    async fn test_feature_configuration(features: HashSet<DfsFeatures>) {
        let _ = env_logger::builder().is_test(true).try_init();
        let has_ha = features.contains(&DfsFeatures::HA);
        let dfs = MiniDfs::with_features(&features);
        let client = ClientBuilder::new().build().unwrap();

        test_feature_round_trip(&client).await.unwrap();
        if !has_ha
            && features.contains(&DfsFeatures::Security)
            && !features.contains(&DfsFeatures::Token)
            && (features.contains(&DfsFeatures::Integrity)
                || features.contains(&DfsFeatures::Privacy))
        {
            let conf_dir = tempfile::tempdir().unwrap();
            ClientBuilder::new()
                .with_url(&dfs.url)
                .with_config_dir(conf_dir.path().to_str().unwrap())
                .with_config([
                    ("hadoop.security.authentication", "kerberos"),
                    ("dfs.namenode.kerberos.principal", "hdfs/_HOST"),
                ])
                .build()
                .unwrap()
                .get_file_info("/")
                .await
                .unwrap();
        }
        if has_ha {
            test_observer_read(&client).await.unwrap();
        }
        if has_ha
            && features.contains(&DfsFeatures::Security)
            && !features.contains(&DfsFeatures::Token)
        {
            ClientBuilder::new()
                .with_url(&dfs.url)
                .with_config([("dfs.namenode.kerberos.principal", "")])
                .build()
                .unwrap()
                .get_file_info("/")
                .await
                .unwrap();
            test_delegation_tokens(&client, &dfs.url, "ha-hdfs:minidfs-ns").await;
        }
    }

    async fn test_feature_round_trip(client: &Client) -> Result<()> {
        let path = "/feature-smoke-test";
        let expected = b"feature-specific HDFS round trip";
        let mut writer = client
            .create(path, WriteOptions::default().overwrite(true))
            .await?;
        writer.write_bytes(Bytes::from_static(expected)).await?;
        writer.close().await?;

        let status = client.get_file_info(path).await?;
        assert_eq!(status.length, expected.len());

        let mut reader = client.read(path).await?;
        let actual = reader.read_bytes(expected.len()).await?;
        assert_eq!(actual.as_ref(), expected);
        client.delete(path, false).await?;
        Ok(())
    }

    async fn test_file_info(client: &Client) -> Result<()> {
        let status = client.get_file_info("/testfile").await?;
        assert_eq!(status.path, "/testfile");
        assert_eq!(status.length, TEST_FILE_INTS * 4);

        let status = client.get_file_info("/").await?;
        assert_eq!(status.path, "/");
        assert!(status.isdir);
        Ok(())
    }

    async fn test_listing(client: &Client) -> Result<()> {
        let statuses: Vec<FileStatus> = client
            .list_status("/", false)
            .await?
            .into_iter()
            // Only include files, since federation things could result in folders being created
            .filter(|s| !s.isdir)
            .collect();
        assert_eq!(statuses.len(), 1);
        let status = &statuses[0];
        assert_eq!(status.path, "/testfile");
        assert_eq!(status.length, TEST_FILE_INTS * 4);
        Ok(())
    }

    async fn test_rename(client: &Client) -> Result<()> {
        client.rename("/testfile", "/testfile2", false).await?;

        assert!(client.list_status("/testfile", false).await.is_err());
        assert_eq!(client.list_status("/testfile2", false).await?.len(), 1);

        client.rename("/testfile2", "/testfile", false).await?;
        assert!(client.list_status("/testfile2", false).await.is_err());
        assert_eq!(client.list_status("/testfile", false).await?.len(), 1);

        Ok(())
    }

    async fn test_dirs(client: &Client) -> Result<()> {
        client.mkdirs("/testdir", 0o755, false).await?;
        assert!(
            client
                .list_status("/testdir", false)
                .await
                .is_ok_and(|s| s.is_empty())
        );

        client.delete("/testdir", false).await?;
        assert!(client.list_status("/testdir", false).await.is_err());

        client.mkdirs("/testdir1/testdir2", 0o755, true).await?;
        assert!(
            client
                .list_status("/testdir1", false)
                .await
                .is_ok_and(|s| s.len() == 1)
        );

        // Deleting non-empty dir without recursive fails
        assert!(client.delete("/testdir1", false).await.is_err());
        assert!(client.delete("/testdir1", true).await.is_ok_and(|r| r));

        Ok(())
    }

    async fn test_read_write(client: &Client) -> Result<()> {
        let write_options = WriteOptions::default().overwrite(true);

        // Create an empty file
        let mut writer = client.create("/newfile", &write_options).await?;

        writer.close().await?;

        assert_eq!(client.get_file_info("/newfile").await?.length, 0);

        let mut writer = client.create("/newfile", &write_options).await?;

        let mut file_contents = BytesMut::new();
        let mut data = BytesMut::new();
        for i in 0..1024 {
            file_contents.put_i32(i);
            data.put_i32(i);
        }

        let buf = data.freeze();

        writer.write_bytes(buf).await?;
        writer.close().await?;

        assert_eq!(client.get_file_info("/newfile").await?.length, 4096);

        let mut reader = client.read("/newfile").await?;
        let read_data = reader.read_bytes(reader.file_length()).await?;

        assert_bufs_equal(&file_contents, &read_data, None);

        let mut data = BytesMut::new();
        for i in 0..1024 {
            file_contents.put_i32(i);
            data.put_i32(i);
        }

        let buf = data.freeze();

        let mut writer = client.append("/newfile").await?;
        writer.write_bytes(buf).await?;
        writer.close().await?;

        let mut reader = client.read("/newfile").await?;
        let read_data = reader.read_bytes(reader.file_length()).await?;

        assert_bufs_equal(&file_contents, &read_data, None);

        let mut reader = client.read("/newfile").await?;
        let mut async_read_data = Vec::new();
        reader.read_to_end(&mut async_read_data).await?;

        assert_bufs_equal(
            &file_contents,
            &BytesMut::from(&async_read_data[..]),
            Some("async read".to_string()),
        );

        let mut reader = client.read("/newfile").await?;
        assert_eq!(reader.seek(SeekFrom::Start(4)).await?, 4);
        let mut async_seek_data = [0; 4];
        reader.read_exact(&mut async_seek_data).await?;
        assert_eq!(async_seek_data, 1i32.to_be_bytes());

        assert!(client.delete("/newfile", false).await.is_ok_and(|r| r));

        client.mkdirs("/testdir", 0o755, true).await?;
        assert!(client.read("/testdir").await.is_err());
        client.delete("/testdir", true).await?;

        Ok(())
    }

    async fn test_relative_paths(client: &Client, kerberos_enabled: bool) -> Result<()> {
        // If kerberos is enabled, the user will be hdfs, otherwise it will be the local
        // system user
        let user = if kerberos_enabled {
            "hdfs".to_string()
        } else {
            username().unwrap()
        };

        let write_options = WriteOptions::default().overwrite(true);
        let rel_path = "relative_dir/relative_file";

        let mut writer = client.create(rel_path, &write_options).await?;
        writer.close().await?;

        let statuses = client.list_status("/", true).await?;
        let status = statuses
            .iter()
            .find(|s| s.path.ends_with(&format!("/{rel_path}")))
            .expect("relative path file should exist");
        let expected_path = format!("/user/{}/{}", user, rel_path);
        assert_eq!(status.path, expected_path);

        let status = client.get_file_info(&expected_path).await?;
        assert_eq!(status.path, expected_path);

        client.delete("/user", true).await?;

        Ok(())
    }

    async fn test_recursive_listing(client: &Client) -> Result<()> {
        let write_options = WriteOptions::default();
        client.mkdirs("/dir/nested", 0o755, true).await?;
        client
            .create("/dir/file1", &write_options)
            .await?
            .close()
            .await?;
        client
            .create("/dir/nested/file2", &write_options)
            .await?
            .close()
            .await?;
        client
            .create("/dir/nested/file3", &write_options)
            .await?
            .close()
            .await?;

        let statuses = client.list_status("/dir", true).await?;
        assert_eq!(statuses.len(), 4);

        client.delete("/dir", true).await?;

        Ok(())
    }

    async fn test_glob(client: &Client) -> Result<()> {
        let write_options = WriteOptions::default();
        client.mkdirs("/dir/nested", 0o755, true).await?;
        client
            .create("/dir/file1", &write_options)
            .await?
            .close()
            .await?;
        client
            .create("/dir/nested/file2", &write_options)
            .await?
            .close()
            .await?;
        client
            .create("/dir/nested/file3", &write_options)
            .await?
            .close()
            .await?;

        let statuses = client.glob_status("/").await?;
        assert_eq!(statuses.len(), 1);

        let statuses = client.glob_status("/dir/*").await?;
        assert_eq!(statuses.len(), 2);

        let statuses = client.glob_status("/dir/nested/file*").await?;
        assert_eq!(statuses.len(), 2);

        let statuses = client.glob_status("/dir/file").await?;
        assert_eq!(statuses.len(), 0);

        let statuses = client.glob_status("/dir/file?").await?;
        assert_eq!(statuses.len(), 1);

        let statuses = client.glob_status("/dir/{nested/file*,file*}").await?;
        let paths: Vec<_> = statuses.iter().map(|s| s.path.as_str()).collect();
        assert_eq!(
            paths,
            ["/dir/file1", "/dir/nested/file2", "/dir/nested/file3"]
        );

        let statuses = client.glob_status("/*/nonexistent/*").await?;
        assert_eq!(statuses.len(), 0);

        let statuses = client.glob_status("/dir/nested/*/nested").await?;
        assert_eq!(statuses.len(), 0);

        let statuses = client.glob_status("/dir/*/file2/nested").await?;
        assert_eq!(statuses.len(), 0);

        client.delete("/dir", true).await?;

        Ok(())
    }

    async fn test_set_times(client: &Client) -> Result<()> {
        client
            .create("/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        let mtime = 1717641455;
        let atime = 1717641456;

        client.set_times("/test", mtime, atime).await?;

        let file_info = client.get_file_info("/test").await?;

        assert_eq!(file_info.modification_time, mtime);
        assert_eq!(file_info.access_time, atime);

        client.delete("/test", false).await?;

        Ok(())
    }

    async fn test_set_owner(client: &Client) -> Result<()> {
        client
            .create("/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        client
            .set_owner("/test", Some("testuser"), Some("testgroup"))
            .await?;
        let file_info = client.get_file_info("/test").await?;

        assert_eq!(file_info.owner, "testuser");
        assert_eq!(file_info.group, "testgroup");

        client.set_owner("/test", Some("testuser2"), None).await?;
        let file_info = client.get_file_info("/test").await?;

        assert_eq!(file_info.owner, "testuser2");
        assert_eq!(file_info.group, "testgroup");

        client.set_owner("/test", None, Some("testgroup2")).await?;
        let file_info = client.get_file_info("/test").await?;

        assert_eq!(file_info.owner, "testuser2");
        assert_eq!(file_info.group, "testgroup2");

        client.delete("/test", false).await?;

        Ok(())
    }

    async fn test_set_permission(client: &Client) -> Result<()> {
        client
            .create("/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        let file_info = client.get_file_info("/test").await?;
        assert_eq!(file_info.permission, 0o644);

        client.set_permission("/test", 0o600).await?;
        let file_info = client.get_file_info("/test").await?;
        assert_eq!(file_info.permission, 0o600);

        client.delete("/test", false).await?;

        Ok(())
    }

    async fn test_set_replication(client: &Client) -> Result<()> {
        client
            .create("/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        client.set_replication("/test", 1).await?;
        let file_info = client.get_file_info("/test").await?;
        assert_eq!(file_info.replication, Some(1));

        client.set_replication("/test", 2).await?;
        let file_info = client.get_file_info("/test").await?;
        assert_eq!(file_info.replication, Some(2));

        client.delete("/test", false).await?;

        Ok(())
    }

    async fn test_get_content_summary(client: &Client) -> Result<()> {
        let mut file1 = client.create("/test", WriteOptions::default()).await?;

        file1.write_bytes(vec![0, 1, 2, 3].into()).await?;
        file1.close().await?;

        let mut file2 = client.create("/test2", WriteOptions::default()).await?;

        file2.write_bytes(vec![0, 1, 2, 3, 4, 5].into()).await?;
        file2.close().await?;

        client.mkdirs("/testdir", 0o755, true).await?;

        let content_summary = client.get_content_summary("/").await?;
        assert_eq!(content_summary.file_count, 3,);
        assert_eq!(content_summary.directory_count, 2);
        // Test file plus the two we made above
        assert_eq!(content_summary.length, TEST_FILE_INTS as u64 * 4 + 4 + 6);

        client.delete("/test", false).await?;
        client.delete("/test2", false).await?;

        Ok(())
    }

    async fn test_acls(client: &Client) -> Result<()> {
        client
            .create("/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        let acl_status = client.get_acl_status("/test").await?;

        assert!(acl_status.entries.is_empty());
        assert!(!acl_status.sticky);

        let user_entry = AclEntry::new("user", "access", "r--", Some("testuser".to_string()));

        let group_entry = AclEntry::new("group", "access", "-w-", Some("testgroup".to_string()));

        client
            .modify_acl_entries("/test", vec![user_entry.clone()])
            .await?;

        let acl_status = client.get_acl_status("/test").await?;

        // Empty group permission added automatically
        assert_eq!(acl_status.entries.len(), 2, "{:?}", acl_status.entries);
        assert!(acl_status.entries.contains(&user_entry));

        client
            .modify_acl_entries("/test", vec![group_entry.clone()])
            .await?;

        let acl_status = client.get_acl_status("/test").await?;

        // Still contains the empty group
        assert_eq!(acl_status.entries.len(), 3, "{:?}", acl_status.entries);
        assert!(acl_status.entries.contains(&user_entry));
        assert!(acl_status.entries.contains(&group_entry));

        client
            .remove_acl_entries("/test", vec![group_entry.clone()])
            .await?;

        let acl_status = client.get_acl_status("/test").await?;

        assert_eq!(acl_status.entries.len(), 2, "{:?}", acl_status.entries);
        assert!(acl_status.entries.contains(&user_entry));
        assert!(!acl_status.entries.contains(&group_entry));

        client.remove_acl("/test").await?;

        let acl_status = client.get_acl_status("/test").await?;

        assert_eq!(acl_status.entries.len(), 0);

        client.delete("/test", false).await?;

        // Default acl
        client.mkdirs("/testdir", 0o755, true).await?;

        client
            .modify_acl_entries(
                "/testdir",
                vec![AclEntry {
                    r#type: hdfs_native::acl::AclEntryType::User,
                    scope: hdfs_native::acl::AclEntryScope::Default,
                    permissions: hdfs_native::acl::FsAction::Read,
                    name: Some("testuser".to_string()),
                }],
            )
            .await?;

        let acl_status = client.get_acl_status("/testdir").await?;

        // All defaults get added automatically based on permissions
        assert_eq!(acl_status.entries.len(), 5, "{:?}", acl_status.entries);

        client
            .create("/testdir/test", WriteOptions::default())
            .await?
            .close()
            .await?;

        let acl_status = client.get_acl_status("/testdir/test").await?;

        // Default user acl added above plus the empty group permission
        assert_eq!(acl_status.entries.len(), 2, "{:?}", acl_status.entries);

        client.remove_default_acl("/testdir").await?;

        client.delete("/testdir", true).await?;

        Ok(())
    }

    async fn test_permission_checks(client: &Client, token_auth: bool) -> Result<()> {
        client.mkdirs("/perm", 0o755, false).await?;
        client
            .create("/perm/file", WriteOptions::default().permission(0o644))
            .await?
            .close()
            .await?;

        client
            .check_access("/perm/file", FsAction::ReadWrite)
            .await?;
        assert!(matches!(
            client.check_access("/perm/missing", FsAction::Read).await,
            Err(HdfsError::FileNotFound(_))
        ));

        // The test user is the superuser and is never denied, so a denial is checked as
        // another user:
        // - Simple authentication: the client names the user.
        // - Kerberos: the client impersonates the user.
        // - Delegation token: skipped, since a token only authenticates the user it was
        //   issued to.
        if !token_auth {
            let other = ClientBuilder::new()
                .with_user("check-access-user")
                .build()?;

            // No write access to the directory
            assert_denied(other.mkdirs("/perm/dir", 0o755, false).await);
            assert_denied(other.create("/perm/new", WriteOptions::default()).await);
            assert_denied(other.rename("/perm/file", "/perm/moved", false).await);
            assert_denied(other.delete("/perm/file", false).await);
            assert_denied(other.check_access("/perm", FsAction::Write).await);

            // No write access to the file
            assert_denied(other.append("/perm/file").await);
            assert_denied(other.check_access("/perm/file", FsAction::Write).await);

            // Read access to the file
            other.read("/perm/file").await?;
            other.check_access("/perm/file", FsAction::Read).await?;

            // Granting write access allows what was denied
            client.set_permission("/perm", 0o777).await?;
            client.set_permission("/perm/file", 0o666).await?;

            other.append("/perm/file").await?.close().await?;
            other.check_access("/perm/file", FsAction::Write).await?;

            other.mkdirs("/perm/dir", 0o755, false).await?;
            other
                .create("/perm/new", WriteOptions::default())
                .await?
                .close()
                .await?;
            other.rename("/perm/file", "/perm/moved", false).await?;
            assert!(other.delete("/perm/moved", false).await?);
            other.check_access("/perm", FsAction::Write).await?;

            // Only the owner can change permissions, even with full access to the directory
            assert_denied(other.set_permission("/perm", 0o700).await);
        }

        client.delete("/perm", true).await?;

        Ok(())
    }

    #[track_caller]
    fn assert_denied<T>(result: Result<T>) {
        match result {
            Err(HdfsError::PermissionDenied(_)) => {}
            Err(e) => panic!("expected PermissionDenied, got {e:?}"),
            Ok(_) => panic!("expected PermissionDenied, got Ok"),
        }
    }

    async fn test_observer_read(client: &Client) -> Result<()> {
        *PROXY_CALLS.lock().unwrap() = Some(Vec::new());

        client.mkdirs("/test", 0o755, true).await?;
        client.get_file_info("/test").await?;

        let calls = PROXY_CALLS.lock().unwrap().take().unwrap();

        assert!(
            calls
                .into_iter()
                .any(|(name, observer)| name == "getFileInfo" && observer)
        );

        client.delete("/test", true).await?;

        Ok(())
    }
}
