#[cfg(feature = "integration-test")]
mod common;

#[cfg(feature = "integration-test")]
mod test {
    use hdfs_native::{
        Client, ClientBuilder, Result, WriteOptions,
        minidfs::{DfsFeatures, MiniDfs},
    };
    use serial_test::serial;
    use std::collections::HashSet;

    async fn touch(client: &Client, path: &str) {
        client
            .create(path, WriteOptions::default())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn test_viewfs() {
        let features = HashSet::from([DfsFeatures::ViewFS]);
        let _ = env_logger::builder().is_test(true).try_init();

        // VIEWFS feature creates one mount with a fallback
        // /mount1 resolves to hdfs://ns0/nested
        // fallback resolves to hdfs://ns1/nested
        let _dfs = MiniDfs::with_features(&features);
        let config = [
            (
                "fs.viewfs.mounttable.minidfs-viewfs.link./virtual/sub/mount",
                "hdfs://ns0/nested",
            ),
            (
                "fs.viewfs.mounttable.minidfs-viewfs.link./virtual/sub/file",
                "hdfs://ns1/nested/root/file2",
            ),
            ("fs.viewfs.mounttable.minidfs-viewfs.homedir", "/"),
        ];
        let viewfs = ClientBuilder::new().with_config(config).build().unwrap();
        let hdfs1 = ClientBuilder::new().with_url("hdfs://ns0").build().unwrap();
        let hdfs2 = ClientBuilder::new().with_url("hdfs://ns1").build().unwrap();

        touch(&viewfs, "/mount1/file1").await;
        touch(&viewfs, "/root/file2").await;

        test_file_info(&viewfs, &hdfs1, &hdfs2).await.unwrap();
        test_listing(&viewfs).await.unwrap();
        touch(&hdfs2, "/nested/mount1").await;
        touch(&hdfs2, "/nested/virtual").await;
        test_listing(&viewfs).await.unwrap();
        let relative_viewfs = ClientBuilder::new()
            .with_config(config)
            .with_user("virtual")
            .build()
            .unwrap();
        assert_listing(
            &relative_viewfs,
            "sub/",
            true,
            &[
                ("sub/file", false),
                ("sub/mount", true),
                ("sub/mount/file1", false),
            ],
        )
        .await
        .unwrap();
        test_rename(&viewfs, &hdfs1, &hdfs2).await.unwrap();
    }

    async fn test_file_info(viewfs: &Client, hdfs1: &Client, hdfs2: &Client) -> Result<()> {
        assert_eq!(
            viewfs.get_file_info("/mount1/file1").await?.path,
            "/mount1/file1"
        );
        assert_eq!(
            viewfs.get_file_info("/root/file2").await?.path,
            "/root/file2"
        );
        assert_eq!(
            hdfs1.get_file_info("/nested/file1").await?.path,
            "/nested/file1"
        );
        assert_eq!(
            hdfs2.get_file_info("/nested/root/file2").await?.path,
            "/nested/root/file2"
        );

        Ok(())
    }

    async fn test_listing(viewfs: &Client) -> Result<()> {
        assert_listing(
            viewfs,
            "/",
            false,
            &[("/mount1", true), ("/root", true), ("/virtual", true)],
        )
        .await?;
        assert_listing(
            viewfs,
            "/",
            true,
            &[
                ("/mount1", true),
                ("/mount1/file1", false),
                ("/root", true),
                ("/root/file2", false),
                ("/virtual", true),
                ("/virtual/sub", true),
                ("/virtual/sub/file", false),
                ("/virtual/sub/mount", true),
                ("/virtual/sub/mount/file1", false),
            ],
        )
        .await?;
        assert_listing(viewfs, "/mount1", true, &[("/mount1/file1", false)]).await?;
        assert!(matches!(
            viewfs.list_status("/missing", false).await,
            Err(hdfs_native::HdfsError::FileNotFound(_))
        ));
        Ok(())
    }

    async fn assert_listing(
        viewfs: &Client,
        path: &str,
        recursive: bool,
        expected: &[(&str, bool)],
    ) -> Result<()> {
        let statuses = viewfs.list_status(path, recursive).await?;
        let mut entries: Vec<_> = statuses
            .iter()
            .map(|status| (status.path.as_str(), status.isdir))
            .collect();
        entries.sort_unstable();
        assert_eq!(entries, expected);
        Ok(())
    }

    async fn test_rename(viewfs: &Client, hdfs1: &Client, hdfs2: &Client) -> Result<()> {
        viewfs
            .rename("/mount1/file1", "/mount1/file3", false)
            .await
            .unwrap();
        assert!(hdfs1.get_file_info("/nested/file3").await.is_ok());
        assert!(hdfs1.get_file_info("/nested/file1").await.is_err());
        viewfs
            .rename("/mount1/file3", "/mount1/file1", false)
            .await
            .unwrap();

        viewfs
            .rename("/root/file2", "/root/file4", false)
            .await
            .unwrap();
        assert!(hdfs2.get_file_info("/nested/root/file4").await.is_ok());
        assert!(hdfs2.get_file_info("/nested/root/file2").await.is_err());
        viewfs
            .rename("/root/file4", "/root/file3", false)
            .await
            .unwrap();

        assert!(
            viewfs
                .rename("/mount1/file1", "/root/file1", false)
                .await
                .is_err()
        );

        Ok(())
    }
}
