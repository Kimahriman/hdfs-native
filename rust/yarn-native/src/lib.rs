//! Native Apache Hadoop YARN client implementation in Rust.
//!
//! [`YarnClient`] talks to the ResourceManager to submit, monitor and kill applications. It
//! fails over between ResourceManagers in an HA cluster, and returns [`YarnError`] variants for
//! the errors callers commonly recover from.
//!
//! # Usage
//!
//! Create a client to the ResourceManager in the default configs
//! ```rust,no_run
//! use yarn_native::YarnClientBuilder;
//! # async fn example() {
//! let client = YarnClientBuilder::new().build().await.unwrap();
//! # }
//! ```
//!
//! Create a client for ResourceManager HA
//! ```rust,no_run
//! use yarn_native::YarnClientBuilder;
//! # async fn example() {
//! let client = YarnClientBuilder::new()
//!     .with_config(vec![
//!         ("yarn.resourcemanager.ha.enabled", "true"),
//!         ("yarn.resourcemanager.ha.rm-ids", "rm1,rm2"),
//!         ("yarn.resourcemanager.hostname.rm1", "rm-1"),
//!         ("yarn.resourcemanager.hostname.rm2", "rm-2"),
//!     ])
//!     .build()
//!     .await
//!     .unwrap();
//! # }
//! ```
//!
//! The [`sync`] module provides a blocking client for callers that do not use Tokio directly.
//! ```rust,no_run
//! use yarn_native::sync::YarnClientBuilder;
//!
//! let client = YarnClientBuilder::new().build()?;
//! let metrics = client.get_cluster_metrics()?;
//! # Ok::<(), yarn_native::YarnError>(())
//! ```
pub mod client;
pub(crate) mod config;
pub(crate) mod error;
pub mod ids;
#[cfg(feature = "integration-test")]
pub mod miniyarn;
pub(crate) mod proto;
pub(crate) mod proxy;
pub mod records;
pub(crate) mod resourcemanager;
pub mod sync;

pub use client::{ApplicationFilter, IORuntime, NewApplication, YarnClient, YarnClientBuilder};
pub use error::{Result, YarnError};
pub use hadoop_native::security::user::{Credentials, SerializedFormat, Token};
