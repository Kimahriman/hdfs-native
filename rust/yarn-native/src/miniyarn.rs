use std::time::Instant;
use std::{
    collections::HashMap,
    io::{BufRead, BufReader},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::mpsc::{self, RecvTimeoutError},
    thread,
    time::Duration,
};

use crate::config::{RM_ADDRESS, RM_HA_ENABLED, RM_HA_IDS};
use crate::{Result, YarnError};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(300);
const RESOURCE_MANAGER_CHANGE_TIMEOUT: Duration = Duration::from_secs(120);
const TRIGGER_POLL_INTERVAL: Duration = Duration::from_millis(100);
const RESTART_TRIGGER: &str = "restart-rm";
const RESTART_DONE: &str = "rm-restarted";
const FAILOVER_TRIGGER: &str = "failover-rm";
const FAILOVER_DONE: &str = "rm-failed-over";
const CHANGE_FAILED: &str = "rm-change-failed";
/// Cluster startups run one at a time in a process, so parallel tests don't race for ports
static CLUSTER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Optional MiniYARNCluster setups, for testing how clients handle ResourceManager changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum YarnFeatures {
    /// ResourceManager recovery with a state store on disk, so
    /// [`MiniYarn::restart_resource_manager`] keeps running applications.
    Recovery,
    /// Two ResourceManagers, `rm0` (active) and `rm1`, sharing a recovery state store, so
    /// [`MiniYarn::fail_over_resource_manager`] keeps running applications. Implies
    /// [`YarnFeatures::Recovery`].
    HA,
    /// Kerberos authentication with a local KDC and a single ResourceManager.
    Kerberos,
}

impl YarnFeatures {
    fn as_arg(&self) -> &'static str {
        match self {
            Self::Recovery => "recovery",
            Self::HA => "ha",
            Self::Kerberos => "kerberos",
        }
    }
}
#[cfg(unix)]
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(unix)]
const PROCESS_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// A local YARN cluster managed by the Java `MiniYARNCluster` test harness.
pub struct MiniYarn {
    resource_manager_addresses: Vec<String>,
    features: Vec<YarnFeatures>,
    process: Child,
    stdout_thread: Option<thread::JoinHandle<()>>,
    work_dir: tempfile::TempDir,
}

impl MiniYarn {
    /// Start one ResourceManager and one NodeManager on ephemeral ports.
    ///
    /// Set `YARN_NATIVE_MAVEN_REPOSITORY` to override Maven's local artifact cache.
    pub fn new() -> Result<Self> {
        Self::with_features(&[])
    }

    /// Start a cluster with the given features, such as two ResourceManagers for HA.
    pub fn with_features(features: &[YarnFeatures]) -> Result<Self> {
        let _cluster_lock = CLUSTER_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mvn = which::which("mvn").map_err(|error| {
            YarnError::OperationFailed(format!("failed to find mvn executable: {error}"))
        })?;
        let work_dir = tempfile::tempdir()?;
        let mut command = Command::new(mvn);
        command
            .args([
                "-f",
                concat!(env!("OUT_DIR"), "/miniyarn"),
                "--quiet",
                "--errors",
            ])
            .env("YARN_NATIVE_TEST_DIR", work_dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());

        if let Some(repository) = std::env::var_os("YARN_NATIVE_MAVEN_REPOSITORY") {
            let repository = PathBuf::from(repository);
            command.arg(format!("-Dmaven.repo.local={}", repository.display()));
        }
        command.args(["compile", "org.codehaus.mojo:exec-maven-plugin:3.6.4:exec"]);
        let feature_args: Vec<&str> = features.iter().map(YarnFeatures::as_arg).collect();
        command.arg(format!(
            "-Dexec.args=-cp %classpath main.Main {}",
            feature_args.join(" ")
        ));

        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }

        let mut process = command.spawn()?;
        let Some(stdout) = process.stdout.take() else {
            terminate_process_tree(&mut process);
            let _ = process.wait();
            return Err(YarnError::OperationFailed(
                "MiniYARNCluster process did not expose stdout".to_owned(),
            ));
        };

        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        let stdout_thread = thread::spawn(move || {
            let mut ready_sender = Some(ready_sender);
            for line in BufReader::new(stdout).lines() {
                match line {
                    Ok(line) => {
                        if let Some(address) = line.strip_prefix("READY\t")
                            && let Some(sender) = ready_sender.take()
                        {
                            let _ = sender.send(Ok(address.trim().to_owned()));
                        } else if !line.is_empty() {
                            eprintln!("[miniyarn] {line}");
                        }
                    }
                    Err(error) => {
                        if let Some(sender) = ready_sender.take() {
                            let _ = sender.send(Err(format!(
                                "failed to read MiniYARNCluster output: {error}"
                            )));
                        }
                        break;
                    }
                }
            }

            if let Some(sender) = ready_sender {
                let _ = sender.send(Err(
                    "MiniYARNCluster exited before announcing its ResourceManager address"
                        .to_owned(),
                ));
            }
        });

        let resource_manager_addresses = match ready_receiver.recv_timeout(STARTUP_TIMEOUT) {
            Ok(Ok(addresses)) if !addresses.split(',').any(str::is_empty) => {
                addresses.split(',').map(str::to_owned).collect::<Vec<_>>()
            }
            Ok(Ok(_)) => {
                terminate_process_tree(&mut process);
                let _ = process.wait();
                let _ = stdout_thread.join();
                return Err(YarnError::OperationFailed(
                    "MiniYARNCluster announced an empty ResourceManager address".to_owned(),
                ));
            }
            Ok(Err(error)) => {
                terminate_process_tree(&mut process);
                let _ = process.wait();
                let _ = stdout_thread.join();
                return Err(YarnError::OperationFailed(error));
            }
            Err(RecvTimeoutError::Timeout) => {
                terminate_process_tree(&mut process);
                let _ = process.wait();
                let _ = stdout_thread.join();
                return Err(YarnError::OperationFailed(format!(
                    "timed out starting MiniYARNCluster after {} seconds",
                    STARTUP_TIMEOUT.as_secs()
                )));
            }
            Err(RecvTimeoutError::Disconnected) => {
                terminate_process_tree(&mut process);
                let _ = process.wait();
                let _ = stdout_thread.join();
                return Err(YarnError::OperationFailed(
                    "MiniYARNCluster startup monitor disconnected".to_owned(),
                ));
            }
        };

        Ok(Self {
            resource_manager_addresses,
            features: features.to_vec(),
            process,
            stdout_thread: Some(stdout_thread),
            work_dir,
        })
    }

    /// Return the RPC address of the first ResourceManager, which starts out active.
    pub fn resource_manager_address(&self) -> &str {
        &self.resource_manager_addresses[0]
    }

    /// Return the RPC addresses of all ResourceManagers, `rm0` first.
    pub fn resource_manager_addresses(&self) -> &[String] {
        &self.resource_manager_addresses
    }

    /// Test Kerberos configuration, principal, and keytab for a secured cluster.
    pub fn kerberos_test_directory(&self) -> Option<&std::path::Path> {
        self.features
            .contains(&YarnFeatures::Kerberos)
            .then(|| self.work_dir.path())
    }

    /// Client settings that reach this cluster's ResourceManagers, with HA settings when the
    /// cluster has more than one.
    pub fn client_config(&self) -> HashMap<String, String> {
        if self.resource_manager_addresses.len() == 1 {
            return HashMap::from([(
                RM_ADDRESS.to_owned(),
                self.resource_manager_addresses[0].clone(),
            )]);
        }

        let ids: Vec<String> = (0..self.resource_manager_addresses.len())
            .map(|index| format!("rm{index}"))
            .collect();
        let mut config = HashMap::from([
            (RM_HA_ENABLED.to_owned(), "true".to_owned()),
            (RM_HA_IDS.to_owned(), ids.join(",")),
        ]);
        for (id, address) in ids.iter().zip(&self.resource_manager_addresses) {
            config.insert(format!("{RM_ADDRESS}.{id}"), address.clone());
        }
        config
    }

    /// Restart the active ResourceManager and wait until the NodeManager has registered with
    /// it again. Needs [`YarnFeatures::Recovery`] or [`YarnFeatures::HA`].
    pub async fn restart_resource_manager(&mut self) -> Result<()> {
        if !self.has_recovery() {
            return Err(YarnError::InvalidArgument(
                "restarting the ResourceManager needs YarnFeatures::Recovery".to_owned(),
            ));
        }
        self.trigger(RESTART_TRIGGER, RESTART_DONE).await
    }

    /// Make the standby ResourceManager active, and wait until the NodeManager has registered
    /// with it. Needs [`YarnFeatures::HA`].
    pub async fn fail_over_resource_manager(&mut self) -> Result<()> {
        if !self.features.contains(&YarnFeatures::HA) {
            return Err(YarnError::InvalidArgument(
                "failing over the ResourceManager needs YarnFeatures::HA".to_owned(),
            ));
        }
        self.trigger(FAILOVER_TRIGGER, FAILOVER_DONE).await
    }

    fn has_recovery(&self) -> bool {
        self.features
            .iter()
            .any(|feature| matches!(feature, YarnFeatures::Recovery | YarnFeatures::HA))
    }

    /// Asks the cluster to make a change, and waits for it. Waits without blocking the runtime,
    /// and fails as soon as the cluster reports a failure or exits.
    async fn trigger(&mut self, trigger: &str, done: &str) -> Result<()> {
        let work_dir: PathBuf = self.work_dir.path().to_path_buf();
        let done_path = work_dir.join(done);
        let failed_path = work_dir.join(CHANGE_FAILED);
        let _ = std::fs::remove_file(&done_path);
        let _ = std::fs::remove_file(&failed_path);
        std::fs::File::create(work_dir.join(trigger))?;

        let start = Instant::now();
        while !done_path.exists() {
            if let Ok(reason) = std::fs::read_to_string(&failed_path) {
                let _ = std::fs::remove_file(&failed_path);
                return Err(YarnError::OperationFailed(format!(
                    "MiniYARNCluster failed to handle {trigger}: {reason}"
                )));
            }
            if let Some(status) = self.process.try_wait()? {
                return Err(YarnError::OperationFailed(format!(
                    "MiniYARNCluster exited with {status} while handling {trigger}"
                )));
            }
            if start.elapsed() >= RESOURCE_MANAGER_CHANGE_TIMEOUT {
                return Err(YarnError::OperationFailed(format!(
                    "timed out waiting for MiniYARNCluster to handle {trigger}"
                )));
            }
            tokio::time::sleep(TRIGGER_POLL_INTERVAL).await;
        }
        std::fs::remove_file(&done_path)?;
        Ok(())
    }
}

impl Drop for MiniYarn {
    fn drop(&mut self) {
        terminate_process_tree(&mut self.process);
        let _ = self.process.wait();

        if let Some(stdout_thread) = self.stdout_thread.take() {
            let _ = stdout_thread.join();
        }
    }
}

#[cfg(unix)]
fn wait_for_process_group_exit(
    child: &mut Child,
    process_group: libc::pid_t,
    timeout: Duration,
) -> bool {
    let start = Instant::now();
    loop {
        if let Err(error) = child.try_wait() {
            eprintln!("Failed to check MiniYARN process status: {error}");
        }

        // Maven exits before its Java child has finished running shutdown hooks,
        // so check the whole process group instead of only the Maven process.
        if !process_group_exists(process_group) {
            return true;
        }

        if start.elapsed() >= timeout {
            return false;
        }
        thread::sleep(PROCESS_POLL_INTERVAL);
    }
}

#[cfg(unix)]
fn terminate_process_tree(child: &mut Child) {
    let process_group = child.id() as libc::pid_t;
    signal_process_group(process_group, libc::SIGTERM);
    if !wait_for_process_group_exit(child, process_group, SHUTDOWN_TIMEOUT) {
        signal_process_group(process_group, libc::SIGKILL);
    }
}

#[cfg(unix)]
fn process_group_exists(process_group: libc::pid_t) -> bool {
    if unsafe { libc::kill(-process_group, 0) } == 0 {
        return true;
    }

    match std::io::Error::last_os_error().raw_os_error() {
        Some(libc::ESRCH) => false,
        Some(libc::EPERM) => true,
        _ => true,
    }
}

#[cfg(unix)]
fn signal_process_group(process_group: libc::pid_t, signal: libc::c_int) {
    // SAFETY: process_group is the process group ID assigned to the Maven
    // child in new; a negative PID targets only that group.
    if unsafe { libc::kill(-process_group, signal) } == -1 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            eprintln!("Failed to signal MiniYARNCluster process group: {error}");
        }
    }
}

#[cfg(windows)]
fn terminate_process_tree(child: &mut Child) {
    let pid = child.id().to_string();
    let result = Command::new("taskkill")
        .arg("/PID")
        .arg(pid)
        .arg("/T")
        .arg("/F")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();

    if !matches!(result, Ok(status) if status.success()) {
        let _ = child.kill();
    }
}

#[cfg(not(any(unix, windows)))]
fn terminate_process_tree(child: &mut Child) {
    let _ = child.kill();
}
