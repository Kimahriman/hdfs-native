package main;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.server.MiniYARNCluster;

/**
 * Runs a MiniYARNCluster for the Rust integration tests.
 *
 * <p>Flags:
 * <ul>
 *   <li>{@code recovery}: keep ResourceManager state on disk, so a restart keeps applications.
 *   <li>{@code ha}: two ResourceManagers, rm0 (active) and rm1, sharing the recovery state.
 * </ul>
 *
 * <p>Tests ask for a ResourceManager restart or failover by creating a trigger file in the work
 * directory, then wait for the matching done file.
 */
public final class Main {
    private static final String RESTART_TRIGGER = "restart-rm";
    private static final String RESTART_DONE = "rm-restarted";
    private static final String FAILOVER_TRIGGER = "failover-rm";
    private static final String FAILOVER_DONE = "rm-failed-over";
    // Written with the reason when a restart or failover fails, so the test fails at once
    private static final String CHANGE_FAILED = "rm-change-failed";

    public static void main(String[] args) throws Exception {
        String workDir = System.getenv("YARN_NATIVE_TEST_DIR");
        if (workDir == null || workDir.isEmpty()) {
            throw new IllegalStateException("YARN_NATIVE_TEST_DIR must be set");
        }
        System.setProperty("test.build.data", workDir);

        Set<String> flags = new HashSet<>(Arrays.asList(args));
        boolean ha = flags.contains("ha");
        boolean recovery = ha || flags.contains("recovery");

        YarnConfiguration conf = new YarnConfiguration();
        conf.setBoolean(YarnConfiguration.YARN_MINICLUSTER_FIXED_PORTS, false);

        MiniKdc kdc = flags.contains("kerberos")
            ? new MiniKdc(MiniKdc.createConf(), new File(workDir, "kdc")) : null;
        if (kdc != null) {
            kdc.setTransport("UDP");
            kdc.start();
            File keytab = new File(workDir, "yarn.keytab");
            kdc.createPrincipal(keytab, "yarn/localhost", "HTTP/localhost");
            String principal = "yarn/localhost@" + kdc.getRealm();
            Files.copy(kdc.getKrb5conf().toPath(), new File(workDir, "krb5.conf").toPath());
            Files.write(new File(workDir, "principal").toPath(),
                principal.getBytes(StandardCharsets.UTF_8));
            conf.set("hadoop.security.authentication", "kerberos");
            conf.set(YarnConfiguration.RM_ADDRESS, "127.0.0.1:0");
            conf.set(YarnConfiguration.RM_PRINCIPAL, principal);
            conf.set(YarnConfiguration.RM_KEYTAB, keytab.getAbsolutePath());
            conf.set(YarnConfiguration.NM_PRINCIPAL, principal);
            conf.set(YarnConfiguration.NM_KEYTAB, keytab.getAbsolutePath());
            UserGroupInformation.setConfiguration(conf);
            // The mini-cluster's server threads inherit the JVM login user.
            UserGroupInformation.loginUserFromKeytab(principal, keytab.getAbsolutePath());
        }

        if (recovery) {
            // Keep application state on disk so a restarted or newly active ResourceManager
            // recovers it, and keep containers running across the change
            File stateStore = new File(workDir, "rm-state-store").getAbsoluteFile();
            conf.setBoolean(YarnConfiguration.RECOVERY_ENABLED, true);
            conf.setBoolean(YarnConfiguration.RM_WORK_PRESERVING_RECOVERY_ENABLED, true);
            conf.set(YarnConfiguration.RM_STORE,
                "org.apache.hadoop.yarn.server.resourcemanager.recovery.FileSystemRMStateStore");
            conf.set(YarnConfiguration.FS_RM_STATE_STORE_URI, stateStore.toURI().toString());
            // Reconnect quickly once the ResourceManager is back, instead of after the default
            // 30 second retry interval
            conf.setLong(YarnConfiguration.RESOURCEMANAGER_CONNECT_RETRY_INTERVAL_MS, 500);
            conf.setLong(YarnConfiguration.NM_RESOURCEMANAGER_CONNECT_RETRY_INTERVAL_MS, 500);
            // By default the NodeManager calls the ResourceManager in-process, so it would keep
            // talking to the stopped instance. Over RPC it reconnects, which needs fixed ports.
            conf.setBoolean(YarnConfiguration.YARN_MINICLUSTER_USE_RPC, true);
            conf.setBoolean(YarnConfiguration.YARN_MINICLUSTER_FIXED_PORTS, true);
        }

        String[] portKeys = {
            YarnConfiguration.RM_ADDRESS,
            YarnConfiguration.RM_SCHEDULER_ADDRESS,
            YarnConfiguration.RM_RESOURCE_TRACKER_ADDRESS,
            YarnConfiguration.RM_ADMIN_ADDRESS,
            YarnConfiguration.RM_WEBAPP_ADDRESS,
            YarnConfiguration.RM_WEBAPP_HTTPS_ADDRESS,
        };
        if (ha) {
            // Without ZooKeeper there is no automatic failover, so the active ResourceManager is
            // switched through the admin service
            conf.setBoolean(YarnConfiguration.AUTO_FAILOVER_ENABLED, false);
            conf.set(YarnConfiguration.RM_HA_IDS, "rm0,rm1");
            for (int i = 0; i < 2; i++) {
                for (String key : portKeys) {
                    conf.set(key + ".rm" + i, "localhost:" + freePort());
                }
            }
        } else if (recovery) {
            for (String key : portKeys) {
                conf.set(key, "localhost:" + freePort());
            }
        }

        MiniYARNCluster cluster = new MiniYARNCluster("yarn-native", ha ? 2 : 1, 1, 1, 1);
        AtomicBoolean stopped = new AtomicBoolean(false);
        Runnable stopCluster = () -> {
            if (stopped.compareAndSet(false, true)) {
                try {
                    cluster.stop();
                } finally {
                    if (kdc != null) {
                        kdc.stop();
                    }
                }
            }
        };
        Runtime.getRuntime().addShutdownHook(new Thread(stopCluster, "miniyarn-shutdown"));

        try {
            cluster.init(conf);
            cluster.start();
            if (ha && cluster.getActiveRMIndex() == -1) {
                transitionToActive(cluster, 0);
            }
            if (!cluster.waitForNodeManagersToConnect(60_000)) {
                throw new IllegalStateException(
                    "NodeManager did not register with the ResourceManager");
            }

            List<String> addresses = new ArrayList<>();
            if (ha) {
                for (int i = 0; i < 2; i++) {
                    addresses.add(conf.get(YarnConfiguration.RM_ADDRESS + ".rm" + i));
                }
            } else {
                addresses.add(cluster.getResourceManager(0).getConfig()
                    .get(YarnConfiguration.RM_ADDRESS));
            }
            for (String address : addresses) {
                if (address == null || address.isEmpty()) {
                    throw new IllegalStateException(
                        "MiniYARNCluster did not publish the RM address");
                }
            }

            if (recovery) {
                Thread watcher = new Thread(
                    () -> watchForTriggers(cluster, new File(workDir)), "miniyarn-triggers");
                watcher.setDaemon(true);
                watcher.start();
            }

            System.out.println("READY\t" + String.join(",", addresses));
            System.out.flush();
            // SIGTERM triggers the JVM shutdown hook above, which stops the cluster.
            new CountDownLatch(1).await();
        } finally {
            stopCluster.run();
        }
    }

    private static void watchForTriggers(MiniYARNCluster cluster, File workDir) {
        File restartTrigger = new File(workDir, RESTART_TRIGGER);
        File failoverTrigger = new File(workDir, FAILOVER_TRIGGER);
        while (true) {
            try {
                if (failoverTrigger.delete()) {
                    int active = cluster.getActiveRMIndex();
                    int standby = active == 0 ? 1 : 0;
                    StateChangeRequestInfo request =
                        new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER_FORCED);
                    cluster.getResourceManager(active).getRMContext().getRMAdminService()
                        .transitionToStandby(request);
                    transitionToActive(cluster, standby);
                    if (!cluster.waitForNodeManagersToConnect(60_000)) {
                        throw new IllegalStateException(
                            "NodeManager did not register with the new active ResourceManager");
                    }
                    new File(workDir, FAILOVER_DONE).createNewFile();
                }
                if (restartTrigger.delete()) {
                    int active = Math.max(cluster.getActiveRMIndex(), 0);
                    cluster.restartResourceManager(active);
                    if (cluster.getNumOfResourceManager() > 1 && cluster.getActiveRMIndex() == -1) {
                        transitionToActive(cluster, active);
                    }
                    if (!cluster.waitForNodeManagersToConnect(60_000)) {
                        throw new IllegalStateException("NodeManager did not re-register");
                    }
                    new File(workDir, RESTART_DONE).createNewFile();
                }
                Thread.sleep(100);
            } catch (Exception e) {
                e.printStackTrace(System.err);
                // Report the failure to the test, and keep watching for later changes
                try {
                    java.nio.file.Files.writeString(
                        new File(workDir, CHANGE_FAILED).toPath(), String.valueOf(e));
                } catch (IOException writeError) {
                    writeError.printStackTrace(System.err);
                }
            }
        }
    }

    private static void transitionToActive(MiniYARNCluster cluster, int index) throws IOException {
        cluster.getResourceManager(index).getRMContext().getRMAdminService().transitionToActive(
            new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER_FORCED));
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }
}
