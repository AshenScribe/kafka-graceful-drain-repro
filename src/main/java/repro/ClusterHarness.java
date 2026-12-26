package repro;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public final class ClusterHarness {

    public static final String BOOTSTRAP = "localhost:19092,localhost:29092,localhost:39092";

    private ClusterHarness() {}

    public static Admin createAdmin() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        return Admin.create(props);
    }

    public static Admin createNoRetryAdmin() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        props.put(AdminClientConfig.RETRIES_CONFIG, 0);
        return Admin.create(props);
    }

    public static void waitForBrokers(Admin admin, int expectedCount, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                int count = admin.describeCluster().nodes().get(3, TimeUnit.SECONDS).size();
                if (count >= expectedCount) {
                    System.out.printf("[Cluster] %d/%d brokers ready.%n", count, expectedCount);
                    return;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(1_000);
        }
        throw new IllegalStateException("Timed out waiting for " + expectedCount + " brokers");
    }

    public static void ensureTopic(Admin admin, String topic, int partitions, short replicationFactor) throws Exception {
        deleteIfExists(admin, topic);
        NewTopic newTopic = new NewTopic(topic, partitions, replicationFactor)
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2"));
        createTopic(admin, newTopic);
    }

    public static void ensureRackPinnedTopic(Admin admin, String topic) throws Exception {
        deleteIfExists(admin, topic);
        NewTopic newTopic = new NewTopic(topic, Map.of(0, List.of(1, 2, 3)))
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2"));
        createTopic(admin, newTopic);
    }

    private static void deleteIfExists(Admin admin, String topic) throws Exception {
        try {
            if (admin.listTopics().names().get(5, TimeUnit.SECONDS).contains(topic)) {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
                Thread.sleep(1_000);
            }
        } catch (Exception ignored) {
        }
    }

    private static void createTopic(Admin admin, NewTopic newTopic) throws Exception {
        for (int attempt = 0; attempt < 10; attempt++) {
            try {
                admin.createTopics(List.of(newTopic)).all().get(10, TimeUnit.SECONDS);
                Thread.sleep(1_500);
                return;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    Thread.sleep(1_000);
                    continue;
                }
                throw e;
            }
        }
    }

    public static void controlledShutdownKafka2() throws Exception {
        System.out.println("[Docker] Sending SIGTERM to kafka-2 (`docker compose stop -t 30 kafka-2`)...");
        long start = System.currentTimeMillis();
        Process p = new ProcessBuilder("docker", "compose", "stop", "-t", "30", "kafka-2")
                .redirectErrorStream(true)
                .start();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                System.out.println("  " + line);
            }
        }
        int exit = p.waitFor();
        System.out.printf("[Docker] kafka-2 stopped (exit=%d) in %d ms.%n", exit, System.currentTimeMillis() - start);
    }
}