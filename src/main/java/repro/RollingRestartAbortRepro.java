package repro;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class RollingRestartAbortRepro {

    private static final String TOPIC = "drain-repro-produce";

    public static void main(String[] args) throws Exception {
        int retries = args.length > 0 ? Integer.parseInt(args[0]) : 0;
        System.out.printf("=== Scenario 1: Controlled Shutdown In-Flight Request Abort Repro (retries=%d) ===%n", retries);

        try (Admin admin = ClusterHarness.createAdmin()) {
            ClusterHarness.waitForBrokers(admin, 3, Duration.ofSeconds(60));
            ClusterHarness.ensureTopic(admin, TOPIC, 6, (short) 3);
        }

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ClusterHarness.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65_536);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 64 * 1024 * 1024L);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        props.put(ProducerConfig.RETRIES_CONFIG, retries);
        if (retries == 0) {
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        }

        AtomicLong sent = new AtomicLong();
        AtomicLong succeeded = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        Map<String, AtomicLong> failureByException = new ConcurrentHashMap<>();
        List<Long> latenciesMs = Collections.synchronizedList(new ArrayList<>());

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong adminCalls = new AtomicLong();
        AtomicLong adminErrors = new AtomicLong();

        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, ClusterHarness.BOOTSTRAP);
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000);
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2_000);
        adminProps.put(AdminClientConfig.RETRIES_CONFIG, 0);

        int adminThreads = 8;
        ExecutorService adminExec = Executors.newFixedThreadPool(adminThreads);
        Admin pollerAdmin = ClusterHarness.createNoRetryAdmin() ;
        for (int i = 0; i < adminThreads; i++) {
            adminExec.submit(() -> {
                while (running.get()) {
                    adminCalls.incrementAndGet();
                    try {
                        pollerAdmin.describeCluster().nodes().get(2, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        adminErrors.incrementAndGet();
                        Throwable cause = e.getCause() != null ? e.getCause() : e;
                        System.out.printf("[Admin] describeCluster error during shutdown: %s: %s%n",
                                cause.getClass().getSimpleName(), cause.getMessage());
                    }
                }
            });
        }

        String payload = "x".repeat(4096);
        double recordRetriesMetric = 0.0;
        double node2Responses = 0.0;

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ExecutorService workers = Executors.newFixedThreadPool(4);
            for (int t = 0; t < 4; t++) {
                final int workerId = t;
                workers.submit(() -> {
                    long seq = 0;
                    while (running.get()) {
                        long startNs = System.nanoTime();
                        String key = "key-" + workerId + "-" + (seq++ % 100);
                        sent.incrementAndGet();
                        producer.send(new ProducerRecord<>(TOPIC, key, payload), (meta, ex) -> {
                            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                            latenciesMs.add(elapsedMs);
                            if (ex == null) {
                                succeeded.incrementAndGet();
                            } else {
                                failed.incrementAndGet();
                                String name = ex.getClass().getSimpleName();
                                failureByException.computeIfAbsent(name, k -> new AtomicLong()).incrementAndGet();
                            }
                        });
                        if (sent.get() - (succeeded.get() + failed.get()) > 2_000) {
                            try {
                                Thread.sleep(1);
                            } catch (InterruptedException ignored) {
                                break;
                            }
                        }
                    }
                });
            }

            System.out.println("[Producer] Warmup steady-state for 5s...");
            Thread.sleep(5_000);

            ClusterHarness.controlledShutdownKafka2();

            System.out.println("[Producer] Continuing stream 5s post-shutdown...");
            Thread.sleep(5_000);
            running.set(false);
            workers.shutdown();
            workers.awaitTermination(5, TimeUnit.SECONDS);
            producer.flush();

            recordRetriesMetric = metricValue(producer.metrics(), "record-retry-total", "producer-metrics", null);
            node2Responses = metricValue(producer.metrics(), "response-total", "producer-node-metrics", "node-2");
        } finally {
            adminExec.shutdownNow();
            pollerAdmin.close();
        }

        List<Long> sorted;
        synchronized (latenciesMs) {
            sorted = new ArrayList<>(latenciesMs);
        }
        Collections.sort(sorted);
        long p99 = sorted.isEmpty() ? 0 : sorted.get((int) (sorted.size() * 0.99));
        long max = sorted.isEmpty() ? 0 : sorted.get(sorted.size() - 1);

        System.out.println("\n=== Scenario 1 Results ===");
        System.out.printf("Producer retries config       : %d%n", retries);
        System.out.printf("Total produce requests sent   : %d%n", sent.get());
        System.out.printf("Succeeded                     : %d%n", succeeded.get());
        System.out.printf("Failed (in-flight aborted)    : %d%n", failed.get());
        System.out.printf("Producer record-retry-total   : %.0f%n", recordRetriesMetric);
        System.out.printf("Producer node-2 responses     : %.0f%n", node2Responses);
        failureByException.forEach((k, v) -> System.out.printf("  - %-28s: %d%n", k, v.get()));
        System.out.printf("Produce latency p99 / max     : %d ms / %d ms%n", p99, max);
        System.out.printf("Admin describeCluster errors  : %d / %d calls%n", adminErrors.get(), adminCalls.get());
    }

    private static double metricValue(Map<MetricName, ? extends Metric> metrics,
                                      String name, String group, String nodeTag) {
        double sum = 0.0;
        for (Map.Entry<MetricName, ? extends Metric> e : metrics.entrySet()) {
            MetricName mn = e.getKey();
            if (name.equals(mn.name()) && group.equals(mn.group())
                    && (nodeTag == null || nodeTag.equals(mn.tags().get("node-id")))) {
                Object val = e.getValue().metricValue();
                if (val instanceof Number n) sum += n.doubleValue();
            }
        }
        return sum;
    }

}
