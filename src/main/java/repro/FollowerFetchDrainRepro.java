package repro;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class FollowerFetchDrainRepro {

    private static final String TOPIC = "drain-repro-follower";

    public static void main(String[] args) throws Exception {
        System.out.println("=== Scenario 2: KIP-392 Follower-Fetch Consumer Blind Spot During Controlled Shutdown ===");

        try (Admin admin = ClusterHarness.createAdmin()) {
            ClusterHarness.waitForBrokers(admin, 3, Duration.ofSeconds(30));
            ClusterHarness.ensureRackPinnedTopic(admin, TOPIC);
            var desc = admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC);
            var p0 = desc.partitions().get(0);
            System.out.printf("[Topic] %s-0 leader=%s, replicas=%s (rack-b = node 2)%n",
                    TOPIC, p0.leader(), p0.replicas());
        }

        AtomicBoolean running = new AtomicBoolean(true);

        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ClusterHarness.BOOTSTRAP);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.ACKS_CONFIG, "all");

        Thread producerThread = new Thread(() -> {
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps)) {
                long seq = 0;
                while (running.get()) {
                    producer.send(new ProducerRecord<>(TOPIC, 0, "k", "msg-" + seq++));
                    Thread.sleep(20);
                }
            } catch (Exception e) {
                if (running.get()) e.printStackTrace();
            }
        }, "follower-repro-producer");
        producerThread.start();

        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ClusterHarness.BOOTSTRAP);
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "follower-drain-repro-group");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        consProps.put(ConsumerConfig.CLIENT_RACK_CONFIG, "rack-b");
        consProps.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 300_000);
        consProps.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);

        long maxConsumeGapMs = 0;
        long totalConsumed = 0;
        double node2ResponsesBeforeShutdown = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps)) {
            consumer.subscribe(List.of(TOPIC));

            long warmupEnd = System.currentTimeMillis() + 6_000;
            while (System.currentTimeMillis() < warmupEnd) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(200));
                totalConsumed += recs.count();
            }
            node2ResponsesBeforeShutdown = nodeResponseTotal(consumer, "node-2");
            double node1ResponsesBeforeShutdown = nodeResponseTotal(consumer, "node-1");
            System.out.printf("[Consumer Warmup] Consumed=%d | node-1 responses=%.0f | node-2 (rack-b follower) responses=%.0f%n",
                    totalConsumed, node1ResponsesBeforeShutdown, node2ResponsesBeforeShutdown);

            Thread shutdownThread = new Thread(() -> {
                try {
                    ClusterHarness.controlledShutdownKafka2();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }, "kafka2-shutdown");
            shutdownThread.start();

            long lastRecordAt = System.currentTimeMillis();
            long observeEnd = System.currentTimeMillis() + 18_000;
            while (System.currentTimeMillis() < observeEnd) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(100));
                long now = System.currentTimeMillis();
                if (!recs.isEmpty()) {
                    long gap = now - lastRecordAt;
                    if (gap > maxConsumeGapMs) maxConsumeGapMs = gap;
                    lastRecordAt = now;
                    totalConsumed += recs.count();
                }
            }
            shutdownThread.join(35_000);

            double node2ResponsesAfter = nodeResponseTotal(consumer, "node-2");
            double node1ResponsesAfter = nodeResponseTotal(consumer, "node-1");

            System.out.println("\n=== Scenario 2 Results ===");
            System.out.printf("Total consumed                                  : %d%n", totalConsumed);
            System.out.printf("node-2 (follower) responses warmup -> end       : %.0f -> %.0f (stayed pinned until disconnect)%n",
                    node2ResponsesBeforeShutdown, node2ResponsesAfter);
            System.out.printf("node-1 (leader) responses warmup -> end         : %.0f -> %.0f (picked up after node-2 socket died)%n",
                    node1ResponsesBeforeShutdown, node1ResponsesAfter);
            System.out.printf("Max delivery stall / gap during shutdown        : %d ms%n", maxConsumeGapMs);
        } finally {
            running.set(false);
            producerThread.join(5_000);
        }
    }

    private static double nodeResponseTotal(KafkaConsumer<?, ?> consumer, String nodeTag) {
        for (Map.Entry<MetricName, ? extends Metric> e : consumer.metrics().entrySet()) {
            MetricName mn = e.getKey();
            if ("response-total".equals(mn.name())
                    && "consumer-node-metrics".equals(mn.group())
                    && nodeTag.equals(mn.tags().get("node-id"))) {
                Object val = e.getValue().metricValue();
                if (val instanceof Number n) return n.doubleValue();
            }
        }
        return 0.0;
    }
}