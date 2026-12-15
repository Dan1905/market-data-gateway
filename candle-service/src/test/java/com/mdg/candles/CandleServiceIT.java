package com.mdg.candles;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.mdg.candles.Trades.binance;
import static com.mdg.candles.Trades.trade;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The service against a real broker (same Redpanda version as the stack). Each test gets its
 * own input and output topics: tests that share a topic read each other's records.
 */
class CandleServiceIT {

    private static final RedpandaContainer REDPANDA =
            new RedpandaContainer(DockerImageName.parse("redpandadata/redpanda:v24.2.18"));

    static {
        REDPANDA.start();
    }

    private final List<Thread> running = new ArrayList<>();
    private final List<CandleService> services = new ArrayList<>();
    private String input;
    private String output;
    private Config config;

    @BeforeEach
    void topics() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        input = "trades-" + suffix;
        output = "candles-" + suffix;
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic(input, 3, (short) 1))).all().get();
        }
        config = new Config(REDPANDA.getBootstrapServers(), input, output, 3, (short) 1,
                Duration.ofDays(1), Duration.ofHours(1), Duration.ofMinutes(1), Duration.ofMillis(200), 0);
        try (Admin admin = admin()) {
            Topics.ensureOutputTopic(admin, config);
        }
    }

    @AfterAll
    static void stopBroker() {
        REDPANDA.stop();
    }

    @Test
    void buildsCandlesCountsRepeatsOnceAndCorrectsWithLateTrades() {
        Instant minute = Instant.now().truncatedTo(ChronoUnit.MINUTES).minus(2, ChronoUnit.MINUTES);
        Metrics metrics = new Metrics();
        start(metrics);

        Trade first = binance(101, "100.5", "0.25", minute.plusSeconds(5));
        publish(first, binance(102, "101.5", "0.5", minute.plusSeconds(15)),
                binance(103, "99.5", "0.25", minute.plusSeconds(25)), first,
                trade("KRAKEN", "BTC/USD", 9, "100", "1", minute.plusSeconds(30)));

        String key = "BINANCE:BTC-USD:" + minute;
        await().atMost(30, TimeUnit.SECONDS).until(() -> latest().containsKey(key));
        Candle c = latest().get(key);
        assertThat(c.trades()).isEqualTo(3);
        assertThat(c.volume()).isEqualByComparingTo("1.00");
        assertThat(c.open()).isEqualByComparingTo("100.5");
        assertThat(c.close()).isEqualByComparingTo("99.5");
        assertThat(latest()).containsKey("KRAKEN:BTC-USD:" + minute);
        assertThat(metrics.duplicates.get()).isEqualTo(1);

        // A trade recovered from a gap: executed first in the minute, arrives last.
        publish(trade("BINANCE", "BTCUSDT", 100, "98", "0.5", minute.plusSeconds(1), true));

        await().atMost(30, TimeUnit.SECONDS).until(() -> latest().get(key).trades() == 4);
        Candle corrected = latest().get(key);
        assertThat(corrected.open()).isEqualByComparingTo("98");
        assertThat(corrected.low()).isEqualByComparingTo("98");
        assertThat(corrected.backfilledTrades()).isEqualTo(1);
        assertThat(corrected.volume()).isEqualByComparingTo("1.50");
    }

    @Test
    void aRestartRebuildsTheMinuteInsteadOfOverwritingItWithAPartialCandle() {
        Instant minute = Instant.now().truncatedTo(ChronoUnit.MINUTES).minus(3, ChronoUnit.MINUTES);
        String key = "BINANCE:BTC-USD:" + minute;
        publish(binance(1, "10", "1", minute.plusSeconds(1)), binance(2, "11", "1", minute.plusSeconds(2)));

        CandleService first = start(new Metrics());
        await().atMost(30, TimeUnit.SECONDS).until(() -> latest().containsKey(key));
        int publishedBeforeRestart = all(key).size();
        stop(first);

        // While it is down, one more trade for the same minute arrives.
        publish(binance(3, "12", "1", minute.plusSeconds(3)));

        Metrics metrics = new Metrics();
        start(metrics);
        await().atMost(30, TimeUnit.SECONDS).until(() -> latest().get(key).trades() == 3);

        assertThat(latest().get(key).close()).isEqualByComparingTo("12");
        // Every version the restarted service published saw the trades from before the
        // restart: none of them is a 1-trade candle built from the new trade alone.
        assertThat(all(key).subList(publishedBeforeRestart, all(key).size()))
                .allSatisfy(candle -> assertThat(candle.trades()).isEqualTo(3));
        assertThat(metrics.warmingUp.get()).isZero();
    }

    @Test
    void tradesOlderThanTheCorrectionWindowAreCountedAndLeftOut() {
        Metrics metrics = new Metrics();
        start(metrics);
        await().atMost(30, TimeUnit.SECONDS).until(() -> metrics.warmingUp.get() == 0);

        Instant old = Instant.now().minus(3, ChronoUnit.HOURS);
        publish(binance(1, "10", "1", old));
        publishRaw("{\"not\":\"a trade\"}");

        await().atMost(30, TimeUnit.SECONDS).until(() -> metrics.tooLate.get() == 1 && metrics.invalid.get() == 1);
        assertThat(latest()).isEmpty();
    }

    @Test
    void theOutputTopicIsCompactedAndCreatingItTwiceIsHarmless() throws Exception {
        try (Admin admin = admin()) {
            Topics.ensureOutputTopic(admin, config);
            ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, output);
            String policy = admin.describeConfigs(List.of(topic)).all().get().get(topic)
                    .get(TopicConfig.CLEANUP_POLICY_CONFIG).value();
            assertThat(policy).contains("compact").contains("delete");
            assertThat(admin.describeTopics(List.of(output)).allTopicNames().get().get(output).partitions()).hasSize(3);
        }
    }

    @Test
    void healthIsUpWhileTheLoopRunsAndDownAfterStop() {
        CandleService service = start(new Metrics());
        await().atMost(30, TimeUnit.SECONDS).until(service::healthy);
        stop(service);
        assertThat(service.healthy()).isFalse();
        assertThat(service.failed()).isFalse();
    }

    // --- helpers -------------------------------------------------------------------------

    private CandleService start(Metrics metrics) {
        CandleService service = CandleService.create(config, Clock.systemUTC(), metrics);
        Thread thread = Thread.ofPlatform().name("candle-loop-test").start(service);
        services.add(service);
        running.add(thread);
        return service;
    }

    private void stop(CandleService service) {
        service.stop();
        int i = services.indexOf(service);
        try {
            running.get(i).join(15_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @org.junit.jupiter.api.AfterEach
    void stopServices() {
        services.forEach(this::stop);
        services.clear();
        running.clear();
    }

    private void publish(Trade... trades) {
        for (Trade t : trades) {
            publishRaw(t.symbol(), Json.MAPPER.valueToTree(t).toString());
        }
    }

    private void publishRaw(String json) {
        publishRaw("BTC-USD", json);
    }

    private void publishRaw(String key, String json) {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers()),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(input, key, json));
            producer.flush();
        }
    }

    /** Latest version of every candle on the output topic, as a compacted reader sees it. */
    private Map<String, Candle> latest() {
        Map<String, Candle> out = new java.util.HashMap<>();
        for (ConsumerRecord<String, String> r : readOutput()) {
            out.put(r.key(), parse(r.value()));
        }
        return out;
    }

    /** Every published version of one candle, in order. */
    private List<Candle> all(String key) {
        List<Candle> out = new ArrayList<>();
        for (ConsumerRecord<String, String> r : readOutput()) {
            if (r.key().equals(key)) {
                out.add(parse(r.value()));
            }
        }
        return out;
    }

    private List<ConsumerRecord<String, String>> readOutput() {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(output).stream()
                    .map(p -> new TopicPartition(output, p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, String>> out = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))
                    && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(out::add);
            }
            // Records come per partition; one candle key always lands on one partition, so
            // order within a key is preserved.
            return out;
        }
    }

    private static Candle parse(String json) {
        try {
            return Json.MAPPER.readValue(json, Candle.class);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Admin admin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers()));
    }
}
