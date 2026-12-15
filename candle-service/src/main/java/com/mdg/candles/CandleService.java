package com.mdg.candles;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * Reads trades, keeps candles, publishes the ones that changed.
 *
 * <h2>Why it re-reads the last hour on every start</h2>
 * Candles live in memory. Resuming from a committed offset after a restart would start the
 * current minute's candle from empty and publish it, overwriting the correct version on the
 * compacted topic with one that is missing every trade before the restart. Instead the
 * service keeps no offsets at all: on start it seeks every input partition back to the
 * retention horizon, rebuilds the candles from the trades, and publishes nothing until it has
 * caught up with the end of the input as it was at start. Since a candle is a pure function
 * of its trades, what it then publishes is the same as, or a correction of, what was there.
 *
 * <p>The seek uses the broker's timestamp (when the gateway published), but candles use the
 * venue's execution time. A trade is published after it executes, so every trade executed
 * after the horizon was published after it too, unless the venue's clock is ahead of the
 * broker's. {@code skewMargin} (a minute) covers that.
 *
 * <p>One instance reads every partition ({@code assign}, no consumer group). Running two
 * would publish every candle twice; harmless on a compacted topic, but pointless.
 */
public final class CandleService implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(CandleService.class);
    private static final Duration POLL = Duration.ofMillis(500);
    // Docker restarts the container if the loop has not come round in this long.
    private static final Duration STALL = Duration.ofSeconds(60);

    private final Config config;
    private final Consumer<byte[], byte[]> consumer;
    private final Producer<String, String> producer;
    private final Clock clock;
    private final Metrics metrics;
    private final CandleAggregator aggregator;

    private volatile boolean running = true;
    private volatile boolean failed;
    private volatile Instant lastLoop;
    // Owned by the loop thread: true until the re-read after start has caught up.
    private boolean warmingUp = true;
    private long invalidLogged;

    CandleService(Config config, Consumer<byte[], byte[]> consumer, Producer<String, String> producer,
                  Clock clock, Metrics metrics) {
        this.config = config;
        this.consumer = consumer;
        this.producer = producer;
        this.clock = clock;
        this.metrics = metrics;
        this.aggregator = new CandleAggregator(config.retention());
        this.lastLoop = clock.instant();
    }

    public static CandleService create(Config config, Clock clock, Metrics metrics) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        c.put(ConsumerConfig.CLIENT_ID_CONFIG, "candle-service");
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 2000);

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "candle-service");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        // Give up on a send after 30 s (the candle stays marked and is retried on the next
        // loop); Kafka requires this to cover linger plus one request timeout.
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 15_000);
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);

        return new CandleService(config,
                new KafkaConsumer<>(c, new ByteArrayDeserializer(), new ByteArrayDeserializer()),
                new KafkaProducer<>(p, new StringSerializer(), new StringSerializer()),
                clock, metrics);
    }

    @Override
    public void run() {
        try {
            List<TopicPartition> partitions = awaitPartitions();
            if (partitions.isEmpty()) {
                return;
            }
            consumer.assign(partitions);
            Instant from = seekToHorizon(partitions);
            Map<TopicPartition, Long> startEnd = consumer.endOffsets(partitions);
            log.info("Re-reading {} from {} to rebuild candles; publishing starts once caught up",
                    config.inputTopic(), from);

            Instant nextPublish = Instant.MIN;
            while (running) {
                Instant now = clock.instant();
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(POLL)) {
                    accept(record, now, warmingUp);
                }
                if (warmingUp && caughtUp(partitions, startEnd)) {
                    warmingUp = false;
                    metrics.warmingUp.set(0);
                    log.info("Caught up: {} candles rebuilt, publishing", aggregator.size());
                }
                if (!warmingUp && !now.isBefore(nextPublish)) {
                    publishChanged();
                    nextPublish = now.plus(config.publishInterval());
                }
                aggregator.evict(now);
                metrics.openCandles.set(aggregator.size());
                lastLoop = clock.instant();
            }
        } catch (WakeupException e) {
            if (running) {
                failed = true;
                throw e;
            }
        } catch (RuntimeException e) {
            failed = true;
            log.error("Candle loop stopped", e);
            throw e;
        } finally {
            // Hand over the last second's changes on a clean stop. Never while still
            // re-reading: those candles are not complete yet.
            if (!failed && !warmingUp) {
                publishChanged();
            }
            close();
        }
    }

    /** True while the loop is turning. Feeds {@code /health}. */
    public boolean healthy() {
        return running && !failed && Duration.between(lastLoop, clock.instant()).compareTo(STALL) < 0;
    }

    /** True if the loop ended on an error rather than {@link #stop()}. */
    public boolean failed() {
        return failed;
    }

    /** Called from the shutdown hook: ends the loop, which then flushes and closes. */
    public void stop() {
        running = false;
        consumer.wakeup();
    }

    private List<TopicPartition> awaitPartitions() {
        // The gateway creates the input topic. Wait for it rather than auto-create it with
        // the wrong partition count.
        while (running) {
            List<PartitionInfo> infos = consumer.partitionsFor(config.inputTopic(), Duration.ofSeconds(10));
            if (infos != null && !infos.isEmpty()) {
                List<TopicPartition> out = new ArrayList<>();
                infos.forEach(i -> out.add(new TopicPartition(i.topic(), i.partition())));
                return out;
            }
            log.info("Waiting for topic {}", config.inputTopic());
            lastLoop = clock.instant();
            sleep(Duration.ofSeconds(2));
        }
        return List.of();
    }

    private Instant seekToHorizon(List<TopicPartition> partitions) {
        Instant from = aggregator.horizon(clock.instant()).minus(config.skewMargin());
        Map<TopicPartition, Long> query = new HashMap<>();
        partitions.forEach(tp -> query.put(tp, from.toEpochMilli()));
        Map<TopicPartition, OffsetAndTimestamp> offsets = consumer.offsetsForTimes(query);
        for (TopicPartition tp : partitions) {
            OffsetAndTimestamp at = offsets.get(tp);
            if (at != null) {
                consumer.seek(tp, at.offset());
            } else {
                // Nothing published since the horizon on this partition.
                consumer.seekToEnd(List.of(tp));
            }
        }
        return from;
    }

    private boolean caughtUp(List<TopicPartition> partitions, Map<TopicPartition, Long> startEnd) {
        for (TopicPartition tp : partitions) {
            if (consumer.position(tp) < startEnd.getOrDefault(tp, 0L)) {
                return false;
            }
        }
        return true;
    }

    private void accept(ConsumerRecord<byte[], byte[]> record, Instant now, boolean warmingUp) {
        Trade trade;
        try {
            trade = Json.readTrade(record.value());
        } catch (Exception e) {
            metrics.invalid.incrementAndGet();
            // The gateway validates before publishing, so this should never happen; log the
            // first few in full, then stay quiet and let the counter speak.
            if (invalidLogged++ < 10) {
                log.warn("Skipping unreadable record {}-{}@{}: {}",
                        record.topic(), record.partition(), record.offset(), e.getMessage());
            }
            return;
        }
        switch (aggregator.add(trade, now)) {
            case ADDED -> metrics.added.incrementAndGet();
            case DUPLICATE -> metrics.duplicates.incrementAndGet();
            case TOO_LATE -> {
                // While re-reading, the skew margin deliberately reads a minute of trades
                // from before the horizon: expected, not worth counting.
                if (!warmingUp) {
                    metrics.tooLate.incrementAndGet();
                    log.warn("Trade {} at {} is older than the {} correction window; not counted",
                            trade.eventId(), trade.timestamp(), config.retention());
                }
            }
        }
    }

    private void publishChanged() {
        List<Candle> changed = aggregator.takeChanged();
        if (changed.isEmpty()) {
            return;
        }
        List<Future<RecordMetadata>> sent = new ArrayList<>(changed.size());
        for (Candle candle : changed) {
            try {
                sent.add(producer.send(new ProducerRecord<>(config.outputTopic(), candle.key().id(), Json.write(candle))));
            } catch (KafkaException e) {
                sent.add(null);
            }
        }
        // Wait for every send before reading more input: if the broker is down, the loop
        // keeps retrying the same candles instead of piling up new ones behind them.
        producer.flush();
        for (int i = 0; i < changed.size(); i++) {
            if (delivered(sent.get(i))) {
                metrics.published.incrementAndGet();
            } else {
                metrics.publishFailures.incrementAndGet();
                aggregator.retry(changed.get(i).key());
            }
        }
    }

    private static boolean delivered(Future<RecordMetadata> future) {
        if (future == null) {
            return false;
        }
        try {
            future.get();
            return true;
        } catch (ExecutionException e) {
            log.warn("Publishing a candle failed, will retry: {}", e.getCause().getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void close() {
        try {
            producer.close(Duration.ofSeconds(10));
        } finally {
            consumer.close(Duration.ofSeconds(5));
        }
    }

    private void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }
}
