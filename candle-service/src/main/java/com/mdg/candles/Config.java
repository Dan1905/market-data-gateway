package com.mdg.candles;

import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Map;

/**
 * Settings, from environment variables only (as in the gateway's compose file).
 *
 * @param retention   how long a candle stays open for late corrections. It is also how far
 *                    back the input is re-read on start, so it must fit in the input topic's
 *                    retention (24 h)
 * @param publishInterval how often changed candles are published. A busy minute changes many
 *                    times a second; consumers only need the latest version
 * @param skewMargin  extra input re-read on start, for trades whose venue time is slightly
 *                    ahead of the broker's clock (see {@link CandleService})
 */
public record Config(
        String bootstrapServers,
        String inputTopic,
        String outputTopic,
        int outputPartitions,
        short outputReplication,
        Duration outputRetention,
        Duration retention,
        Duration skewMargin,
        Duration publishInterval,
        int httpPort) {

    public Config {
        if (retention.compareTo(Duration.ofMinutes(2)) < 0 || retention.compareTo(Duration.ofHours(23)) > 0) {
            throw new IllegalArgumentException("CANDLE_RETENTION must be between PT2M and PT23H, was " + retention);
        }
        if (publishInterval.isNegative() || publishInterval.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("PUBLISH_INTERVAL must be between PT0S and PT1M, was " + publishInterval);
        }
        if (outputPartitions < 1 || outputReplication < 1) {
            throw new IllegalArgumentException("OUTPUT_PARTITIONS and OUTPUT_REPLICATION must be at least 1");
        }
    }

    public static Config fromEnv(Map<String, String> env) {
        return new Config(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
                env.getOrDefault("INPUT_TOPIC", "normalized-market-data"),
                env.getOrDefault("OUTPUT_TOPIC", "candles-1m"),
                integer(env, "OUTPUT_PARTITIONS", 3),
                (short) integer(env, "OUTPUT_REPLICATION", 1),
                duration(env, "OUTPUT_RETENTION", "P7D"),
                duration(env, "CANDLE_RETENTION", "PT1H"),
                duration(env, "CLOCK_SKEW_MARGIN", "PT1M"),
                duration(env, "PUBLISH_INTERVAL", "PT1S"),
                integer(env, "HTTP_PORT", 8080));
    }

    private static int integer(Map<String, String> env, String name, int fallback) {
        String value = env.get(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a number, was '" + value + "'", e);
        }
    }

    private static Duration duration(Map<String, String> env, String name, String fallback) {
        String value = env.getOrDefault(name, fallback);
        try {
            return Duration.parse(value.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(name + " must be an ISO-8601 duration such as PT1H, was '" + value + "'", e);
        }
    }
}
