package com.mdg.candles;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigTest {

    @Test
    void defaultsMatchTheComposeStack() {
        Config c = Config.fromEnv(Map.of());
        assertThat(c.inputTopic()).isEqualTo("normalized-market-data");
        assertThat(c.outputTopic()).isEqualTo("candles-1m");
        assertThat(c.retention()).isEqualTo(Duration.ofHours(1));
        assertThat(c.skewMargin()).isEqualTo(Duration.ofMinutes(1));
        assertThat(c.outputRetention()).isEqualTo(Duration.ofDays(7));
        assertThat(c.outputPartitions()).isEqualTo(3);
        assertThat(c.httpPort()).isEqualTo(8080);
        assertThat(c.publishInterval()).isEqualTo(Duration.ofSeconds(1));
    }

    @Test
    void readsOverrides() {
        Config c = Config.fromEnv(Map.of("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092", "CANDLE_RETENTION", "PT30M",
                "OUTPUT_PARTITIONS", " 6 ", "HTTP_PORT", ""));
        assertThat(c.bootstrapServers()).isEqualTo("redpanda:9092");
        assertThat(c.retention()).isEqualTo(Duration.ofMinutes(30));
        assertThat(c.outputPartitions()).isEqualTo(6);
        assertThat(c.httpPort()).isEqualTo(8080);
    }

    @Test
    void refusesValuesThatCannotWork() {
        assertThatThrownBy(() -> Config.fromEnv(Map.of("CANDLE_RETENTION", "PT1M")))
                .hasMessageContaining("between PT2M and PT23H");
        assertThatThrownBy(() -> Config.fromEnv(Map.of("CANDLE_RETENTION", "P2D")))
                .hasMessageContaining("between PT2M and PT23H");
        assertThatThrownBy(() -> Config.fromEnv(Map.of("CANDLE_RETENTION", "an hour")))
                .hasMessageContaining("ISO-8601");
        assertThatThrownBy(() -> Config.fromEnv(Map.of("OUTPUT_PARTITIONS", "three")))
                .hasMessageContaining("must be a number");
        assertThatThrownBy(() -> Config.fromEnv(Map.of("PUBLISH_INTERVAL", "PT5M")))
                .hasMessageContaining("PUBLISH_INTERVAL");
        assertThatThrownBy(() -> Config.fromEnv(Map.of("OUTPUT_PARTITIONS", "0")))
                .hasMessageContaining("at least 1");
    }
}
