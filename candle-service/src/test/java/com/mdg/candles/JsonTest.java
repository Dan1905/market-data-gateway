package com.mdg.candles;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonTest {

    @Test
    void readsATradeKeepingExactDecimalsAndIgnoringUnknownFields() throws IOException {
        String json = """
                {"eventId":"8a165d4a-4ec3-3148-84e1-ea39723ed9c1","exchange":"KRAKEN","symbol":"BTC-USD",
                 "venueSymbol":"BTC/USD","tradeId":"109253905","price":84453.0,"quantity":0.00033269,
                 "timestamp":"2026-09-27T16:42:10.231242Z","backfilled":false,"rawPayload":"{}","futureField":1}
                """;
        Trade t = Json.readTrade(json.getBytes(StandardCharsets.UTF_8));

        assertThat(t.price()).isEqualTo(new BigDecimal("84453.0"));
        assertThat(t.quantity()).isEqualTo(new BigDecimal("0.00033269"));
        assertThat(t.timestamp()).isEqualTo(Instant.parse("2026-09-27T16:42:10.231242Z"));
    }

    @Test
    void writesPlainDecimalsAndIsoTimes() {
        Instant open = Instant.parse("2026-12-14T08:31:00Z");
        Candle c = new Candle("BINANCE", "BTC-USD", "1m", open, open.plusSeconds(60),
                new BigDecimal("1E-8"), new BigDecimal("2"), new BigDecimal("1E-8"), new BigDecimal("2"),
                new BigDecimal("0.00000001"), new BigDecimal("12345678901234567890.123"), 2, 0);

        String json = Json.write(c);

        assertThat(json).contains("\"open\":0.00000001", "\"quoteVolume\":12345678901234567890.123",
                "\"openTime\":\"2026-12-14T08:31:00Z\"", "\"closeTime\":\"2026-12-14T08:32:00Z\"");
        assertThat(json).doesNotContain("E-8");
    }

    @Test
    void refusesRecordsThatBreakTheContract() {
        String valid = "{\"eventId\":\"8a165d4a-4ec3-3148-84e1-ea39723ed9c1\",\"exchange\":\"KRAKEN\",\"symbol\":\"BTC-USD\","
                + "\"venueSymbol\":\"BTC/USD\",\"tradeId\":\"1\",\"price\":1,\"quantity\":1,\"timestamp\":\"2026-09-27T16:42:10Z\"}";
        assertThat(read(valid)).isNull();
        assertThat(read(valid.replace("\"price\":1", "\"price\":0"))).contains("price");
        assertThat(read(valid.replace("\"quantity\":1", "\"quantity\":-1"))).contains("quantity");
        assertThat(read(valid.replace("8a165d4a-4ec3-3148-84e1-ea39723ed9c1", "not-a-uuid"))).isNotNull();
        assertThat(read(valid.replace(",\"timestamp\":\"2026-09-27T16:42:10Z\"", ""))).contains("timestamp");
        assertThat(read(valid.replace("\"symbol\":\"BTC-USD\"", "\"symbol\":\" \""))).contains("symbol");
        assertThat(read("not json")).isNotNull();
        assertThatThrownBy(() -> Json.readTrade(null)).isInstanceOf(IOException.class);
    }

    /** @return the error message, or null if the record was accepted */
    private static String read(String json) {
        try {
            Json.readTrade(json.getBytes(StandardCharsets.UTF_8));
            return null;
        } catch (Exception e) {
            return String.valueOf(e.getMessage());
        }
    }
}
