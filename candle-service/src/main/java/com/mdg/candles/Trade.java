package com.mdg.candles;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * The fields of the gateway's {@code CanonicalTradeEvent} that a candle needs, read from the
 * published contract ({@code asyncapi.yaml}), not from the gateway's classes. Unknown fields
 * (such as {@code rawPayload}) are ignored, so the gateway can add fields without breaking
 * this consumer.
 *
 * <p>The gateway already enforces these invariants before publishing. They are checked again
 * here because a consumer must not trust its input to the point of corrupting a candle: a
 * record that fails them is counted and skipped, never aggregated.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record Trade(
        String eventId,
        String exchange,
        String symbol,
        String venueSymbol,
        String tradeId,
        BigDecimal price,
        BigDecimal quantity,
        Instant timestamp,
        boolean backfilled) {

    public Trade {
        require(eventId, "eventId");
        require(exchange, "exchange");
        require(symbol, "symbol");
        require(venueSymbol, "venueSymbol");
        require(tradeId, "tradeId");
        if (price == null || price.signum() <= 0) {
            throw new IllegalArgumentException("price must be positive");
        }
        if (quantity == null || quantity.signum() <= 0) {
            throw new IllegalArgumentException("quantity must be positive");
        }
        if (timestamp == null) {
            throw new IllegalArgumentException("timestamp is required");
        }
        // The idempotency key: equal ids are the same trade (contract: a name-based UUID).
        UUID.fromString(eventId);
    }

    /** The dedup key as a UUID: two longs per trade instead of a 36-character string. */
    UUID id() {
        return UUID.fromString(eventId);
    }

    private static void require(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
    }
}
