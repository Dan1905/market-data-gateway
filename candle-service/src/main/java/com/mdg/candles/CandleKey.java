package com.mdg.candles;

import java.time.Instant;

/**
 * One candle: an exchange, a normalized symbol and the minute it opens. Its {@link #id()} is
 * the Kafka key on {@code candles-1m}, which is a compacted topic, so a corrected candle
 * replaces the earlier version of the same minute rather than adding a second one.
 */
public record CandleKey(String exchange, String symbol, Instant openTime) {

    /** e.g. {@code BINANCE:BTC-USD:2026-12-14T08:31:00Z}. */
    public String id() {
        return exchange + ':' + symbol + ':' + openTime;
    }
}
