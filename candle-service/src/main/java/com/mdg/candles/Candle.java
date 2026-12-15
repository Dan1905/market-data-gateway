package com.mdg.candles;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * A one-minute OHLCV candle as published on {@code candles-1m}. Every field is a pure function
 * of the set of trades in the minute: replaying the same trades in any order, with any number
 * of repeats, gives the same candle. That is what makes republishing safe.
 *
 * @param quoteVolume     sum of price x quantity, exact; {@code quoteVolume / volume} is the VWAP
 * @param trades          distinct trades in the minute
 * @param backfilledTrades of those, how many arrived late (venue snapshot or gap recovery)
 */
public record Candle(
        String exchange,
        String symbol,
        String interval,
        Instant openTime,
        Instant closeTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        BigDecimal volume,
        BigDecimal quoteVolume,
        long trades,
        long backfilledTrades) {

    public CandleKey key() {
        return new CandleKey(exchange, symbol, openTime);
    }
}
