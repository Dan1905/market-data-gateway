package com.mdg.candles;

import java.math.BigDecimal;

/** The running aggregate of one candle. Not thread-safe: only the consumer loop touches it. */
final class CandleState {

    private final CandleKey key;
    // Every trade id seen in this minute. The gateway delivers at least once, so repeats are
    // expected (a producer retry, a DLQ replay); counting one twice would inflate the volume.
    private final UuidSet seen = new UuidSet();

    private Trade first;
    private Trade last;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal volume = BigDecimal.ZERO;
    private BigDecimal quoteVolume = BigDecimal.ZERO;
    private long backfilled;

    CandleState(CandleKey key) {
        this.key = key;
    }

    /** @return false if this trade was already counted */
    boolean add(Trade trade) {
        if (!seen.add(trade.id())) {
            return false;
        }
        if (first == null || TradeOrder.BY_EXECUTION.compare(trade, first) < 0) {
            first = trade;
        }
        if (last == null || TradeOrder.BY_EXECUTION.compare(trade, last) > 0) {
            last = trade;
        }
        high = high == null ? trade.price() : high.max(trade.price());
        low = low == null ? trade.price() : low.min(trade.price());
        volume = volume.add(trade.quantity());
        quoteVolume = quoteVolume.add(trade.price().multiply(trade.quantity()));
        if (trade.backfilled()) {
            backfilled++;
        }
        return true;
    }

    Candle snapshot() {
        return new Candle(
                key.exchange(),
                key.symbol(),
                "1m",
                key.openTime(),
                key.openTime().plusSeconds(60),
                first.price(),
                high,
                low,
                last.price(),
                volume,
                quoteVolume,
                seen.size(),
                backfilled);
    }
}
