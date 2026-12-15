package com.mdg.candles;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds one-minute candles from trades and tracks which ones changed since they were last
 * published.
 *
 * <p>Candles stay open for corrections for {@code retention} (an hour by default), not just
 * for their own minute: the gateway recovers gaps by fetching missed trades over REST, and
 * those arrive late, flagged {@code backfilled}. Such a trade marks its old candle changed
 * again and it is republished with the correction. A trade older than the retention horizon
 * can no longer be checked against the trades already counted, so it is refused rather than
 * risk counting it twice.
 *
 * <p>Not thread-safe: owned by the consumer loop.
 */
public final class CandleAggregator {

    public enum Outcome { ADDED, DUPLICATE, TOO_LATE }

    private final Duration retention;
    private final Map<CandleKey, CandleState> candles = new HashMap<>();
    private final Set<CandleKey> changed = new LinkedHashSet<>();

    public CandleAggregator(Duration retention) {
        this.retention = retention;
    }

    public Outcome add(Trade trade, Instant now) {
        Instant openTime = trade.timestamp().truncatedTo(ChronoUnit.MINUTES);
        if (openTime.isBefore(horizon(now))) {
            return Outcome.TOO_LATE;
        }
        CandleKey key = new CandleKey(trade.exchange(), trade.symbol(), openTime);
        if (!candles.computeIfAbsent(key, CandleState::new).add(trade)) {
            return Outcome.DUPLICATE;
        }
        changed.add(key);
        return Outcome.ADDED;
    }

    /** Oldest minute still open for corrections. */
    public Instant horizon(Instant now) {
        return now.minus(retention).truncatedTo(ChronoUnit.MINUTES);
    }

    /** The candles changed since the last call, oldest minute first, and forgets them. */
    public List<Candle> takeChanged() {
        List<Candle> out = new ArrayList<>(changed.size());
        for (CandleKey key : changed) {
            out.add(candles.get(key).snapshot());
        }
        changed.clear();
        out.sort(Comparator.comparing(Candle::openTime));
        return out;
    }

    /** Marks a candle for publishing again, e.g. after the broker refused it. */
    public void retry(CandleKey key) {
        if (candles.containsKey(key)) {
            changed.add(key);
        }
    }

    /** Drops candles that left the retention window. @return how many */
    public int evict(Instant now) {
        Instant horizon = horizon(now);
        int before = candles.size();
        candles.keySet().removeIf(key -> key.openTime().isBefore(horizon));
        changed.removeIf(key -> key.openTime().isBefore(horizon));
        return before - candles.size();
    }

    public int size() {
        return candles.size();
    }
}
