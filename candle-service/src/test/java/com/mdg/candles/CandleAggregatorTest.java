package com.mdg.candles;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static com.mdg.candles.CandleAggregator.Outcome.ADDED;
import static com.mdg.candles.CandleAggregator.Outcome.DUPLICATE;
import static com.mdg.candles.CandleAggregator.Outcome.TOO_LATE;
import static com.mdg.candles.Trades.binance;
import static com.mdg.candles.Trades.trade;
import static org.assertj.core.api.Assertions.assertThat;

class CandleAggregatorTest {

    private static final Instant MINUTE = Instant.parse("2026-12-14T08:31:00Z");
    private static final Instant NOW = MINUTE.plusSeconds(90);

    private final CandleAggregator aggregator = new CandleAggregator(Duration.ofHours(1));

    @Test
    void buildsOhlcvWithExactDecimals() {
        aggregator.add(binance(1, "100.10", "0.1", MINUTE.plusSeconds(1)), NOW);
        aggregator.add(binance(2, "100.30", "0.2", MINUTE.plusSeconds(2)), NOW);
        aggregator.add(binance(3, "99.90", "0.3", MINUTE.plusSeconds(3)), NOW);
        aggregator.add(binance(4, "100.00", "0.00000001", MINUTE.plusSeconds(4)), NOW);

        Candle c = only(aggregator.takeChanged());
        assertThat(c.open()).isEqualByComparingTo("100.10");
        assertThat(c.high()).isEqualByComparingTo("100.30");
        assertThat(c.low()).isEqualByComparingTo("99.90");
        assertThat(c.close()).isEqualByComparingTo("100.00");
        // 0.1 + 0.2 + 0.3 + 0.00000001 in binary floating point is not 0.60000001.
        assertThat(c.volume()).isEqualTo(new BigDecimal("0.60000001"));
        assertThat(c.quoteVolume()).isEqualByComparingTo("60.040001");
        assertThat(c.trades()).isEqualTo(4);
        assertThat(c.openTime()).isEqualTo(MINUTE);
        assertThat(c.closeTime()).isEqualTo(MINUTE.plusSeconds(60));
        assertThat(c.interval()).isEqualTo("1m");
    }

    @Test
    void arrivalOrderDoesNotChangeTheCandle() {
        List<Trade> trades = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            trades.add(binance(100 + i, Integer.toString(200 + (i * 37) % 11), "1", MINUTE.plusSeconds(i * 5)));
        }
        Candle expected = candleOf(trades);
        Random random = new Random(42);
        for (int round = 0; round < 50; round++) {
            List<Trade> shuffled = new ArrayList<>(trades);
            Collections.shuffle(shuffled, random);
            assertThat(candleOf(shuffled)).isEqualTo(expected);
        }
    }

    @Test
    void aRepeatedTradeIsCountedOnce() {
        Trade t = binance(1, "100", "2", MINUTE.plusSeconds(1));
        assertThat(aggregator.add(t, NOW)).isEqualTo(ADDED);
        aggregator.takeChanged();

        assertThat(aggregator.add(t, NOW)).isEqualTo(DUPLICATE);
        assertThat(aggregator.takeChanged()).as("nothing changed, nothing to publish").isEmpty();

        aggregator.add(binance(2, "101", "1", MINUTE.plusSeconds(2)), NOW);
        Candle c = only(aggregator.takeChanged());
        assertThat(c.volume()).isEqualByComparingTo("3");
        assertThat(c.trades()).isEqualTo(2);
    }

    @Test
    void aLateBackfilledTradeCorrectsAnAlreadyPublishedCandle() {
        aggregator.add(binance(11, "100", "1", MINUTE.plusSeconds(10)), NOW);
        aggregator.add(binance(12, "105", "1", MINUTE.plusSeconds(20)), NOW);
        Candle before = only(aggregator.takeChanged());
        assertThat(before.open()).isEqualByComparingTo("100");

        // Recovered from a gap: executed first, arrives last.
        aggregator.add(trade("BINANCE", "BTCUSDT", 10, "98", "1", MINUTE.plusSeconds(5), true), NOW.plusSeconds(600));

        Candle after = only(aggregator.takeChanged());
        assertThat(after.key()).isEqualTo(before.key());
        assertThat(after.open()).isEqualByComparingTo("98");
        assertThat(after.low()).isEqualByComparingTo("98");
        assertThat(after.close()).isEqualByComparingTo("105");
        assertThat(after.trades()).isEqualTo(3);
        assertThat(after.backfilledTrades()).isEqualTo(1);
    }

    @Test
    void minuteBoundariesFollowExecutionTime() {
        aggregator.add(binance(1, "1", "1", MINUTE.minusNanos(1000)), NOW);
        aggregator.add(binance(2, "2", "1", MINUTE), NOW);

        List<Candle> candles = aggregator.takeChanged();
        assertThat(candles).extracting(Candle::openTime).containsExactly(MINUTE.minusSeconds(60), MINUTE);
        assertThat(candles).extracting(Candle::trades).containsExactly(1L, 1L);
    }

    @Test
    void eachExchangeAndSymbolHasItsOwnCandle() {
        aggregator.add(binance(1, "100", "1", MINUTE), NOW);
        aggregator.add(trade("KRAKEN", "BTC/USD", 1, "101", "1", MINUTE), NOW);
        aggregator.add(new Trade(Trades.eventId("BINANCE", "ETHUSDT", "1"), "BINANCE", "ETH-USD", "ETHUSDT", "1",
                new BigDecimal("3000"), BigDecimal.ONE, MINUTE, false), NOW);

        assertThat(aggregator.takeChanged()).extracting(c -> c.key().id()).containsExactlyInAnyOrder(
                "BINANCE:BTC-USD:2026-12-14T08:31:00Z",
                "KRAKEN:BTC-USD:2026-12-14T08:31:00Z",
                "BINANCE:ETH-USD:2026-12-14T08:31:00Z");
    }

    @Test
    void venueSymbolsCollapsedOntoOneSymbolShareACandleButNotTradeIds() {
        // BTCUSDT and BTCUSDC both normalize to BTC-USD with independent id sequences: the
        // same numeric id on both is two different trades (different eventIds).
        aggregator.add(trade("BINANCE", "BTCUSDT", 7, "100", "1", MINUTE), NOW);
        aggregator.add(trade("BINANCE", "BTCUSDC", 7, "100.02", "1", MINUTE.plusSeconds(1)), NOW);

        Candle c = only(aggregator.takeChanged());
        assertThat(c.trades()).isEqualTo(2);
        assertThat(c.open()).isEqualByComparingTo("100");
        assertThat(c.close()).isEqualByComparingTo("100.02");
    }

    @Test
    void sameTimestampIsOrderedByNumericTradeId() {
        aggregator.add(binance(10, "2", "1", MINUTE), NOW);
        aggregator.add(binance(9, "1", "1", MINUTE), NOW);

        Candle c = only(aggregator.takeChanged());
        assertThat(c.open()).as("trade 9 came before 10").isEqualByComparingTo("1");
        assertThat(c.close()).isEqualByComparingTo("2");
    }

    @Test
    void tradeIdComparisonHandlesLengthLeadingZerosAndNonNumericIds() {
        assertThat(TradeOrder.compareIds("9", "10")).isNegative();
        assertThat(TradeOrder.compareIds("010", "9")).isPositive();
        assertThat(TradeOrder.compareIds("007", "7")).isZero();
        assertThat(TradeOrder.compareIds("0", "0")).isZero();
        assertThat(TradeOrder.compareIds("a-2", "a-10")).isPositive();
        assertThat(TradeOrder.compareIds("", "1")).isNegative();
    }

    @Test
    void tradesOlderThanTheWindowAreRefusedNotCounted() {
        Instant later = MINUTE.plus(Duration.ofHours(1)).plusSeconds(61);
        assertThat(aggregator.horizon(later)).isEqualTo(MINUTE.plusSeconds(60));
        assertThat(aggregator.add(binance(1, "1", "1", MINUTE.plusSeconds(59)), later)).isEqualTo(TOO_LATE);
        assertThat(aggregator.add(binance(2, "1", "1", MINUTE.plusSeconds(60)), later)).isEqualTo(ADDED);
        assertThat(aggregator.size()).isEqualTo(1);
    }

    @Test
    void evictionDropsCandlesThatLeftTheWindow() {
        aggregator.add(binance(1, "1", "1", MINUTE), NOW);
        aggregator.add(binance(2, "1", "1", MINUTE.plusSeconds(120)), NOW);

        int evicted = aggregator.evict(MINUTE.plus(Duration.ofHours(1)).plusSeconds(61));

        assertThat(evicted).isEqualTo(1);
        assertThat(aggregator.size()).isEqualTo(1);
        assertThat(aggregator.takeChanged()).extracting(Candle::openTime).containsExactly(MINUTE.plusSeconds(120));
    }

    @Test
    void retryRepublishesOnlyCandlesStillHeld() {
        aggregator.add(binance(1, "1", "1", MINUTE), NOW);
        CandleKey key = only(aggregator.takeChanged()).key();

        aggregator.retry(key);
        aggregator.retry(new CandleKey("KRAKEN", "BTC-USD", MINUTE));

        assertThat(aggregator.takeChanged()).extracting(Candle::key).containsExactly(key);
    }

    private static Candle candleOf(List<Trade> trades) {
        CandleAggregator a = new CandleAggregator(Duration.ofHours(1));
        trades.forEach(t -> a.add(t, NOW));
        return only(a.takeChanged());
    }

    private static Candle only(List<Candle> candles) {
        assertThat(candles).hasSize(1);
        return candles.get(0);
    }
}
