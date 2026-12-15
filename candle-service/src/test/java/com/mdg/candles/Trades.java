package com.mdg.candles;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/** Test trades built the way the gateway builds them, including its eventId recipe. */
final class Trades {

    private Trades() {
    }

    static Trade trade(String exchange, String venueSymbol, long tradeId, String price, String qty, Instant at) {
        return trade(exchange, venueSymbol, tradeId, price, qty, at, false);
    }

    static Trade trade(String exchange, String venueSymbol, long tradeId, String price, String qty, Instant at,
                       boolean backfilled) {
        return new Trade(eventId(exchange, venueSymbol, Long.toString(tradeId)), exchange, "BTC-USD", venueSymbol,
                Long.toString(tradeId), new BigDecimal(price), new BigDecimal(qty), at, backfilled);
    }

    static Trade binance(long tradeId, String price, String qty, Instant at) {
        return trade("BINANCE", "BTCUSDT", tradeId, price, qty, at);
    }

    /** The contract's recipe: nameUUID("mdg:trade:{exchange}:{venueSymbol}:{tradeId}"). */
    static String eventId(String exchange, String venueSymbol, String tradeId) {
        String name = "mdg:trade:" + exchange + ":" + venueSymbol + ":" + tradeId;
        return UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8)).toString();
    }
}
