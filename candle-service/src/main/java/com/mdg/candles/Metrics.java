package com.mdg.candles;

import java.util.concurrent.atomic.AtomicLong;

/** A handful of counters, rendered in the Prometheus text format without a metrics library. */
public final class Metrics {

    final AtomicLong added = new AtomicLong();
    final AtomicLong duplicates = new AtomicLong();
    final AtomicLong tooLate = new AtomicLong();
    final AtomicLong invalid = new AtomicLong();
    final AtomicLong published = new AtomicLong();
    final AtomicLong publishFailures = new AtomicLong();
    final AtomicLong openCandles = new AtomicLong();
    final AtomicLong warmingUp = new AtomicLong(1);

    public String render() {
        StringBuilder out = new StringBuilder(1024);
        out.append("# HELP candles_trades_total Trades read from the input topic, by what happened to them.\n")
                .append("# TYPE candles_trades_total counter\n");
        line(out, "candles_trades_total{result=\"added\"}", added);
        line(out, "candles_trades_total{result=\"duplicate\"}", duplicates);
        line(out, "candles_trades_total{result=\"too_late\"}", tooLate);
        line(out, "candles_trades_total{result=\"invalid\"}", invalid);
        out.append("# TYPE candles_published_total counter\n");
        line(out, "candles_published_total", published);
        out.append("# TYPE candles_publish_failures_total counter\n");
        line(out, "candles_publish_failures_total", publishFailures);
        out.append("# HELP candles_open Candles held in memory, still open for corrections.\n")
                .append("# TYPE candles_open gauge\n");
        line(out, "candles_open", openCandles);
        out.append("# HELP candles_warming_up 1 while re-reading the input after a start; nothing is published until 0.\n")
                .append("# TYPE candles_warming_up gauge\n");
        line(out, "candles_warming_up", warmingUp);
        return out.toString();
    }

    private static void line(StringBuilder out, String name, AtomicLong value) {
        out.append(name).append(' ').append(value.get()).append('\n');
    }
}
