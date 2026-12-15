package com.mdg.candles;

import java.util.Comparator;

/**
 * The order that decides a candle's open and close: the venue's execution time, then the
 * venue's trade id. Never arrival order: a backfilled trade can arrive minutes after newer
 * ones, and the candle must come out the same either way.
 */
final class TradeOrder {

    static final Comparator<Trade> BY_EXECUTION = Comparator
            .comparing(Trade::timestamp)
            .thenComparing(Trade::tradeId, TradeOrder::compareIds)
            .thenComparing(Trade::venueSymbol);

    private TradeOrder() {
    }

    /**
     * Venue trade ids are sequential integers on the wire as strings ("9" before "10"), so
     * a plain string comparison would get them wrong. Compared by length, then digits, for
     * ids that are all digits; anything else falls back to string order, which is at least
     * deterministic.
     */
    static int compareIds(String a, String b) {
        if (isDigits(a) && isDigits(b)) {
            String x = stripLeadingZeros(a);
            String y = stripLeadingZeros(b);
            int byLength = Integer.compare(x.length(), y.length());
            return byLength != 0 ? byLength : x.compareTo(y);
        }
        return a.compareTo(b);
    }

    private static boolean isDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isDigit(s.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static String stripLeadingZeros(String s) {
        int i = 0;
        while (i < s.length() - 1 && s.charAt(i) == '0') {
            i++;
        }
        return s.substring(i);
    }
}
