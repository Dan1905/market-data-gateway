package com.mdg.candles;

import java.util.UUID;

/**
 * A set of UUIDs stored as raw longs, two per entry, with open addressing.
 *
 * <p>Why not {@code HashSet<UUID>}: every trade in the correction window has its id in one of
 * these, and the JDK set spends about 75 bytes per entry on objects (the UUID, the map node,
 * the table slot). Measured against 500,000 trades held at once, that took the service to
 * 123 MB of its 128 MB limit. Here an entry is 16 bytes, plus empty slots.
 *
 * <p>The all-zero UUID marks an empty slot, so it is tracked by a flag instead. Not
 * thread-safe; no removal (a candle's set is dropped whole when the candle is evicted).
 */
final class UuidSet {

    private static final double MAX_LOAD = 0.6;

    private long[] slots;   // [msb, lsb] pairs
    private int size;
    private boolean hasZero;

    UuidSet() {
        slots = new long[2 * 16];
    }

    /** @return true if the id was not in the set */
    boolean add(UUID id) {
        long msb = id.getMostSignificantBits();
        long lsb = id.getLeastSignificantBits();
        if (msb == 0 && lsb == 0) {
            if (hasZero) {
                return false;
            }
            hasZero = true;
            size++;
            return true;
        }
        if (size + 1 > capacity() * MAX_LOAD) {
            grow();
        }
        if (!insert(slots, msb, lsb)) {
            return false;
        }
        size++;
        return true;
    }

    int size() {
        return size;
    }

    private int capacity() {
        return slots.length / 2;
    }

    private void grow() {
        long[] old = slots;
        long[] bigger = new long[old.length * 2];
        for (int i = 0; i < old.length; i += 2) {
            if (old[i] != 0 || old[i + 1] != 0) {
                insert(bigger, old[i], old[i + 1]);
            }
        }
        slots = bigger;
    }

    /** Linear probing. @return false if already present */
    private static boolean insert(long[] table, long msb, long lsb) {
        int capacity = table.length / 2;
        // Name-based UUIDs are MD5 output: both halves are already well mixed.
        int i = (int) ((msb ^ lsb ^ (lsb >>> 32)) & (capacity - 1));
        while (true) {
            long m = table[2 * i];
            long l = table[2 * i + 1];
            if (m == 0 && l == 0) {
                table[2 * i] = msb;
                table[2 * i + 1] = lsb;
                return true;
            }
            if (m == msb && l == lsb) {
                return false;
            }
            i = (i + 1) & (capacity - 1);
        }
    }
}
