package com.mdg.candles;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class UuidSetTest {

    @Test
    void behavesLikeAHashSetThroughManyResizes() {
        UuidSet set = new UuidSet();
        Set<UUID> reference = new HashSet<>();
        Random random = new Random(7);
        for (int i = 0; i < 200_000; i++) {
            // Draw from a limited pool so roughly a third are repeats.
            UUID id = Trades.trade("BINANCE", "BTCUSDT", random.nextInt(150_000), "1", "1",
                    java.time.Instant.EPOCH).id();
            assertThat(set.add(id)).isEqualTo(reference.add(id));
        }
        assertThat(set.size()).isEqualTo(reference.size());
    }

    @Test
    void theAllZeroUuidIsAnOrdinaryMember() {
        UuidSet set = new UuidSet();
        UUID zero = new UUID(0, 0);
        assertThat(set.add(zero)).isTrue();
        assertThat(set.add(zero)).isFalse();
        assertThat(set.add(new UUID(0, 1))).isTrue();
        assertThat(set.add(new UUID(1, 0))).isTrue();
        assertThat(set.size()).isEqualTo(3);
    }

    @Test
    void collidingSlotsAreProbedNotOverwritten() {
        UuidSet set = new UuidSet();
        // Same low bits of the mixed hash: all start at slot 0 in a 16-slot table.
        for (int i = 0; i < 9; i++) {
            assertThat(set.add(new UUID(16L * i, 0))).isTrue();
        }
        for (int i = 0; i < 9; i++) {
            assertThat(set.add(new UUID(16L * i, 0))).isFalse();
        }
        assertThat(set.size()).isEqualTo(9);
    }
}
