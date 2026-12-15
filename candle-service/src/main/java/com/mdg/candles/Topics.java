package com.mdg.candles;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/** Creates the output topic if it is missing. The input topic belongs to the gateway. */
final class Topics {

    private static final Logger log = LoggerFactory.getLogger(Topics.class);

    private Topics() {
    }

    static void ensureOutputTopic(Admin admin, Config config) throws InterruptedException, ExecutionException {
        NewTopic topic = new NewTopic(config.outputTopic(), config.outputPartitions(), config.outputReplication())
                .configs(Map.of(
                        // compact: only the latest version of each candle is kept, so a
                        // correction replaces the earlier one. delete: minutes older than the
                        // retention go away entirely, so the topic does not grow forever.
                        TopicConfig.CLEANUP_POLICY_CONFIG,
                        TopicConfig.CLEANUP_POLICY_COMPACT + "," + TopicConfig.CLEANUP_POLICY_DELETE,
                        TopicConfig.RETENTION_MS_CONFIG, Long.toString(config.outputRetention().toMillis()),
                        // Compaction only touches closed segments; roll hourly so it runs.
                        TopicConfig.SEGMENT_MS_CONFIG, Long.toString(3_600_000L)));
        try {
            admin.createTopics(List.of(topic)).all().get();
            log.info("Created topic {} ({} partitions, compacted)", config.outputTopic(), config.outputPartitions());
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }
}
