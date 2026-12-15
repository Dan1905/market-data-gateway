package com.mdg.candles;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.Map;

/** Entry point: create the output topic, start the health endpoint, run the loop. */
public final class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        Config config = Config.fromEnv(System.getenv());
        log.info("Starting: {} -> {}, correction window {}", config.inputTopic(), config.outputTopic(), config.retention());

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers()))) {
            Topics.ensureOutputTopic(admin, config);
        }

        Metrics metrics = new Metrics();
        CandleService service = CandleService.create(config, Clock.systemUTC(), metrics);
        Thread loop = Thread.ofPlatform().name("candle-loop").unstarted(service);
        try (HealthServer health = HealthServer.start(config.httpPort(), service::healthy, metrics)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                service.stop();
                try {
                    loop.join(15_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            loop.start();
            loop.join();
        }
        if (service.failed()) {
            // The loop died on an error: exit non-zero so Docker restarts the container.
            System.exit(1);
        }
    }
}
