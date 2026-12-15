package com.mdg.candles;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class HealthServerTest {

    @Test
    void healthFollowsTheLoopAndMetricsAreInPrometheusFormat() throws Exception {
        AtomicBoolean healthy = new AtomicBoolean(true);
        Metrics metrics = new Metrics();
        metrics.added.set(5);
        metrics.warmingUp.set(0);
        try (HealthServer server = HealthServer.start(0, healthy::get, metrics);
             HttpClient http = HttpClient.newHttpClient()) {
            String base = "http://localhost:" + server.port();

            HttpResponse<String> up = http.send(HttpRequest.newBuilder(URI.create(base + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(up.statusCode()).isEqualTo(200);
            assertThat(up.body()).contains("UP");

            healthy.set(false);
            HttpResponse<String> down = http.send(HttpRequest.newBuilder(URI.create(base + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(down.statusCode()).isEqualTo(503);

            HttpResponse<String> prom = http.send(HttpRequest.newBuilder(URI.create(base + "/metrics")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(prom.body()).contains("candles_trades_total{result=\"added\"} 5", "candles_warming_up 0",
                    "# TYPE candles_published_total counter");
        }
    }
}
